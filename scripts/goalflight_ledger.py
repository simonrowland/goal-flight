#!/usr/bin/env python3
"""Machine-local goal-flight dispatch ledger.

Records process identity next to prompt/session metadata so orchestrators can
recover after sleep, compaction, or parallel session overlap without reading
raw logs into the model context.
"""

from __future__ import annotations

import argparse
import contextlib
import contextvars
import copy
import datetime as dt
import errno
import hashlib
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import uuid

import goalflight_compat
import goalflight_subprocess
import goalflight_compat as fcntl
import goalflight_dispatch_paths
import goalflight_dispatch_states
import goalflight_fleet_console_history
import goalflight_fs
import goalflight_journal
import goalflight_liveness
import goalflight_output_redact
import goalflight_task
import goalflight_terminal

SCHEMA = "goalflight.dispatch.v1"
TERMINAL_RECORD_RETENTION_DAYS = 7.0
STATUS_RECENT_WINDOW_DAYS = TERMINAL_RECORD_RETENTION_DAYS


DEFAULT_STATE_DIR = goalflight_compat.resolve_state_dir()
WORKER_PATTERNS = (
    "codex",
    "codex-acp",
    "grok",
    "cursor-agent",
    "claude-code-cli-acp",
    "opencode",
    "opencode-acp",
    "opencode-bash-tail",
)
KIMI_WORKER_BASENAME = "kimi"


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def parse_utc(value: object) -> dt.datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def state_dir() -> Path:
    return goalflight_compat.resolve_state_dir()


def canonicalize_project_root_on_store(project_root: object) -> str:
    """Return the worktree-collapsed project identity persisted in the ledger.

    Delivery targeting deliberately trusts stored roots and must not spawn git
    while reading a record.  Every ledger persistence therefore crosses this
    write-side boundary; repeating it for updates is intentionally idempotent.

    The field is a label on a record in the ledger's own store (keyed by
    dispatch_id), not a task-store destination.  Collapse when the root can
    be resolved; otherwise keep the raw identity so a vanished checkout can
    still reach a terminal ledger state.  The raw value is not a collapsed
    identity.  Paths that select a task-store destination still call
    ``resolve_project_root`` and still refuse.
    """
    raw = str(project_root)
    resolved = goalflight_task.resolve_project_root_for_read(raw)
    if resolved is not None:
        return str(resolved)
    return raw


def runs_dir(*, create: bool = True) -> Path:
    path = state_dir() / "runs.d"
    if create:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path


def runs_archive_dir(*, create: bool = True) -> Path:
    path = state_dir() / "runs.d.archive"
    if create:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path


def runs_tombstone_dir(*, create: bool = True) -> Path:
    path = state_dir() / "runs.d.tombstones"
    if create:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path


PRE_WORKER_DISCARD_STATES = frozenset(
    {"queued", "queued_capacity", "waiting_capacity", "submitted", "claimed", "prelaunch_failed"}
)


def _preworker_discard_tombstone_paths(dispatch_id: str) -> list[Path]:
    tombstone_dir = runs_tombstone_dir(create=False)
    if goalflight_fs.path_presence(tombstone_dir) != "present":
        return []
    prefix = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}."
    try:
        return sorted(tombstone_dir.glob(f"{prefix}*.json"))
    except OSError:
        return []


def _has_preworker_discard_tombstone(
    dispatch_id: str, file_identity: tuple[int, int, int, int] | None
) -> bool:
    if file_identity is None:
        return False
    for path in _preworker_discard_tombstone_paths(dispatch_id):
        try:
            tombstone = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if (
            isinstance(tombstone, dict)
            and tombstone.get("dispatch_id") == dispatch_id
            and tombstone.get("state") == "discarded_preworker"
            and (
                tombstone.get("record_device"),
                tombstone.get("record_inode"),
                tombstone.get("record_mtime_ns"),
                tombstone.get("record_size"),
            ) == file_identity
        ):
            return True
    return False


def discard_preworker_record(
    dispatch_id: str, *, discard_identity: str
) -> str | None:
    """Tombstone and unlink only this attempt's still-pre-worker mirror.

    The caller holds StateLock, so reread, ownership check, tombstone and unlink
    cannot cross another ledger publisher.
    """
    path = record_path(dispatch_id, create=False)
    presence = goalflight_fs.path_presence(path)
    if presence == "absent":
        return None
    if presence != "present":
        return f"ledger row is unreadable: {path}"
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return f"ledger row is unreadable: {path}"
    if not isinstance(record, dict):
        return f"ledger row is not an object: {path}"
    if record.get("preworker_discard_identity") != discard_identity:
        return f"ledger row belongs to a different attempt: {path}"
    if record.get("state") not in PRE_WORKER_DISCARD_STATES:
        return f"ledger row is no longer pre-worker ({record.get('state')}): {path}"
    if any(
        record.get(key) not in (None, "", {}, [])
        for key in (
            "worker_pid", "worker_identity", "expected_worker_identity",
            "worker_pgid", "worker_instance", "worker_process_identity",
            "engine_pid",
        )
    ) or record.get("worker_spawn_attempted") not in (None, False) or record.get(
        "spawn_state"
    ) not in (None, "", "none"):
        return f"ledger row has worker spawn evidence: {path}"

    stat = path.stat()
    tombstone_dir = runs_tombstone_dir()
    tombstone = {
        "dispatch_id": dispatch_id,
        "attempt_identity": discard_identity,
        "state": "discarded_preworker",
        "timestamp": utc_now(),
        "record_device": stat.st_dev,
        "record_inode": stat.st_ino,
        "record_mtime_ns": stat.st_mtime_ns,
        "record_size": stat.st_size,
    }
    tombstone_path = tombstone_dir / (
        f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.{discard_identity}.json"
    )
    temporary = tombstone_path.with_suffix(f".json.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            handle.write(json.dumps(tombstone, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(tombstone_path)
        dir_fd = os.open(tombstone_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        path.unlink()
        dir_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        temporary.unlink(missing_ok=True)
    return None


def lock_path() -> Path:
    path = state_dir()
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path / "ledger.lock"


class StateLock:
    def __init__(self):
        self._fh = None
        self._acquired = False

    def __enter__(self):
        if not self._acquired:
            self._fh = lock_path().open("a+")
            fcntl.flock(self._fh, fcntl.LOCK_EX)
            self._acquired = True
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()

    def release(self) -> None:
        """Release once; safe for reverse-order transaction teardown."""
        if not self._acquired or self._fh is None:
            return
        try:
            fcntl.flock(self._fh, fcntl.LOCK_UN)
        finally:
            self._fh.close()
            self._fh = None
            self._acquired = False

    @classmethod
    def try_acquire(cls, deadline_s: float, *, poll_s: float = 0.010) -> "StateLock | None":
        """Acquire against an absolute monotonic deadline without blocking."""
        lock = cls()
        lock._fh = lock_path().open("a+")
        while True:
            try:
                fcntl.flock(lock._fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                lock._acquired = True
                return lock
            except (BlockingIOError, OSError) as exc:
                if isinstance(exc, OSError) and exc.errno not in {
                    errno.EACCES,
                    errno.EAGAIN,
                }:
                    lock._fh.close()
                    lock._fh = None
                    raise
                if time.monotonic() >= deadline_s:
                    lock._fh.close()
                    lock._fh = None
                    return None
                time.sleep(min(poll_s, max(0.0, deadline_s - time.monotonic())))


def sha256_file(path: str | None) -> str | None:
    if not path:
        return None
    p = Path(path)
    if not p.exists() or not p.is_file():
        return None
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _ps_identity(
    pid: int, *, timeout: float | None = None, deadline: float | None = None,
) -> tuple[dict[str, str | None] | None, bool]:
    """Read the diagnostic identity fields with one process-table probe."""
    try:
        args = [
            "ps", "-o", "ppid=,pgid=,lstart=,comm=,args=", "-p", str(pid),
        ]
        options = {
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "stderr": subprocess.DEVNULL,
        }
        result = goalflight_subprocess.run_with_deadline(
            args, stdout=subprocess.PIPE, check=True, timeout=timeout,
            deadline=deadline, **options,
        )
        out = result.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None, False
    if not out:
        return None, True
    fields = out.split(None, 8)
    if len(fields) < 8:
        return None, True
    return {
        "ppid": fields[0],
        "pgid": fields[1],
        "lstart": " ".join(fields[2:7]),
        "comm": fields[7],
        "args": fields[8] if len(fields) > 8 else None,
    }, True


def _ps_identity_snapshot(
    pids: list[int], *, timeout: float | None = None, deadline: float | None = None,
) -> tuple[dict[int, dict[str, str | None]], bool]:
    """Read diagnostic identity fields for several PIDs with one ``ps`` call."""
    if not pids:
        return {}, True
    try:
        args = [
            "ps", "-o", "pid=,ppid=,pgid=,lstart=,comm=,args=",
            "-p", ",".join(str(pid) for pid in pids),
        ]
        options = {
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "stderr": subprocess.DEVNULL,
        }
        result = goalflight_subprocess.run_with_deadline(
            args, stdout=subprocess.PIPE, check=True, timeout=timeout,
            deadline=deadline, **options,
        )
        out = result.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return {}, False
    identities: dict[int, dict[str, str | None]] = {}
    for line in out.splitlines():
        fields = line.split(None, 9)
        if len(fields) < 9:
            continue
        try:
            pid = int(fields[0])
        except ValueError:
            continue
        identities[pid] = {
            "ppid": fields[1],
            "pgid": fields[2],
            "lstart": " ".join(fields[3:8]),
            "comm": fields[8],
            "args": fields[9] if len(fields) > 9 else None,
        }
    return identities, True


_PS_RESULT_UNSET = object()
_PS_RESULT_TIMEOUT = object()
_PS_RESULT_MISSING = object()
_START_TOKEN_UNSET = object()


def _capped_backoff_s(initial_s: float, attempt: int, *, cap_s: float) -> float:
    """Return an exponential delay that never exceeds its caller's cap."""
    return min(float(cap_s), float(initial_s) * (2 ** max(0, int(attempt))))


def process_identity(pid: int | None) -> dict | None:
    return _process_identity_before_deadline(pid, deadline=None)


def _process_start_token(pid: int) -> str | None:
    try:
        identity = goalflight_compat.process_start_identity(pid)
    except (OSError, subprocess.SubprocessError):
        # A native start-token probe is evidence, not authority. If its
        # platform probe is denied or fails, let comparison classify it as UNKNOWN.
        return None
    return identity.get("start_token") if isinstance(identity, dict) else None


def _process_identity_before_deadline(
    pid: int | None, *, deadline: float | None,
    ps_result: object = _PS_RESULT_UNSET,
    start_token_result: object = _START_TOKEN_UNSET,
) -> dict | None:
    if not pid:
        return None

    def start_token() -> str | None:
        if start_token_result is not _START_TOKEN_UNSET:
            return start_token_result
        return _process_start_token(pid)

    try:
        liveness = goalflight_compat.pid_liveness(pid)
    except (OSError, subprocess.SubprocessError):
        liveness = None
    if liveness is False:
        return None
    if liveness is None:
        ident = {
            "pid": pid,
            "identity_available": False,
            "identity_probe_error": True,
            "identity_source": "pid_probe_error",
        }
        token = start_token()
        if token:
            ident["start_token"] = token
        return ident

    def unknown_identity() -> dict:
        ident = {
            "pid": pid,
            "identity_available": False,
            "identity_probe_error": True,
            "identity_source": "ps_probe_timeout",
        }
        token = start_token()
        if token:
            ident["start_token"] = token
        return ident

    if goalflight_compat.is_windows():
        # Reject dead PIDs on Windows too, else a dead worker reads as
        # 'identity_indeterminate' instead of 'dead'. Windows lacks the ps
        # probe, so return the probe-only token only for a live PID.
        ident = {
            "pid": pid,
            "identity_available": False,
            "identity_source": "windows_pid_probe_only",
        }
        token = start_token()
        if token:
            ident["start_token"] = token
        return ident
    try:
        liveness = goalflight_compat.pid_liveness(pid)
    except (OSError, subprocess.SubprocessError):
        liveness = None
    if liveness is False:
        return None
    if liveness is None:
        ident = {
            "pid": pid,
            "identity_available": False,
            "identity_probe_error": True,
            "identity_source": "pid_probe_error",
        }
        token = start_token()
        if token:
            ident["start_token"] = token
        return ident
    if ps_result is _PS_RESULT_TIMEOUT:
        return unknown_identity()
    if ps_result is _PS_RESULT_MISSING:
        try:
            liveness = goalflight_compat.pid_liveness(pid)
        except (OSError, subprocess.SubprocessError):
            liveness = None
        if liveness is False:
            return None
        if liveness is None:
            ident = {
                "pid": pid,
                "identity_available": False,
                "identity_probe_error": True,
                "identity_source": "pid_probe_error",
            }
            token = start_token()
            if token:
                ident["start_token"] = token
            return ident
        fields, probe_ok = None, True
    elif ps_result is not _PS_RESULT_UNSET:
        fields, probe_ok = ps_result
    elif deadline is None:
        fields, probe_ok = _ps_identity(pid)
    else:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return unknown_identity()
        try:
            fields, probe_ok = _ps_identity(pid, timeout=remaining, deadline=deadline)
        except subprocess.TimeoutExpired:
            return unknown_identity()
    if not probe_ok:
        # Same rule as the first probe: a failing re-probe is unknown, never a raise.
        try:
            liveness = goalflight_compat.pid_liveness(pid)
        except (OSError, subprocess.SubprocessError):
            liveness = None
        if liveness is False:
            return None
        ident = {
            "pid": pid,
            "identity_available": False,
            "identity_probe_error": True,
            "identity_source": (
                "ps_probe_error" if liveness is True else "pid_probe_error"
            ),
        }
        token = start_token()
        if token:
            ident["start_token"] = token
        return ident
    if fields is None:
        fields = {}
    # Sample the native start token immediately after the ps lstart snapshot,
    # minimizing the interval in which a PID could be reused between probes.
    token = start_token()
    ident = {
        "pid": pid,
        **fields,
    }
    if token:
        ident["start_token"] = token
    if ident.get("lstart"):
        return ident
    if ident is not None:
        ident.update(
            {
                "identity_available": False,
                "identity_probe_error": True,
                "identity_source": "ps_identity_incomplete",
            }
        )
    return ident


def _process_identity_snapshot(
    pids: list[int] | set[int] | tuple[int, ...], *, deadline: float | None = None
) -> dict[int, dict | None]:
    """Return PID+start-token identities from one process-table snapshot."""
    ordered = sorted({int(pid) for pid in pids if int(pid) > 0})
    if not ordered:
        return {}
    if goalflight_compat.is_windows():
        return {
            pid: _process_identity_before_deadline(pid, deadline=deadline)
            for pid in ordered
        }
    remaining = None if deadline is None else deadline - time.monotonic()
    if remaining is not None and remaining <= 0:
        ps_result: object = _PS_RESULT_TIMEOUT
        snapshot: dict[int, dict[str, str | None]] = {}
        probe_ok = False
    else:
        try:
            snapshot, probe_ok = _ps_identity_snapshot(
                ordered, timeout=remaining, deadline=deadline,
            )
            ps_result = _PS_RESULT_UNSET
        except subprocess.TimeoutExpired:
            snapshot = {}
            probe_ok = False
            ps_result = _PS_RESULT_TIMEOUT
    # Pair native tokens with the just-captured lstart values before per-PID
    # liveness probes add delay between the two identity components.
    start_tokens = {
        pid: _process_start_token(pid)
        for pid in ordered
        if probe_ok and pid in snapshot
    }
    identities: dict[int, dict | None] = {}
    for pid in ordered:
        if ps_result is _PS_RESULT_TIMEOUT:
            current_result = _PS_RESULT_TIMEOUT
        elif not probe_ok:
            current_result = ({}, False)
        elif pid not in snapshot:
            current_result = _PS_RESULT_MISSING
        else:
            current_result = (snapshot[pid], True)
        identities[pid] = _process_identity_before_deadline(
            pid, deadline=deadline, ps_result=current_result,
            start_token_result=start_tokens.get(pid, _START_TOKEN_UNSET),
        )
    return identities


def compare_process_identities(
    pid: int,
    expected_identity: dict | None,
    current_identity: dict | None,
) -> tuple[bool, str]:
    """Pure worker identity comparison shared by verdict and reap paths."""
    if current_identity is None:
        return False, "dead"
    if expected_identity:
        expected_start_token = expected_identity.get("start_token")
        actual_start_token = current_identity.get("start_token")
        if (
            expected_start_token
            and actual_start_token
            and actual_start_token != expected_start_token
        ):
            return False, "pid_reused_start_token"
    if current_identity.get("identity_probe_error"):
        # A failed probe is absence of evidence. Keep boolean consumers on the
        # conservative maybe-live side while carrying the explicit reason to
        # classifiers that implement bounded indeterminate handling.
        return True, "identity_indeterminate"
    if expected_identity:
        if expected_identity.get("pid") and int(expected_identity["pid"]) != int(pid):
            return False, "identity_pid_mismatch"

        expected_lstart = expected_identity.get("lstart")
        actual_lstart = current_identity.get("lstart")
        expected_start_token = expected_identity.get("start_token")
        actual_start_token = current_identity.get("start_token")
        if expected_start_token and actual_start_token:
            if actual_start_token != expected_start_token:
                return False, "pid_reused_start_token"
        # A changed legacy lstart still proves PID reuse even when the old
        # record has no fine-grained start token. Matching lstart remains
        # indeterminate below; status-only consumers may treat it as
        # alive-probable, but destructive callers must not claim ownership.
        if expected_lstart and actual_lstart and actual_lstart != expected_lstart:
            return False, "pid_reused_lstart"
        if not expected_start_token or not actual_start_token:
            # lstart has only second-granularity wall-clock precision and is
            # not a process-generation identity. Old records remain readable,
            # but never confirm a live PID without the fine-grained token.
            return True, "identity_indeterminate"
        # exec(2) preserves the process generation while replacing comm.
        return True, "live"
    return True, "identity_indeterminate"


def compare_fine_process_identities(
    pid: int,
    expected_identity: dict | None,
    current_identity: dict | None,
) -> tuple[bool, str]:
    """Require the fine start token before authorizing a destructive action."""
    if current_identity is None:
        return False, "dead"
    if expected_identity:
        expected_start_token = expected_identity.get("start_token")
        actual_start_token = current_identity.get("start_token")
        if (
            expected_start_token
            and actual_start_token
            and actual_start_token != expected_start_token
        ):
            return False, "pid_reused_start_token"
    if current_identity.get("identity_probe_error"):
        return False, "identity_indeterminate"
    if not expected_identity:
        return False, "identity_indeterminate"
    if not expected_identity.get("start_token") or not current_identity.get(
        "start_token"
    ):
        return False, "identity_indeterminate"
    return compare_process_identities(pid, expected_identity, current_identity)


_IDENTITY_UNSET = object()


def identity_matches(
    record: dict,
    *,
    current_identity: object = _IDENTITY_UNSET,
) -> tuple[bool, str]:
    pid = (
        record.get("worker_pid")
        or record.get("claimant_pid")
        or record.get("controller_pid")
    )
    if not pid:
        return False, "no_pid"
    current = (
        process_identity(int(pid))
        if current_identity is _IDENTITY_UNSET
        else current_identity
    )
    if current is None:
        return False, "dead"
    prior = (
        record.get("worker_identity")
        or record.get("claimant_identity")
        or record.get("controller_identity")
        or {}
    )
    prior_has_start = bool(prior.get("start_token"))
    current_has_start = bool(current.get("start_token"))
    fine_start_available = prior_has_start and current_has_start
    expected_lstart = prior.get("lstart")
    actual_lstart = current.get("lstart")
    if (
        not fine_start_available
        and expected_lstart
        and actual_lstart
        and actual_lstart != expected_lstart
    ):
        return False, "pid_reused_lstart"
    if (
        goalflight_compat.is_windows()
        and not fine_start_available
        and not current.get("identity_available", True)
    ):
        return False, "identity_indeterminate"
    if not fine_start_available and (
        not current.get("identity_available", True)
        or not prior.get("identity_available", True)
    ):
        return True, "identity_indeterminate"
    matched, reason = compare_process_identities(int(pid), prior, current)
    if reason == "identity_indeterminate":
        return matched, reason
    if matched:
        return True, "live"
    return False, reason


def _identity_matches_before_deadline(
    record: dict, deadline: float
) -> tuple[bool, str]:
    pid = (
        record.get("worker_pid")
        or record.get("claimant_pid")
        or record.get("controller_pid")
    )
    if not pid:
        return identity_matches(record)
    current = _process_identity_before_deadline(int(pid), deadline=deadline)
    return identity_matches(record, current_identity=current)


def worker_identity_liveness(
    record: dict,
    *,
    current_identity: object = _IDENTITY_UNSET,
    identity_probe=None,
) -> tuple[str, str]:
    """Three-state worker liveness: ``live`` / ``dead`` / ``unknown``, plus reason.

    A missing fine-grained start token is genuinely indeterminate and maps to
    ``unknown``, never to ``live`` or ``dead``. A PID that now belongs to a
    different process (``pid_reused_*``) is ``dead``: the recorded worker is
    gone even though the PID number survives.
    """
    try:
        if identity_probe is not None:
            matched, reason = identity_probe(record)
        elif current_identity is _IDENTITY_UNSET:
            matched, reason = identity_matches(record)
        else:
            matched, reason = identity_matches(record, current_identity=current_identity)
    except Exception as exc:
        return "unknown", f"identity_check_error:{type(exc).__name__}"
    if reason in {
        "no_pid",
        "identity_indeterminate",
        "identity_pid_mismatch",
    } or str(reason).startswith("identity_check_error"):
        return "unknown", reason
    if matched:
        return "live", reason
    return "dead", reason


def live_timeout_outcome(
    record: dict,
    *,
    state: object = None,
    reason: object = None,
    worker_still_alive: bool | None = None,
    identity_record: dict | None = None,
) -> bool:
    """Whether a timeout outcome must remain open for a live worker."""
    outcome_reason = reason or record.get("reason") or record.get("error")
    normalized_state = (
        terminal_state_for(state, outcome_reason) if state is not None else "unknown"
    )
    if normalized_state == "idle_timeout":
        outcome_states = (state,)
    elif state == "terminal_pending":
        outcome_states = (record.get("terminal_pending_state"),)
    elif state is None or normalized_state == "unknown":
        outcome_states = (
            record.get("terminal_pending_state"),
            record.get("terminal_state"),
            record.get("state"),
        )
    else:
        # A newer explicit terminal outcome takes precedence over a stale
        # timeout state retained in the source record.
        return False
    if not any(
        terminal_state_for(outcome_state, outcome_reason) == "idle_timeout"
        for outcome_state in outcome_states
        if outcome_state is not None
    ):
        return False
    if worker_still_alive is True:
        return True
    return worker_identity_liveness(identity_record or record)[0] == "live"


def _terminal_sidecar_observation(
    record: dict,
    sidecar: dict | None = None,
) -> dict | None:
    """Return the matching sidecar when it carries a terminal verdict."""
    candidate = sidecar
    if not (
        isinstance(candidate, dict)
        and candidate.get("dispatch_id") == record.get("dispatch_id")
    ):
        status_path_value = record.get("status_path")
        if not (isinstance(status_path_value, str) and status_path_value):
            return None
        try:
            loaded = json.loads(Path(status_path_value).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        if not (
            isinstance(loaded, dict)
            and loaded.get("dispatch_id") == record.get("dispatch_id")
        ):
            return None
        candidate = loaded
    attention_marker = candidate.get("attention_marker")
    if (
        isinstance(attention_marker, dict)
        and attention_marker.get("kind") == "BLOCKED"
    ):
        return candidate
    terminal_marker = candidate.get("terminal_marker")
    if isinstance(terminal_marker, dict) and terminal_marker.get("kind") in goalflight_terminal.TERMINAL_MARKERS:
        if terminal_marker.get("kind") == "BLOCKED":
            candidate = dict(candidate)
            candidate["attention_marker"] = terminal_marker
        return candidate
    if candidate.get("terminal_pending_state") == "blocked":
        reason = candidate.get("reason") or candidate.get("error")
        marker_kind = (
            reason.get("marker_kind")
            if isinstance(reason, dict)
            else str(reason).removeprefix("marker:").split(":", 1)[0]
            if isinstance(reason, str) and reason.startswith("marker:")
            else None
        )
        if marker_kind in {"USER-NEED", "USER-CONFIRM", "FAILED"}:
            return candidate
        return None
    state = candidate.get("terminal_pending_state") or candidate.get("state")
    terminal = terminal_state_for(
        state, candidate.get("reason") or candidate.get("error")
    )
    if terminal in {"", "unknown", "watcher_stopped"}:
        return None
    return candidate


def sidecar_terminal_hold(
    record: dict,
    *,
    sidecar: dict | None = None,
) -> dict[str, str] | None:
    """Describe a held terminal sidecar, or None when there is no hold.

    A hold exists when the ledger row is not already structurally terminal, a
    matching sidecar carries a terminal verdict, and worker identity is not
    dead (``live`` or ``unknown``). Identity is re-probed on every call.
    Age is never consulted: a timer that terminalizes an indeterminate
    record is the blind sweeper this reconciler forbids.

    Unknown stays a hold until a later probe can determine identity (the
    record gains a pid, a RUNNING journal instance is copied onto it, or
    the process table becomes readable) or a human / higher-authority pass
    acts. Dead identity is not a hold -- the sidecar may be committed.
    """
    if _terminal_key(record) not in {"", "unknown", "watcher_stopped"}:
        return None
    observation = _terminal_sidecar_observation(record, sidecar)
    if observation is None:
        return None
    liveness, reason = worker_identity_liveness(record)
    if liveness == "dead":
        return None
    state = str(
        observation.get("terminal_pending_state") or observation.get("state") or ""
    )
    return {
        "liveness": liveness,
        "reason": reason,
        "sidecar_state": state,
        "terminal_state": terminal_state_for(
            state, observation.get("reason") or observation.get("error")
        ),
    }


def _is_detached_controller_dead_record(record: dict) -> bool:
    if not record.get("detached"):
        return False
    state = record.get("state")
    reason = record.get("reason") or record.get("error")
    return state == "controller_dead" or (state == "orphaned" and reason == "controller_dead")


def classify(record: dict) -> str:
    state = record.get("state", "running")
    if state in {"queued", "waiting_capacity"}:
        # Queued for a capacity slot: no worker exists yet, so the identity
        # checks below would misread this as unknown/ambiguous. It is a live,
        # expected phase of dispatch (bounded by the capacity-wait deadline).
        return "queued_capacity"
    liveness, reason = worker_identity_liveness(record)
    if _is_detached_controller_dead_record(record):
        if liveness == "unknown":
            return "unknown_no_pid" if reason == "no_pid" else "identity_indeterminate"
        if liveness == "live":
            return "expected_live"
        if reason == "dead":
            return "worker_dead"
        return f"stale_{reason}"
    if goalflight_dispatch_states.is_terminal_state(state):
        if liveness == "live":
            return "expected_live"
        if liveness == "unknown":
            return state if reason == "no_pid" else "identity_indeterminate"
        return state
    if liveness == "unknown":
        return "unknown_no_pid" if reason == "no_pid" else "identity_indeterminate"
    if liveness == "live":
        return "expected_live"
    if state == "watcher_stopped":
        return "watcher_stopped"
    return f"stale_{reason}"


def record_path(dispatch_id: str, *, create: bool = True) -> Path:
    return runs_dir(create=create) / f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"


def _is_usable_terminal_time(value: object) -> bool:
    """True when *value* is a stored terminal time, not a missing or poisoned field.

    The journal idempotent reread used to stringify SQL NULL as ``"None"``.
    That token is not a time; freezing it would block later journal backfill.
    """
    if value in (None, ""):
        return False
    return str(value).strip() not in {"None", "null"}


def preserve_first_terminal_time(record: dict, terminal_at: object = None) -> str | None:
    """Keep the first terminal instant; backfill only from journal authority.

    The journal commits ``terminal_at`` atomically with the winning transition.
    Projectors may run much later or retry indefinitely, so their wall clock is
    never terminal-ordering evidence.
    """
    existing = record.get("ended_at")
    if _is_usable_terminal_time(existing):
        return str(existing)
    if _is_usable_terminal_time(terminal_at):
        record["ended_at"] = str(terminal_at)
        return str(terminal_at)
    return None


_ATTEMPT_RESUME_METADATA_KEYS = (
    "agent",
    "account",
    "engine",
    "effective_account",
    "engine_session_id",
    "codex_session_id",
    "codex_home",
    "codex_home_owner_dispatch_id",
    "parent_dispatch_id",
    "shape",
    "worker_cwd",
    "worktree_id",
    "worktree_seat",
    "worktree_path",
    "worktree_base",
    "worktree_head",
    "worktree_branch",
    "worktree_keep_ref",
    "worktree_quarantine_ref",
    "worktree_reclaimed_dispatch_id",
    "worktree_ignored_archive",
    "model",
    "reasoning_effort",
    "read_only",
    "os_sandbox",
    "dispatch_argv",
)


def _sync_attempt_resume_metadata(record: dict) -> None:
    """Keep launch and resume facts on the journal attempt as ledger learns them."""
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    root_value = record.get("project_root")
    if not dispatch_id or root_value in (None, ""):
        return
    metadata = {
        key: record[key]
        for key in _ATTEMPT_RESUME_METADATA_KEYS
        if record.get(key) not in (None, "")
    }
    if not metadata:
        return
    root = goalflight_task.resolve_project_root_for_read(str(root_value))
    if root is None:
        return
    journal_path = goalflight_journal.resolve_journal_path(root)
    if not journal_path.is_file():
        return
    reader = goalflight_journal.Journal.open_reader(root)
    if reader.attempt_for_dispatch(dispatch_id) is None:
        return
    result = goalflight_journal.Journal(root).update_attempt_resume_metadata(
        dispatch_id, metadata
    )
    if not result.committed or result.value is not True:
        raise RuntimeError(
            f"could not persist resume metadata for dispatch {dispatch_id}: "
            f"{result.reason or 'attempt disappeared'}"
        )


def write_record(record: dict) -> Path:
    """Persist one ledger row without destroying unreadable existing evidence.

    A missing path may be created and a readable object may be updated.  A
    present row whose bytes cannot be interpreted remains authoritative
    evidence of an indeterminate outcome, so this writer refuses to replace it.
    """
    goalflight_journal.validate_dispatch_owner_fields(record)
    if record.get("project_root") not in (None, ""):
        record["project_root"] = canonicalize_project_root_on_store(
            record["project_root"]
        )
    path = _write_canonical_record(record)
    _sync_attempt_resume_metadata(record)
    return path


def _write_canonical_record(record: dict) -> Path:
    """Publish a row whose project identity was resolved before taking a lock."""
    goalflight_journal.validate_dispatch_owner_fields(record)
    path = record_path(record["dispatch_id"])
    presence = goalflight_fs.path_presence(path)
    if presence == "unknown":
        raise OSError(
            f"ledger record unreadable; refusing to overwrite {path}"
        )
    if presence == "present":
        try:
            current = json.loads(path.read_text(encoding="utf-8"))
        except OSError as exc:
            raise OSError(
                f"ledger record unreadable; refusing to overwrite {path}"
            ) from exc
        except json.JSONDecodeError as exc:
            raise OSError(
                f"ledger record unreadable; refusing to overwrite {path}"
            ) from exc
        if not isinstance(current, dict):
            raise OSError(
                f"ledger record unreadable; refusing to overwrite {path}"
            )
        current_ended_at = current.get("ended_at")
        if current_ended_at not in (None, ""):
            # The on-disk value won the first projection. A stale caller
            # cannot replace it, even if that caller carries a timestamp.
            record["ended_at"] = current_ended_at
    record["updated_at"] = utc_now()
    tmp = path.with_suffix(".json.tmp")
    with tmp.open("w", encoding="utf-8") as handle:
        handle.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    tmp.replace(path)
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return path


def _stamp_nonterminal_fields(record: dict, fields: dict) -> None:
    """Persist derived fields onto a still-non-terminal ledger row.

    Used to durably copy a RUNNING journal identity onto the record (the
    unknown-hold resolution path: the record gains a pid) and to stamp a
    sidecar hold so operator surfaces can name ``held: live`` vs
    ``held: unknown``. Never writes over an already-terminal row.
    """
    dispatch_id = str(record.get("dispatch_id") or "")
    if not dispatch_id or not fields:
        return
    with StateLock():
        current_path = record_path(dispatch_id)
        if current_path.exists():
            try:
                current = json.loads(current_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                current = dict(record)
        else:
            current = dict(record)
        if not isinstance(current, dict):
            current = dict(record)
        if _terminal_key(current) not in {"", "unknown", "watcher_stopped"}:
            return
        if all(current.get(key) == value for key, value in fields.items()):
            record.update(fields)
            return
        current.update(fields)
        write_record(current)
        record.update(fields)
        if current.get("updated_at"):
            record["updated_at"] = current["updated_at"]


def record_engine_session_id(dispatch_id: str, session_id: str) -> Path:
    """Attach a harvested engine session handle without replacing launch metadata."""
    with StateLock():
        path = record_path(dispatch_id)
        if not path.exists():
            raise FileNotFoundError(f"missing dispatch ledger record: {dispatch_id}")
        record = json.loads(path.read_text(encoding="utf-8"))
        existing = record.get("engine_session_id") or record.get("codex_session_id")
        if existing not in (None, "", session_id):
            raise ValueError(
                f"dispatch {dispatch_id} already records engine session {existing}"
            )
        record["engine_session_id"] = session_id
        engine = infer_engine(record.get("engine") or record.get("agent"))
        if engine == "codex":
            record["codex_session_id"] = session_id
        return write_record(record)


def record_codex_session_id(dispatch_id: str, session_id: str) -> Path:
    """Attach a harvested Codex rollout UUID without replacing launch metadata."""
    return record_engine_session_id(dispatch_id, session_id)


def _unreadable_record(path: Path, dispatch_id: str | None = None) -> dict:
    """Placeholder for a present-but-unreadable ledger file. Not absence."""
    return {
        "schema": SCHEMA,
        "dispatch_id": dispatch_id or path.stem,
        "state": "unreadable",
        "path": str(path),
    }


def read_record(dispatch_id: str) -> dict | None:
    return _read_record(dispatch_id)


def _read_record(dispatch_id: str) -> dict | None:
    """Read one ledger row by dispatch_id. Unreadable is not absent.

    ``read_records`` scans the whole runs dir. Recovery used to call that on
    every per-carrier lookup, so a 2500-row ledger cost seconds per claim.
    The on-disk name is ``safe_dispatch_filename(id).json``; look that up.
    """
    if not isinstance(dispatch_id, str) or not dispatch_id:
        return None
    path = record_path(dispatch_id, create=False)
    presence = goalflight_fs.path_presence(path)
    if presence == "unknown":
        return _unreadable_record(
            path, goalflight_compat.safe_dispatch_filename(dispatch_id)
        )
    if presence == "present":
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            # Archival can move a canonical row after the presence check.
            pass
        except (OSError, json.JSONDecodeError):
            return _unreadable_record(path)
        else:
            return record if isinstance(record, dict) else _unreadable_record(path)
    archive_root = runs_archive_dir(create=False)
    archive_presence = goalflight_fs.path_presence(archive_root)
    if archive_presence == "absent":
        return None
    if archive_presence == "unknown":
        return _unreadable_record(
            archive_root,
            goalflight_compat.safe_dispatch_filename(dispatch_id),
        )
    filename = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
    try:
        months = sorted(os.listdir(archive_root), reverse=True)
    except OSError:
        return _unreadable_record(archive_root, filename[:-5])
    for month in months:
        candidate = archive_root / month / filename
        if goalflight_fs.path_presence(candidate) != "present":
            continue
        path = candidate
        break
    else:
        return None
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return _unreadable_record(path)
    if not isinstance(record, dict):
        return _unreadable_record(path)
    return record


def _dispatch_parent_ids(record: dict) -> list[str]:
    envelope = (
        record.get("request_envelope")
        if isinstance(record.get("request_envelope"), dict)
        else {}
    )
    sources = [record]
    for source in (record.get("request"), envelope, envelope.get("request")):
        if isinstance(source, dict):
            sources.append(source)
    parent_ids: list[str] = []
    for source in sources:
        for key in ("parent_dispatch_id", "requeued_from", "retry_of"):
            value = source.get(key)
            if (
                isinstance(value, str)
                and value.strip()
                and value.strip() not in parent_ids
            ):
                parent_ids.append(value.strip())
    return parent_ids


class _MalformedDispatchOwnerLabel(ValueError):
    def __init__(self, value_type: str, ancestor_depth: int) -> None:
        self.value_type = value_type
        self.ancestor_depth = ancestor_depth
        super().__init__(
            "malformed controller_label at "
            + ("current dispatch record" if ancestor_depth == 0 else f"ancestor depth {ancestor_depth}")
            + f" (type {value_type})"
        )


def _dispatch_owner_label(
    record: dict | None,
    *,
    project_root: str | Path | None = None,
    seen: set[str] | None = None,
    reject_malformed: bool = False,
    _ancestor_depth: int = 0,
) -> str | None:
    """Resolve a dispatch owner through explicit parent links in the same project."""
    if not isinstance(record, dict) or record_is_unreadable(record):
        return None
    root = project_root or record.get("project_root")
    record_root = record.get("project_root")
    if root:
        if not record_root or (
            canonicalize_project_root_on_store(root)
            != canonicalize_project_root_on_store(record_root)
        ):
            return None
    label = record.get("controller_label")
    if reject_malformed:
        if label is not None and not isinstance(label, str):
            raise _MalformedDispatchOwnerLabel(type(label).__name__, _ancestor_depth)
        if isinstance(label, str) and label.strip():
            return label.strip()
    elif label and str(label).strip():
        return str(label).strip()

    visited = set(seen or ())
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    if dispatch_id:
        if dispatch_id in visited:
            return None
        visited.add(dispatch_id)
    if not root:
        return None
    for parent_id in _dispatch_parent_ids(record):
        if parent_id in visited:
            continue
        parent = read_record(parent_id)
        owner = _dispatch_owner_label(
            parent,
            project_root=root,
            seen=visited,
            reject_malformed=reject_malformed,
            _ancestor_depth=_ancestor_depth + 1,
        )
        if owner:
            return owner
    return None


def _dispatch_parent_owner_label(
    record: dict | None,
    *,
    project_root: str | Path | None = None,
    reject_malformed: bool = False,
) -> str | None:
    """Resolve an owner from parent links, excluding the record's stored label."""
    if not isinstance(record, dict) or record_is_unreadable(record):
        return None
    root = project_root or record.get("project_root")
    if not root:
        return None
    visited = set()
    dispatch_id = str(record.get("dispatch_id") or "").strip()
    if dispatch_id:
        visited.add(dispatch_id)
    for parent_id in _dispatch_parent_ids(record):
        if parent_id in visited:
            continue
        owner = _dispatch_owner_label(
            read_record(parent_id),
            project_root=root,
            seen=visited,
            reject_malformed=reject_malformed,
            _ancestor_depth=1,
        )
        if owner:
            return owner
    return None


# Pretty-printed ledger rows from write_record (indent=2, sort_keys=True)
# put the top-level "state" on its own two-space line. Nested keys indent
# further, so this is not a cache and does not need invalidation: every
# pass lists the directory and peeks current bytes. A row whose skip was
# wrong re-enters as soon as the top-level state is no longer terminal, or
# if the peek fails (compact/malformed JSON) — then we parse. Age is not
# a predicate; an old queued/running row is still parsed.
_TOP_LEVEL_STATE_RE = re.compile(r'^  "state": "([^"]*)"', re.MULTILINE)

# Work units of the last read_records() call. Tests assert parse/evaluate
# count, not wall time. Not a skip cache.
_LAST_READ_WORK = {
    "listed": 0,
    "parsed": 0,
    "skipped_terminal": 0,
}


def last_read_work() -> dict[str, int]:
    """Return a copy of the work counters from the last ``read_records`` call."""
    return dict(_LAST_READ_WORK)


def _peek_top_level_state(raw: str) -> str | None:
    """Peek the top-level state, but only from a document that looks complete.

    The state line can appear in a truncated prefix, and skipping on that
    would strand the row: the same prefix peeks the same terminal state on
    every later pass, so it would never be parsed. write_record publishes via
    tmp + fsync + replace, so no current writer can leave such a file — this
    guards a future writer that does not, and it fails toward parsing, which
    is the safe direction.
    """
    if not raw.rstrip().endswith("}"):
        return None
    match = _TOP_LEVEL_STATE_RE.search(raw)
    return match.group(1) if match else None


_LAUNCH_RECORD_CACHE = contextvars.ContextVar("launch_record_cache", default=None)


@contextlib.contextmanager
def _cache_launch_records():
    """Reuse parsed unchanged files, never the directory listing, for one launch."""
    token = _LAUNCH_RECORD_CACHE.set({"rows": {}, "reuse_before_ns": None})
    try:
        yield
    finally:
        _LAUNCH_RECORD_CACHE.reset(token)


def read_records(
    *,
    skip_terminal: bool = False,
    recent_window_days: float | None = None,
    vanished: str = "unknown",
) -> list[dict]:
    """Load ledger rows.

    Drain used to ``json.loads`` every historical row every pass, so cost
    grew with dispatch history forever (measured: scanned 2318, ~3.5 min
    against a 60s interval). Reconcile only needs non-terminal rows.

    ``skip_terminal=True`` peeks the pretty-printed top-level state and
    skips ``json.loads`` for rows that are already terminal. This is the
    cheapest correct filter: no mtime high-water and no index to
    invalidate. Two overlapping drain passes both list independently; a
    row closed by the other pass either still peeks as running (existing
    lock/progress checks apply) or peeks as terminal (correctly skipped).

    ``recent_window_days`` keeps non-terminal rows and terminal files whose
    publication mtime is inside the requested window. Old terminal files are
    skipped from parsing; the archive job uses their authoritative terminal
    timestamps before moving them out of this directory. An absent ledger
    directory returns an empty list; an indeterminate directory presence
    raises ``OSError`` so callers fail closed instead of treating an unreadable
    ledger as an observed empty one. ``vanished="unknown"`` preserves that
    fail-closed distinction for a listed name missing during the read, after
    first checking whether it was archived. Report-only scans may request
    ``vanished="absent"``.
    """
    if vanished not in {"unknown", "absent"}:
        raise ValueError("vanished must be 'unknown' or 'absent'")
    if recent_window_days is not None and (
        not math.isfinite(float(recent_window_days)) or float(recent_window_days) < 0
    ):
        raise ValueError("recent_window_days must be finite and >= 0")
    recent_cutoff = (
        time.time() - float(recent_window_days) * 86400
        if recent_window_days is not None
        else None
    )
    cache_state = _LAUNCH_RECORD_CACHE.get() if not skip_terminal and recent_cutoff is None else None
    cache = cache_state["rows"] if cache_state is not None else None
    if cache_state is not None and cache_state["reuse_before_ns"] is None:
        # Git's racy-clean rule: equal metadata cannot prove recent bytes.
        # Two seconds covers HFS/FAT granularity. A rename or write after T0
        # sets ctime >= T0 (within that granularity), so it cannot collide with
        # a cached row whose mtime AND ctime strictly precede this bound.
        cache_state["reuse_before_ns"] = time.time_ns() - 2_000_000_000
    next_cache = {}

    def identity(st):
        return (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns, st.st_size)

    records: list[dict] = []
    listed = 0
    parsed = 0
    skipped_terminal = 0
    path = runs_dir(create=False)
    presence = goalflight_fs.path_presence(path)
    if presence == "absent":
        if cache is not None:
            cache.clear()
        _LAST_READ_WORK.update(listed=0, parsed=0, skipped_terminal=0)
        return records
    if presence == "unknown":
        # The caller must fail closed: an unsearchable ancestor can conceal
        # every queued, live, and terminal row at once.  Raising preserves the
        # distinction from a successfully observed empty ledger.
        raise OSError(f"ledger directory unreadable: {path}")
    # pathlib.Path.glob on an unreadable directory returns [] without raising
    # (observed). os.listdir raises OSError, which callers that distinguish
    # UNKNOWN from empty must see -- an unlistable ledger is not "no records".
    names = os.listdir(path)
    for name in sorted(names):
        if not name.endswith(".json"):
            continue
        listed += 1
        p = path / name
        key = None
        file_identity = None
        try:
            listed_stat = p.stat()
            file_identity = (
                listed_stat.st_dev,
                listed_stat.st_ino,
                listed_stat.st_mtime_ns,
                listed_stat.st_size,
            )
        except OSError:
            listed_stat = None
        if cache is not None:
            if listed_stat is not None:
                key = identity(listed_stat)
            previous = cache.get(p)
            if key is not None and previous is not None and previous[0] == key and max(key[2], key[3]) < cache_state["reuse_before_ns"] and os.access(p, os.R_OK):
                records.append(copy.deepcopy(previous[1]))
                next_cache[p] = previous
                continue
        try:
            raw = p.read_text()
        except FileNotFoundError:
            # A terminal row may have moved to month-partitioned archive
            # storage while this snapshot was being read. Reuse it when found;
            # otherwise ownership-sensitive scans must retain uncertainty.
            archived = read_record(p.stem)
            if archived is not None:
                if skip_terminal and is_terminal_state(_terminal_key(archived)):
                    skipped_terminal += 1
                    continue
                if (
                    recent_cutoff is not None
                    and is_terminal_state(_terminal_key(archived))
                    and (terminal_at := _terminal_record_time(archived)) is not None
                    and terminal_at.timestamp() < recent_cutoff
                ):
                    skipped_terminal += 1
                    continue
                records.append(archived)
            elif _has_preworker_discard_tombstone(p.stem, file_identity):
                continue
            elif vanished == "unknown":
                records.append(_unreadable_record(p, p.stem))
            continue
        except OSError:
            parsed += 1
            records.append(_unreadable_record(p))
            continue
        peeked = (
            _peek_top_level_state(raw)
            if skip_terminal or recent_cutoff is not None else None
        )
        if skip_terminal:
            if peeked is not None and goalflight_dispatch_states.is_terminal_state(peeked):
                skipped_terminal += 1
                continue
        if (
            recent_cutoff is not None
            and peeked is not None
            and goalflight_dispatch_states.is_terminal_state(peeked)
        ):
            try:
                if p.stat().st_mtime < recent_cutoff:
                    skipped_terminal += 1
                    continue
            except FileNotFoundError:
                continue
            except OSError:
                parsed += 1
                records.append(_unreadable_record(p))
                continue
        try:
            row = json.loads(raw)
        except json.JSONDecodeError:
            records.append(_unreadable_record(p))
        else:
            records.append(row)
            if cache is not None and key is not None:
                try:
                    if key == identity(p.stat()):
                        next_cache[p] = (key, copy.deepcopy(row))
                except OSError:
                    pass  # changed/disappeared evidence must not seed the cache
        parsed += 1
    if cache is not None:
        cache.clear()
        cache.update(next_cache)
    _LAST_READ_WORK.update(
        listed=listed, parsed=parsed, skipped_terminal=skipped_terminal
    )
    return records


def _read_archived_records(*, include_source_path: bool = False) -> list[dict]:
    """Load archived rows for reconciliation, which repairs terminal history."""
    archive_root = runs_archive_dir(create=False)
    presence = goalflight_fs.path_presence(archive_root)
    if presence == "absent":
        return []
    if presence == "unknown":
        raise OSError(f"ledger archive unreadable: {archive_root}")
    records: list[dict] = []
    for month in sorted(os.listdir(archive_root), reverse=True):
        month_dir = archive_root / month
        if not month_dir.is_dir():
            unreadable = _unreadable_record(month_dir)
            unreadable["archive_error"] = "not_directory"
            records.append(unreadable)
            continue
        for name in sorted(os.listdir(month_dir)):
            if not name.endswith(".json"):
                continue
            path = month_dir / name
            try:
                record = json.loads(path.read_text())
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                unreadable = _unreadable_record(path)
                unreadable["archive_error"] = type(exc).__name__
                records.append(unreadable)
                continue
            if isinstance(record, dict):
                record["_archived_record"] = True
                if include_source_path:
                    record["_archive_path"] = str(path)
                records.append(record)
            else:
                unreadable = _unreadable_record(path)
                unreadable["archive_error"] = "not_object"
                records.append(unreadable)
    return records


def record_is_unreadable(record: dict | None) -> bool:
    """True when *record* is the placeholder ``read_records`` inserts for a bad file.

    Production never raises on corrupt ledger JSON. Callers that treat the
    placeholder as a settled terminal invent a verdict they did not observe.
    """
    return isinstance(record, dict) and record.get("state") == "unreadable"


def prelaunch_without_worker_evidence(record: dict | None) -> bool:
    """Whether a prelaunch row proves no worker process could have started.

    Session handles can be copied from a parent dispatch, so they are not
    worker evidence. Process identity, worker cwd, or any spawn marker is.
    """
    if not isinstance(record, dict) or record.get("prelaunch_failure") is not True:
        return False
    if any(
        record.get(key) not in (None, "", {}, [])
        for key in (
            "worker_pid",
            "worker_identity",
            "expected_worker_identity",
            "worker_pgid",
            "worker_instance",
            "worker_process_identity",
            "worker_cwd",
        )
    ):
        return False
    if record.get("worker_spawn_attempted") not in (None, False):
        return False
    return record.get("spawn_state") in (None, "", "none")


def infer_engine(agent: object) -> str:
    if not isinstance(agent, str) or not agent:
        return "unknown"
    for suffix in ("-acp", "-dispatch"):
        if agent.endswith(suffix) and len(agent) > len(suffix):
            return agent[: -len(suffix)]
    return agent


def infer_shape(record: dict) -> str:
    shape = record.get("shape")
    if isinstance(shape, str) and shape in {"bash", "acp"}:
        return shape
    os_sandbox = record.get("os_sandbox")
    if isinstance(os_sandbox, dict):
        sandbox_shape = os_sandbox.get("shape")
        if isinstance(sandbox_shape, str) and sandbox_shape in {"bash", "acp"}:
            return sandbox_shape
    transport = record.get("transport")
    if transport == "acp":
        return "acp"
    if transport == "dispatch":
        return "bash"
    return "unknown"


def terminal_state_for(state: object, reason: object = None) -> str:
    """Return shared terminal authority without inventing an error verdict.

    ``unknown`` covers live, attention, salvage, unreadable, and unrecognised
    states.  Callers must keep those records non-terminal; known success and
    failure states are still closed by the shared dispatch-state vocabulary.
    """
    return goalflight_dispatch_states.terminal_state_for(state, reason)


def _split_task_ids(values: object) -> list[str]:
    out: list[str] = []
    raw_values = values if isinstance(values, list) else [values]
    for value in raw_values:
        if not isinstance(value, str):
            continue
        for part in value.split(","):
            task_id = part.strip()
            if task_id and task_id not in out:
                out.append(task_id)
    return out


def task_ids_from_args(args: argparse.Namespace) -> list[str]:
    values = []
    values.extend(_split_task_ids(getattr(args, "task_id", None)))
    values.extend(_split_task_ids(getattr(args, "task_ids", None)))
    out: list[str] = []
    for task_id in values:
        if task_id not in out:
            out.append(task_id)
    return out


def failure_envelope(reason: object) -> dict | None:
    if reason in (None, ""):
        return None
    if isinstance(reason, dict):
        return {"error": reason}
    if isinstance(reason, list):
        return {"error": reason}
    return {"reason": str(reason)}


def _terminal_key(record: dict) -> str:
    terminal_state = record.get("terminal_state")
    if terminal_state:
        return str(terminal_state)
    return terminal_state_for(record.get("state"), record.get("reason") or record.get("error"))


def _terminal_record_time(record: dict) -> dt.datetime | None:
    for field in ("ended_at", "updated_at"):
        parsed = parse_utc(record.get(field))
        if parsed is not None:
            return parsed
    return None


def _prune_preworker_discard_tombstones(cutoff: dt.datetime) -> None:
    tombstone_dir = runs_tombstone_dir(create=False)
    if goalflight_fs.path_presence(tombstone_dir) != "present":
        return
    for path in tombstone_dir.iterdir():
        if not path.is_file():
            continue
        if path.name.endswith(".tmp"):
            try:
                expired = dt.datetime.fromtimestamp(
                    path.stat().st_mtime, tz=dt.timezone.utc
                ) < cutoff
            except OSError:
                continue
            if expired:
                path.unlink(missing_ok=True)
            continue
        if not path.name.endswith(".json"):
            continue
        try:
            tombstone = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            try:
                expired = dt.datetime.fromtimestamp(
                    path.stat().st_mtime, tz=dt.timezone.utc
                ) < cutoff
            except OSError:
                continue
            if expired:
                path.unlink(missing_ok=True)
            continue
        if not isinstance(tombstone, dict):
            continue
        tombstone_at = parse_utc(tombstone.get("timestamp"))
        if (
            tombstone.get("state") == "discarded_preworker"
            and tombstone_at is not None
            and tombstone_at < cutoff
        ):
            path.unlink(missing_ok=True)


def archive_terminal_records(
    *, now: dt.datetime | None = None, deadline: float | None = None,
) -> dict[str, object]:
    """Scan unlocked; move only rows whose eligibility still holds under lock."""
    import goalflight_reap_dispatch_homes as reaper

    current = (now or dt.datetime.now(dt.timezone.utc)).astimezone(dt.timezone.utc)
    cutoff = current - dt.timedelta(days=TERMINAL_RECORD_RETENTION_DAYS)
    summary: dict[str, object] = {
        "moved": 0, "skipped": 0, "remaining": 0, "cutoff": cutoff.isoformat(),
    }
    source_dir = runs_dir(create=False)
    archive_root = runs_archive_dir(create=False)
    lock = StateLock() if deadline is None else StateLock.try_acquire(deadline)
    if lock is None:
        summary["deadline_reached"] = True
        return summary
    with lock:
        if deadline is not None and time.monotonic() >= deadline:
            summary["deadline_reached"] = True
            return summary
        _prune_preworker_discard_tombstones(cutoff)
    presence = goalflight_fs.path_presence(source_dir)
    if presence == "absent":
        return summary
    if presence == "unknown":
        raise OSError(f"ledger directory unreadable: {source_dir}")

    def eligible(record: dict) -> bool:
        terminal_at = _terminal_record_time(record)
        return (
            goalflight_dispatch_states.is_terminal_state(_terminal_key(record))
            and terminal_at is not None and terminal_at < cutoff
            and not reaper._scratch_chain_unharvested({"row"}, {"row": record})
        )

    # Ledger writers publish by atomic replace. A directory change invalidates
    # the reference inventory; abandon this sweep rather than parse it locked.
    directory_version = source_dir.stat().st_mtime_ns
    candidates: list[Path] = []
    references: set[str] = set()
    for name in sorted(os.listdir(source_dir)):
        if deadline is not None and time.monotonic() >= deadline:
            summary["deadline_reached"] = True
            summary["remaining"] = len(candidates)
            return summary
        if not name.endswith(".json"):
            continue
        source = source_dir / name
        try:
            record = json.loads(source.read_text(encoding="utf-8"))
            if not isinstance(record, dict):
                raise ValueError("ledger row is not an object")
        except (OSError, ValueError):
            # An unreadable row may own a resume reference.
            summary["reason"] = "ledger_unreadable"
            return summary
        if not goalflight_dispatch_states.is_terminal_state(_terminal_key(record)):
            for field in ("parent_dispatch_id", "codex_home_owner_dispatch_id", "requeued_from"):
                value = record.get(field)
                if value:
                    references.add(goalflight_compat.safe_dispatch_filename(str(value)))
        if eligible(record):
            candidates.append(source)
        else:
            summary["skipped"] += 1
    summary["remaining"] = len(candidates)
    for source in candidates:
        if deadline is not None and time.monotonic() >= deadline:
            summary["deadline_reached"] = True
            break
        lock = StateLock() if deadline is None else StateLock.try_acquire(deadline)
        if lock is None:
            summary["deadline_reached"] = True
            break
        with lock:
            if source_dir.stat().st_mtime_ns != directory_version:
                summary["reason"] = "ledger_changed"
                break
            if deadline is not None and time.monotonic() >= deadline:
                summary["deadline_reached"] = True
                break
            pending = reaper._pending_codex_home_resume_ids()
            if pending is None:
                summary["reason"] = "queue_unreadable"
                break
            if deadline is not None and time.monotonic() >= deadline:
                summary["deadline_reached"] = True
                break
            record = read_record(source.stem)
            if (
                record is None or record_is_unreadable(record)
                or not eligible(record)
                or source.stem in references
                or source.stem in {
                    goalflight_compat.safe_dispatch_filename(value) for value in pending
                }
            ):
                summary["skipped"] += 1
                summary["remaining"] -= 1
                continue
            terminal_at = _terminal_record_time(record)
            destination = archive_root / terminal_at.strftime("%Y-%m") / source.name
            destination_presence = goalflight_fs.path_presence(destination)
            if destination_presence != "absent":
                print(f"goalflight_ledger: archive skipped {source.name}: "
                      f"destination {destination_presence}: {destination}", file=sys.stderr)
                summary["skipped"] += 1
                summary["remaining"] -= 1
                continue
            destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            source.replace(destination)
            directory_version = source_dir.stat().st_mtime_ns
            summary["moved"] += 1
            summary["remaining"] -= 1
            for directory in (source_dir, archive_root, destination.parent):
                fd = os.open(directory, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
    return summary


def elapsed_seconds(record: dict, ended_at: str | None = None) -> float | None:
    raw = record.get("elapsed_s")
    if isinstance(raw, (int, float)):
        return round(float(raw), 3)
    start = parse_utc(record.get("started_at"))
    end = parse_utc(ended_at or record.get("ended_at"))
    if not start or not end:
        return None
    elapsed = (end - start).total_seconds()
    if elapsed < 0:
        return None
    return round(elapsed, 3)


def _muse_policy_terminal_override(
    record: dict,
    *,
    state: str,
    reason: object,
    terminal_state: str | None = None,
    prelaunch_failure: bool | None = None,
) -> dict | None:
    """Classify Muse policy evidence for each journal terminal entry path."""
    if (
        str(record.get("agent") or "").strip().casefold() != "muse"
        or prelaunch_failure is True
        or record.get("prelaunch_failure") is True
    ):
        return None
    proposed_outcome = {
        "state": state,
        "terminal_state": terminal_state or terminal_state_for(state, reason),
        "reason": reason,
    }
    tail_path = record.get("stdout_path") or record.get("tail_path")
    if not isinstance(tail_path, (str, Path)) or not str(tail_path).strip():
        return {
            "defer_reason": "muse_policy_evidence_unknown: dispatch tail path missing"
        }
    failure = goalflight_terminal.muse_failure_from_tail(Path(tail_path))
    if failure is None:
        return None
    if failure.get("state") == "policy_evidence_unknown":
        return {"defer_reason": str(failure["reason"])}
    return {
        "proposed_outcome": proposed_outcome,
        "failure": failure,
        "state": str(failure["state"]),
        "reason": failure["reason"],
    }


def commit_terminal_authority(
    record: dict,
    *,
    state: str,
    reason: object,
    terminal_state: str | None = None,
    worker_still_alive: bool | None = None,
    headline: str | None = None,
    prelaunch_failure: bool | None = None,
) -> goalflight_journal.WriteResult[goalflight_journal.TerminalCommit]:
    """Sole journal emitter used by every terminal classifier."""
    policy = _muse_policy_terminal_override(
        record,
        state=state,
        reason=reason,
        terminal_state=terminal_state,
        prelaunch_failure=prelaunch_failure,
    )
    if policy is not None and policy.get("defer_reason"):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.RETRYABLE,
            reason=str(policy["defer_reason"]),
        )
    muse_policy_override = None
    if policy is not None:
        muse_policy_override = {
            "proposed_outcome": policy["proposed_outcome"],
            "failure": policy["failure"],
        }
        state = str(policy["state"])
        reason = policy["reason"]
        terminal_state = None
    resolved_terminal = terminal_state or terminal_state_for(state, reason)
    if (
        terminal_state is None
        and state in goalflight_dispatch_states.LAUNCHER_BLOCKED_STATES
    ):
        # Preserve launcher/admission refusals through terminal normalization.
        resolved_terminal = state
    if (
        terminal_state is None
        and resolved_terminal not in goalflight_dispatch_states.TERMINAL_STATES
    ):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.RETRYABLE,
            reason=f"derived outcome {resolved_terminal!r} is not terminal",
        )
    if live_timeout_outcome(
        record,
        state=resolved_terminal,
        reason=reason,
        worker_still_alive=worker_still_alive,
    ):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.RETRYABLE,
            reason="timeout outcome deferred while worker is still alive",
        )
    if (
        muse_policy_override is None
        and state == "watcher_stopped"
        and worker_still_alive is True
    ):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.RETRYABLE,
            reason="watcher_stopped outcome deferred while worker is still alive",
        )
    outcome_record = {
        **record,
        "state": state,
        "reason": reason,
        "terminal_state": resolved_terminal,
    }
    # The caller has just probed liveness; the record's reason may be stale.
    worker_liveness = goalflight_terminal.worker_liveness_from_probe(
        False if prelaunch_failure is True else worker_still_alive
    )
    provisional_record = dict(outcome_record)
    for authority_field in (
        "_wait_journal_terminal",
        "_wait_file_snapshots_corroborated",
        "terminal_event_uuid",
    ):
        provisional_record.pop(authority_field, None)
    reason_has_marker_kind = (
        isinstance(reason, dict) and isinstance(reason.get("marker_kind"), str)
    ) or (isinstance(reason, str) and reason.startswith("marker:"))
    # Only a caller override or a raw terminal verdict can supersede retained
    # observations; derived nonterminal classifications leave them intact.
    current_outcome_supersedes_retained_markers = (
        terminal_state is not None
        or state in goalflight_dispatch_states.TERMINAL_STATES
        or reason_has_marker_kind
    )
    if current_outcome_supersedes_retained_markers:
        # This call's verdict outranks marker snapshots left on the record.
        # Keep retained evidence only when the call supplies no terminal outcome.
        for marker_field in ("terminal_marker", "last_marker", "attention_marker"):
            provisional_record.pop(marker_field, None)
    if goalflight_terminal.blocked_outcome_is_provisional(
        provisional_record, worker_liveness
    ):
        return goalflight_journal.WriteResult(
            goalflight_journal.WriteDisposition.RETRYABLE,
            reason="blocked outcome remains provisional while worker liveness is not dead",
        )
    dispatch_id = str(record.get("dispatch_id") or "")
    project_root = record.get("project_root") or Path.cwd()
    authority = goalflight_journal.open_or_create_journal(project_root)
    attempt = authority.attempt_for_dispatch(dispatch_id)
    if attempt is None:
        owner_label = str(record.get("controller_label") or "").strip()
        owner_session = str(record.get("controller_session_id") or "").strip()
        prepared = authority.prepare_attempt(
            dispatch_id,
            owner_controller_label=owner_label or None,
            owner_session_nonce=owner_session if owner_label and owner_session else None,
        )
        if not prepared.committed or prepared.value is None:
            return goalflight_journal.WriteResult(
                prepared.disposition,
                attempts=prepared.attempts,
                reason=prepared.reason,
            )
        attempt = prepared.value
    marker_kind = reason.get("marker_kind") if isinstance(reason, dict) else None
    event_type = (
        "user_need"
        if marker_kind == "USER-NEED"
        else "user_confirm"
        if marker_kind == "USER-CONFIRM"
        else "result"
        if resolved_terminal == "complete"
        else "blocked"
    )
    observation: dict[str, object] = {
        "state": state,
        "terminal_state": resolved_terminal,
        "outcome": failure_envelope(reason) or {},
        "worker_still_alive": worker_still_alive,
    }
    if record.get("unharvested_work") is True:
        observation["unharvested_work"] = True
    if muse_policy_override is not None:
        observation["muse_policy_override"] = muse_policy_override
    if isinstance(headline, str) and headline.strip():
        observation["headline"] = headline.strip()
    if prelaunch_failure is not None:
        observation["prelaunch_failure"] = bool(prelaunch_failure)
    observation = goalflight_output_redact.redact_data(observation)
    return authority.commit_terminal(
        attempt.attempt_id,
        terminal_state=resolved_terminal,
        observation=observation,
        event_type=event_type,
    )


def controller_attribution_from_active_lease(
    project_root: str | Path,
    *,
    dispatch_id: str | None = None,
    dispatch_record: dict | None = None,
    ambient_is_dispatcher: bool = False,
) -> dict[str, str]:
    """Return dispatch-bound (or explicitly trusted ambient) ownership.

    Recovery callers must supply the dispatch's own record. Ambient identity
    is accepted only for callers known to run in the dispatching controller.
    In either case, the exact label/nonce pair must still match its active
    lease in this project.
    """
    if isinstance(dispatch_record, dict):
        if not dispatch_id or dispatch_record.get("dispatch_id") != dispatch_id:
            return {}
        label = str(dispatch_record.get("controller_label") or "").strip()
        nonce = str(dispatch_record.get("controller_session_id") or "").strip()
        if not label and not nonce and ambient_is_dispatcher:
            label = str(os.environ.get("GOALFLIGHT_CONTROLLER_LABEL") or "").strip()
            nonce = str(
                os.environ.get("GOALFLIGHT_CONTROLLER_LEASE_NONCE")
                or os.environ.get("GOALFLIGHT_CONTROLLER_SESSION_ID")
                or ""
            ).strip()
    elif ambient_is_dispatcher:
        label = str(os.environ.get("GOALFLIGHT_CONTROLLER_LABEL") or "").strip()
        nonce = str(
            os.environ.get("GOALFLIGHT_CONTROLLER_LEASE_NONCE")
            or os.environ.get("GOALFLIGHT_CONTROLLER_SESSION_ID")
            or ""
        ).strip()
    else:
        return {}
    if not label or not nonce:
        return {}
    try:
        lease = goalflight_journal.Journal.open_reader(project_root).active_lease(label)
    except (
        OSError,
        ValueError,
        goalflight_journal.JournalBusy,
        goalflight_journal.JournalDisappeared,
        goalflight_journal.JournalIOError,
    ):
        return {}
    if lease is None or lease.nonce != nonce:
        return {}
    return {"controller_label": lease.label, "controller_session_id": lease.nonce}


def _record_terminal_owner_gap(
    project_root: str | Path,
    *,
    dispatch_id: str,
    state: object,
    reason: object,
    source: str,
    owner_controller_label: object = None,
) -> goalflight_journal.WriteResult[dict[str, object]]:
    """Keep an unowned terminal outcome discoverable without minting an attempt."""
    resolved_state = str(state or "failed")
    resolved_terminal = terminal_state_for(resolved_state, reason)
    payload = goalflight_output_redact.redact_data(
        {
            "dispatch_id": dispatch_id,
            "state": resolved_state,
            "terminal_state": resolved_terminal,
            "outcome": failure_envelope(reason) or {},
            "source": source,
            "text": (
                f"terminal outcome {resolved_terminal!r} for {dispatch_id} "
                "could not be assigned because dispatch ownership is unavailable"
            ),
        }
    )
    authority = goalflight_journal.open_or_create_journal(project_root)
    # Only ownerless anomalies use the wildcard so a controller can find them.
    attention_recipient = (
        "*"
        if owner_controller_label in (None, "")
        else goalflight_journal.validate_controller_label(
            owner_controller_label, field="owner_controller_label"
        )
    )
    return authority.record_system_attention(
        item_type="terminal_owner_unavailable",
        reason="dispatch_owner_missing",
        dedupe_namespace="terminal-owner-gap",
        dedupe_key=dispatch_id,
        payload=payload,
        recipient_label=attention_recipient,
    )


def claim_attempt_running(
    project_root: Path | str,
    dispatch_id: str,
    worker_pid: int,
) -> goalflight_journal.AttemptIdentity:
    """Mark STARTING -> RUNNING from the unsandboxed watcher after spawn.

    Spawn return is the RUNNING moment: the OS has already created the
    process. This does not infer liveness from later I/O. If the worker
    died between spawn and this call, stamp ``{"pid": worker_pid}`` so
    reconciler classifies worker_dead instead of abandoning a launch
    that did start. A second call on an already-RUNNING attempt is a
    no-op so handshake retries and mocked spawn paths can share one
    owner.
    """
    if not isinstance(worker_pid, int) or worker_pid <= 0:
        raise ValueError("worker_pid must be a positive int")
    authority = goalflight_journal.Journal(project_root)
    attempt = authority.attempt_for_dispatch(dispatch_id)
    if attempt is None:
        raise RuntimeError(f"prepared attempt missing for {dispatch_id}")
    if attempt.lifecycle_state == goalflight_journal.ATTEMPT_RUNNING:
        return attempt
    if attempt.lifecycle_state != goalflight_journal.ATTEMPT_STARTING:
        raise RuntimeError(
            f"attempt {attempt.attempt_id} entered {attempt.lifecycle_state} before RUNNING"
        )
    result = authority.mark_attempt_running(
        attempt.attempt_id,
        attempt.launch_token,
        launch_epoch=attempt.launch_epoch,
        worker_instance=process_identity(worker_pid) or {"pid": worker_pid},
    )
    if not result.committed or result.value is None:
        raise RuntimeError(f"RUNNING claim lost for {dispatch_id}: {result.reason}")
    return result.value


def wait_attempt_running(
    project_root: Path | str,
    dispatch_id: str,
    *,
    timeout_s: float = 10.0,
) -> goalflight_journal.AttemptIdentity:
    authority = goalflight_journal.Journal.open_reader(project_root)
    deadline = time.monotonic() + timeout_s
    while True:
        attempt = authority.attempt_for_dispatch(dispatch_id)
        if attempt is None:
            raise RuntimeError(f"prepared attempt missing for {dispatch_id}")
        if attempt.lifecycle_state == goalflight_journal.ATTEMPT_RUNNING:
            return attempt
        if attempt.lifecycle_state != goalflight_journal.ATTEMPT_STARTING:
            raise RuntimeError(
                f"attempt {attempt.attempt_id} entered {attempt.lifecycle_state} before RUNNING"
            )
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"worker did not claim attempt {attempt.attempt_id} RUNNING within {timeout_s:.1f}s"
            )
        time.sleep(0.01)


#: Disposition reported when a state="running" record arrives before the
#: worker's asynchronous RUNNING claim has landed in the journal. This is a
#: startup race, not a lost compare-and-swap: the claim is still in flight,
#: so the refusal is retryable by waiting. Callers must key on this
#: structured field, never on the human-readable error text. The string must
#: match cmd_record's state="running" not-yet-RUNNING payload (committed
#: behaviour; do not re-fabricate "cas_lost").
RECORD_DISPOSITION_ATTEMPT_NOT_YET_RUNNING = "attempt_not_yet_running"

# Closed-launch refusal under StateLock. Not the retryable startup race.
RECORD_DISPOSITION_RUNNING_REGISTRATION_REFUSED = "running_registration_refused"

#: Bounded deadline for re-recording a state="running" transition refused
#: with RECORD_DISPOSITION_ATTEMPT_NOT_YET_RUNNING.
#:
#: Derivation:
#:   premise — the missing event is the worker's RUNNING claim, exactly one
#:     journal write: claim_attempt_running is open + read + one bounded CAS
#:     transaction (mark_attempt_running).
#:   cost — the journal bounds a single write transaction at
#:     transaction_budget_s = 1.0s (goalflight_journal); the observed
#:     uncontended cost of the claim itself is milliseconds.
#:   contention — roughly nine controllers share this box, and a project
#:     journal's writers (controller, watchers, fleet sweep) serialize on the
#:     writer lock. A pathological queue of ~10 writers each burning their
#:     entire 1s budget clears in ~10s; the realistic contended wait for one
#:     claim is far under a second.
#:   anchor — wait_attempt_running above already defaults to timeout_s=10.0
#:     for this exact wait (worker claims RUNNING); 10s is the codebase's
#:     sanctioned bound for the claim to land.
#:   sanity — 10s is 10x the journal's own worst-case single-write budget and
#:     matches the pathological ~10-writer contention estimate, and the poll
#:     below uses a read-only peek (Journal.open_reader takes no writer lock),
#:     so the retry loop itself adds no write contention.
RECORD_STARTUP_RACE_RETRY_BUDGET_S = 10.0


def parse_record_refusal(captured_stdout: str) -> dict | None:
    """Return the structured refusal payload cmd_record printed, if any.

    cmd_record emits one JSON object per refused transition
    ({"ok": False, "disposition": ..., "retryable": ..., "error": ...}).
    Parse that payload — never pattern-match the human error text — so
    callers key on ``disposition``/``retryable``.
    """
    refusal = None
    for line in captured_stdout.splitlines():
        stripped = line.strip()
        if not stripped.startswith("{"):
            continue
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and payload.get("ok") is False:
            refusal = payload
    return refusal


def is_retryable_startup_race(refusal: dict | None) -> bool:
    """True when the refusal is the startup race, i.e. retryable by waiting."""
    return (
        isinstance(refusal, dict)
        and refusal.get("disposition") == RECORD_DISPOSITION_ATTEMPT_NOT_YET_RUNNING
        and refusal.get("retryable") is True
    )


def worker_spawn_state(worker_pid: int | None) -> str:
    """Three-state answer to "was a worker process spawned on this path?"

    The spawn helpers either return the child's positive pid or raise, so
    None is definitive: no spawn happened here. A positive int names the
    spawned process. Anything else is indeterminate — and indeterminate is
    NOT "no worker": callers must take the safe branch (write the status file
    and warn), because a spurious status file costs an operator one warning
    read, while a missing one costs duplicated work and a two-writer tree
    collision.
    """
    if worker_pid is None:
        return "none"
    if isinstance(worker_pid, bool) or not isinstance(worker_pid, int):
        return "unknown"
    return "spawned" if worker_pid > 0 else "unknown"


def retry_record_after_startup_race(
    record_once,
    initial_code: int,
    initial_refusal: dict | None,
    *,
    project_root: Path | str,
    dispatch_id: str,
    timeout_s: float = RECORD_STARTUP_RACE_RETRY_BUDGET_S,
    poll_s: float = 0.05,
) -> tuple[int, dict | None]:
    """Re-record a startup-race-refused transition once the attempt is RUNNING.

    ``record_once`` performs one record attempt and returns
    ``(exit_code, refusal_payload_or_None)``; the initial attempt's result is
    passed in so the original refusal survives a deadline that expires before
    the attempt ever reaches RUNNING. An attempt that reaches a final state
    can never be claimed, so the wait ends early instead of burning the whole
    budget. Returns the last ``(exit_code, refusal)``; ``(0, None)`` means
    the re-record committed. The peek is read-only (open_reader takes no
    writer lock), so polling does not contend with the in-flight claim.
    """
    deadline = time.monotonic() + timeout_s
    code, refusal = initial_code, initial_refusal
    reader = None
    attempt_no = 0
    while time.monotonic() < deadline:
        if reader is None:
            try:
                reader = goalflight_journal.Journal.open_reader(
                    project_root, persistent=True
                )
            except Exception:
                reader = None
        attempt = None
        if reader is not None:
            try:
                attempt = reader.attempt_for_dispatch(dispatch_id)
            except Exception:
                reader = None
        if attempt is None:
            delay = _capped_backoff_s(poll_s, attempt_no, cap_s=0.25)
            attempt_no += 1
            time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
            continue
        if attempt.lifecycle_state in goalflight_journal.ATTEMPT_FINAL_STATES:
            break
        if attempt.lifecycle_state == goalflight_journal.ATTEMPT_RUNNING:
            code, refusal = record_once()
            if code == 0 or not is_retryable_startup_race(refusal):
                break
        delay = _capped_backoff_s(poll_s, attempt_no, cap_s=0.25)
        attempt_no += 1
        time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
    return code, refusal


def scan_surplus(records: list[dict], limit: int = 20) -> list[dict] | None:
    """Return surplus workers, or ``None`` when the process scan is unavailable.

    An empty list means the process table was read successfully and contained
    no unledgered worker-like process.  Indeterminate scans stay visible so an
    operator never treats missing process-table access as proof of safety.
    """
    known = {int(r["worker_pid"]) for r in records if r.get("worker_pid")}
    known.update(int(r["controller_pid"]) for r in records if r.get("controller_pid"))
    try:
        out = subprocess.check_output(
            ["ps", "ax", "-o", "pid=", "-o", "comm=", "-o", "args="],
            text=True,
            encoding="utf-8",
            errors="replace",
            stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    surplus: list[dict] = []
    for line in out.splitlines():
        parts = line.strip().split(None, 2)
        if len(parts) < 2:
            continue
        try:
            pid = int(parts[0])
        except ValueError:
            continue
        if pid in known:
            continue
        comm = parts[1]
        args = parts[2] if len(parts) > 2 else ""
        haystack = f"{comm} {args}"
        # Kimi executes from an off-PATH absolute location. Match its executable
        # basename, not arbitrary argv prose mentioning "kimi".
        if Path(comm).name == KIMI_WORKER_BASENAME or any(
            pattern in haystack for pattern in WORKER_PATTERNS
        ):
            surplus.append({"pid": pid, "comm": comm, "args": args[:240]})
        if len(surplus) >= limit:
            break
    return surplus


def _running_registration_refusal(
    dispatch_id: str,
    existing: dict | None,
    authority: goalflight_journal.Journal,
) -> str | None:
    """Why this running publish must not replace the closed launch."""
    if isinstance(existing, dict) and (
        goalflight_dispatch_states.is_terminal_state(existing.get("state"))
        or goalflight_dispatch_states.is_terminal_state(existing.get("terminal_state"))
    ):
        return "ledger row is terminal"
    attempt = authority.attempt_for_dispatch(dispatch_id)
    if attempt is None or attempt.lifecycle_state != goalflight_journal.ATTEMPT_RUNNING:
        return "journal attempt is not RUNNING"
    return None


def cmd_record(args: argparse.Namespace) -> int:
    dispatch_id = args.dispatch_id or str(uuid.uuid4())
    worker_identity = process_identity(args.worker_pid)
    request_envelope = None
    request_envelope_json = getattr(args, "request_envelope_json", None)
    if request_envelope_json:
        try:
            parsed_envelope = json.loads(request_envelope_json)
        except (TypeError, ValueError, json.JSONDecodeError):
            parsed_envelope = None
        if isinstance(parsed_envelope, dict):
            request_envelope = parsed_envelope
    parent_dispatch_id = getattr(args, "parent_dispatch_id", None)
    parent_link_id = parent_dispatch_id
    if not parent_link_id and request_envelope is not None:
        parent_ids = _dispatch_parent_ids({"request_envelope": request_envelope})
        parent_link_id = parent_ids[0] if parent_ids else None
    inherited_controller_label = None
    inherited_owner_malformed = False
    if parent_link_id:
        parent_record = read_record(str(parent_link_id))
        try:
            _dispatch_parent_owner_label(
                parent_record,
                project_root=getattr(args, "project_root", None),
                reject_malformed=True,
            )
            inherited_controller_label = _dispatch_owner_label(
                parent_record,
                project_root=getattr(args, "project_root", None),
                reject_malformed=True,
            )
        except _MalformedDispatchOwnerLabel:
            inherited_owner_malformed = True
    # Ownership comes from the long-lived controller beacon. This command is
    # commonly called by short-lived dispatcher/runner processes, whose pids
    # are implementation details rather than evidence of a controller.
    controller_pid = getattr(args, "controller_pid", None)
    controller_session_id = getattr(args, "controller_session_id", None)
    controller_label = getattr(args, "controller_label", None)
    has_controller_identity = bool(
        controller_session_id and controller_pid is not None
    )
    owner_controller_label = None
    if not has_controller_identity:
        controller_pid = None
        controller_session_id = None
        if inherited_owner_malformed:
            # A CLI label may itself have been copied from the malformed parent.
            # Leave the row ownerless and preserve its parent link for strict
            # authority checks instead of materializing a coerced string.
            controller_label = None
        else:
            controller_label = goalflight_journal.validate_controller_label(
                controller_label, field="controller_label"
            )
            controller_label = (
                str(controller_label)[:64]
                if controller_label
                else (inherited_controller_label[:64] if inherited_controller_label else None)
            )
        owner_controller_label = controller_label
    else:
        controller_label = goalflight_journal.validate_controller_label(
            controller_label, field="controller_label"
        )
        controller_session_id = str(controller_session_id)
        owner_controller_label = str(controller_label) if controller_label else None
        controller_label = owner_controller_label[:64] if owner_controller_label else None
    claimant_pid = getattr(args, "claimant_pid", None)
    os_sandbox = None
    if getattr(args, "os_sandbox_json", None):
        try:
            os_sandbox = json.loads(args.os_sandbox_json)
        except json.JSONDecodeError:
            os_sandbox = {"raw": args.os_sandbox_json}
    engine = getattr(args, "engine", None) or infer_engine(args.agent)
    shape = getattr(args, "shape", None) or infer_shape(
        {"shape": getattr(args, "shape", None), "os_sandbox": os_sandbox, "transport": args.transport}
    )
    account = getattr(args, "account", None) or "default"
    record = {
        "schema": SCHEMA,
        "dispatch_id": dispatch_id,
        "prompt_id": args.prompt_id,
        "prompt_path": args.prompt_path,
        "prompt_sha256": sha256_file(args.prompt_path),
        "agent": args.agent,
        "engine": engine,
        "shape": shape,
        "account": account,
        "transport": args.transport,
        "project_root": args.project_root,
        "controller_pid": controller_pid,
        "controller_session_id": controller_session_id,
        "controller_label": controller_label,
        "controller_identity": process_identity(controller_pid),
        "claimant_pid": claimant_pid,
        "claimant_identity": process_identity(claimant_pid),
        "worker_pid": args.worker_pid,
        "worker_identity": worker_identity,
        "worker_pgid": worker_identity.get("pgid") if worker_identity else None,
        "acp_session_id": args.acp_session_id,
        "logical_session_id": args.logical_session_id,
        "lease_id": args.lease_id,
        "remote_lease_id": getattr(args, "remote_lease_id", None) or args.lease_id,
        "stdout_path": args.stdout_path,
        "stderr_path": args.stderr_path,
        "status_path": args.status_path,
        "os_sandbox": os_sandbox,
        "read_only": bool(getattr(args, "read_only", False)),
        "state": args.state,
        "terminal_state": terminal_state_for(args.state),
        "started_at": utc_now(),
        "hostname": socket.gethostname(),
    }
    for key in (
        "worker_pgid",
        "worker_group_leader_identity",
        "producer_descendants",
        "producer_group_contract",
        "producer_group_contract_enforced",
    ):
        value = getattr(args, key, None)
        if value is not None:
            record[key] = value
    preworker_discard_identity = getattr(args, "preworker_discard_identity", None)
    if args.state == "waiting_capacity" and isinstance(
        preworker_discard_identity, str
    ) and preworker_discard_identity:
        record["preworker_discard_identity"] = preworker_discard_identity
    model = getattr(args, "model", None)
    if isinstance(model, str) and model.strip():
        record["model"] = model.strip()
    effective_account = getattr(args, "effective_account", None)
    if effective_account:
        record["effective_account"] = effective_account
    for key in (
        "engine_session_id",
        "codex_session_id",
        "codex_home",
        "codex_home_owner_dispatch_id",
        "parent_dispatch_id",
        "resume_mode",
        "model",
        "reasoning_effort",
        "lock_holder",
    ):
        value = getattr(args, key, None)
        if value:
            record[key] = value
    # Launch paths pass this with the spawned pid. A later record cannot
    # invent it, and cmd_record never copies it from an older row.
    engine_pid = getattr(args, "engine_pid", None)
    if (
        isinstance(engine_pid, int)
        and not isinstance(engine_pid, bool)
        and engine_pid > 0
        and engine_pid == record.get("worker_pid")
    ):
        record["engine_pid"] = engine_pid
    if record.get("codex_session_id") and not record.get("engine_session_id"):
        record["engine_session_id"] = record["codex_session_id"]
    if request_envelope is not None:
        record["request_envelope"] = request_envelope
    worker_cwd = getattr(args, "worker_cwd", None)
    if worker_cwd:
        record["worker_cwd"] = str(worker_cwd)
    for key in (
        "worktree_id",
        "worktree_seat",
        "worktree_path",
        "worktree_base",
        "worktree_head",
        "worktree_branch",
        "worktree_keep_ref",
        "worktree_quarantine_ref",
        "worktree_reclaimed_dispatch_id",
        "worktree_ignored_archive",
    ):
        value = getattr(args, key, None)
        if value:
            record[key] = str(value)
    if record.get("worktree_id") and not record.get("worktree_seat"):
        record["worktree_seat"] = record["worktree_id"]
    dispatch_argv = getattr(args, "dispatch_argv", None)
    if isinstance(dispatch_argv, list) and dispatch_argv:
        record["dispatch_argv"] = [str(part) for part in dispatch_argv]
    if inherited_owner_malformed and not has_controller_identity:
        record.pop("dispatch_argv", None)
        envelope = record.get("request_envelope")
        if isinstance(envelope, dict):
            envelope = dict(envelope)
            envelope.pop("controller_label", None)
            envelope.pop("dispatch_argv", None)
            request = envelope.get("request")
            if isinstance(request, dict):
                request = dict(request)
                request.pop("controller_label", None)
                request.pop("dispatch_argv", None)
                envelope["request"] = request
            record["request_envelope"] = envelope
    goalflight_journal.validate_dispatch_owner_fields(record)
    task_ids = task_ids_from_args(args)
    if task_ids:
        record["task_ids"] = task_ids
    if getattr(args, "detached", False):
        record["detached"] = True
    if getattr(args, "queue_launch_token", None):
        record["queue_launch_token"] = args.queue_launch_token
    if args.state in {"waiting_capacity", "starting", "running"}:
        authority = goalflight_journal.open_or_create_journal(args.project_root)
        prepared = authority.prepare_attempt(
            dispatch_id,
            launch_token=getattr(args, "queue_launch_token", None),
            defer_start_deadline=args.state == "waiting_capacity",
            owner_controller_label=owner_controller_label,
            owner_session_nonce=(
                controller_session_id if owner_controller_label is not None else None
            ),
            effective_account=effective_account,
            engine=engine,
        )
        if not prepared.committed or prepared.value is None:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "dispatch_id": dispatch_id,
                        "disposition": prepared.disposition.value,
                        "error": prepared.reason,
                    },
                    sort_keys=True,
                )
            )
            return 3 if prepared.cas_lost else 2
        identity = prepared.value
        if args.state == "starting":
            started = authority.start_attempt(
                identity.attempt_id,
                identity.launch_token,
                expected_launch_epoch=identity.launch_epoch,
            )
            if not started.committed or started.value is None:
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "dispatch_id": dispatch_id,
                            "disposition": started.disposition.value,
                            "error": started.reason,
                        },
                        sort_keys=True,
                    )
                )
                return 3 if started.cas_lost else 2
            identity = started.value
        elif args.state == "running":
            if identity.lifecycle_state != goalflight_journal.ATTEMPT_RUNNING:
                # NOT a CAS loss. Nothing lost a compare-and-swap here: the
                # attempt simply has not reached RUNNING yet, because the worker
                # claims RUNNING asynchronously after it is spawned. This branch
                # previously reported the fabricated disposition "cas_lost",
                # which sent readers hunting for contention that never happened
                # and, worse, made a launch race indistinguishable from a real
                # concurrent-writer loss (:920 and :940, which are genuine).
                #
                # Callers must be able to tell "not yet" from "lost", because
                # the correct responses differ: "not yet" is retryable against
                # the worker's own startup, a genuine loss is not. Keep exit 3
                # for compatibility with existing callers, but say what happened.
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "dispatch_id": dispatch_id,
                            "disposition": "attempt_not_yet_running",
                            "retryable": True,
                            "error": (
                                f"attempt state is {identity.lifecycle_state}, worker has not "
                                "claimed RUNNING yet; this is a startup race, not a lost CAS, "
                                "and the worker may already be alive"
                            ),
                        },
                        sort_keys=True,
                    )
                )
                return 3
        record["attempt_id"] = identity.attempt_id
        record["launch_token"] = identity.launch_token
        record["launch_epoch"] = identity.launch_epoch
    # Resolving a linked checkout runs git. Do it before the global ledger
    # lock, which protects only the read/merge/atomic publication below.
    if record.get("project_root") not in (None, ""):
        record["project_root"] = canonicalize_project_root_on_store(record["project_root"])
    with StateLock():
        path = record_path(dispatch_id)
        existing = None
        if path.exists():
            try:
                existing = json.loads(path.read_text())
            except (OSError, json.JSONDecodeError):
                existing = {}
        if args.state == "running":
            reason = _running_registration_refusal(
                dispatch_id,
                existing if isinstance(existing, dict) else None,
                authority,
            )
            if reason:
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "dispatch_id": dispatch_id,
                            "disposition": RECORD_DISPOSITION_RUNNING_REGISTRATION_REFUSED,
                            "retryable": False,
                            "error": reason,
                        },
                        sort_keys=True,
                    )
                )
                return 3
        if isinstance(existing, dict):
            if existing.get("started_at"):
                record["started_at"] = existing["started_at"]
            if (
                "request_envelope" not in record
                and isinstance(existing.get("request_envelope"), dict)
            ):
                record["request_envelope"] = existing["request_envelope"]
            if "worker_cwd" not in record and existing.get("worker_cwd"):
                record["worker_cwd"] = existing["worker_cwd"]
            if "dispatch_argv" not in record and isinstance(
                existing.get("dispatch_argv"), list
            ):
                record["dispatch_argv"] = existing["dispatch_argv"]
            for key in (
                "worktree_id",
                "worktree_seat",
                "worktree_path",
                "worktree_base",
                "worktree_head",
                "worktree_branch",
                "worktree_keep_ref",
                "worktree_quarantine_ref",
                "worktree_reclaimed_dispatch_id",
                "worktree_ignored_archive",
            ):
                if key not in record and existing.get(key):
                    record[key] = existing[key]
            existing_controller_session_id = existing.get("controller_session_id")
            existing_controller_pid = existing.get("controller_pid")
            if (
                record.get("controller_session_id") is None
                and existing_controller_session_id
                and existing_controller_pid is not None
            ):
                record["controller_session_id"] = existing_controller_session_id
                record["controller_pid"] = existing_controller_pid
                record["controller_identity"] = existing.get("controller_identity")
            if existing.get("controller_label") and not inherited_owner_malformed:
                record["controller_label"] = existing["controller_label"]
            elif (
                record.get("controller_label") is None
                and inherited_controller_label
                and not inherited_owner_malformed
            ):
                record["controller_label"] = inherited_controller_label[:64]
            if record.get("claimant_pid") is None and existing.get("claimant_pid"):
                record["claimant_pid"] = existing["claimant_pid"]
                record["claimant_identity"] = existing.get("claimant_identity")
            for key in (
                "engine_session_id",
                "codex_session_id",
                "codex_home",
                "codex_home_owner_dispatch_id",
                "parent_dispatch_id",
                "model",
                "reasoning_effort",
                "superseded_by",
                "superseded_at",
                "supersession_actor",
                "supersession_reason",
                "wip_ref",
            ):
                if key not in record and existing.get(key):
                    record[key] = existing[key]
            if record.get("codex_session_id") and not record.get("engine_session_id"):
                record["engine_session_id"] = record["codex_session_id"]
            prior_worker = existing.get("worker_pid")
            if prior_worker not in (None, "") and existing.get("engine_pid") != record.get(
                "worker_pid"
            ):
                record.pop("engine_pid", None)
        path = _write_canonical_record(record)
    _sync_attempt_resume_metadata(record)
    try:
        # Prompt mirrors are immutable and write-once. This derived projection
        # must never make a dispatch fail; the hourly producer catch-up repairs
        # a missed write.
        goalflight_fleet_console_history.project_prompt(record)
    except Exception:
        pass
    payload = {"ok": True, "dispatch_id": dispatch_id, "path": str(path), "state": record["state"]}
    print(json.dumps(payload, indent=None if args.json else 2, sort_keys=True))
    return 0


_RETRY_DISPATCH_ID_RE = re.compile(r"^(?P<base>.+)-retry-[0-9a-f]{8}$")


def retry_base_dispatch_id(dispatch_id: str) -> str | None:
    match = _RETRY_DISPATCH_ID_RE.fullmatch(str(dispatch_id or ""))
    return match.group("base") if match else None


def lookup_requeue_base(dispatch_id: str) -> dict[str, str | None]:
    """Name the base ledger row a retry id belongs to, when that can be proven.

    Intent match on a readable parent is a determination. The `-retry-<hex>`
    parse is a hint from the id shape, not proof the base row exists. An
    unlistable or unreadable ledger is UNKNOWN and is reported as such.
    """
    parsed = retry_base_dispatch_id(dispatch_id)
    found_id: str | None = None
    listing = "ok"
    try:
        records = read_records()
    except OSError:
        listing = "unknown"
        records = []
    for record in records:
        if not isinstance(record, dict):
            continue
        if record_is_unreadable(record):
            listing = "unknown"
            continue
        intent = record.get("requeue")
        if isinstance(intent, dict) and intent.get("child_id") == dispatch_id:
            parent = str(record.get("dispatch_id") or "")
            if parent:
                found_id = parent
                break
    if found_id:
        source = "ledger_intent"
        base_id = found_id
    elif parsed:
        source = "id_pattern"
        base_id = parsed
    else:
        source = None
        base_id = None
    return {
        "base_dispatch_id": base_id,
        "base_source": source,
        "listing": listing,
    }


def _missing_dispatch_payload(dispatch_id: str) -> dict[str, object]:
    payload: dict[str, object] = {
        "ok": False,
        "error": "missing_dispatch",
        "dispatch_id": dispatch_id,
    }
    lookup = lookup_requeue_base(dispatch_id)
    if lookup.get("base_dispatch_id"):
        payload["base_dispatch_id"] = lookup["base_dispatch_id"]
        payload["base_source"] = lookup["base_source"]
        payload["hint"] = (
            "retry ids have no ledger row; act on the base dispatch_id"
        )
    if lookup.get("listing") == "unknown":
        payload["ledger_listing"] = "unknown"
    return payload


def _unreadable_dispatch_payload(dispatch_id: str) -> dict[str, object]:
    """Retryable finish verdict for a row whose presence cannot be determined."""
    return {
        "ok": False,
        "error": "ledger_record_unreadable",
        "dispatch_id": dispatch_id,
        "ledger_presence": "unknown",
        "retryable": True,
    }


def cmd_finish(args: argparse.Namespace) -> int:
    # Keep archival from moving the canonical path between presence and read.
    try:
        with StateLock():
            record = read_record(args.dispatch_id)
    except OSError:
        print(json.dumps(_unreadable_dispatch_payload(args.dispatch_id), sort_keys=True))
        return 2
    if record is None:
        print(json.dumps(_missing_dispatch_payload(args.dispatch_id), sort_keys=True))
        return 1
    if record_is_unreadable(record):
        print(json.dumps(_unreadable_dispatch_payload(args.dispatch_id), sort_keys=True))
        return 2
    if getattr(args, "unharvested_work", False) is True:
        record["unharvested_work"] = True
    requested_terminal = getattr(args, "terminal_state", None)
    committed = commit_terminal_authority(
        record,
        state=args.state,
        reason=args.reason,
        terminal_state=requested_terminal,
        worker_still_alive=getattr(args, "worker_still_alive", None),
        headline=getattr(args, "headline", None),
        prelaunch_failure=getattr(args, "prelaunch_failure", None),
    )
    if not committed.committed or committed.value is None:
        print(json.dumps({
            "ok": False,
            "dispatch_id": args.dispatch_id,
            "disposition": committed.disposition.value,
            "error": committed.reason,
        }, sort_keys=True))
        return 3 if committed.cas_lost else 2
    winner = committed.value
    if (
        winner.idempotent
        and requested_terminal
        and requested_terminal != winner.terminal_state
    ):
        # Journal already has a terminal winner. Applying a *different*
        # explicit --terminal-state would be a silent no-op: ok:true with
        # the original state. Same-state retries stay quiet so crash-retry
        # callers keep working. Refuse, do not ACT — journal first-writer
        # wins, and the requeue intent (not finish) is the lever for quota
        # retry hygiene.
        print(json.dumps({
            "ok": False,
            "error": "already_terminal",
            "dispatch_id": args.dispatch_id,
            "current_state": record.get("state"),
            "current_terminal_state": winner.terminal_state,
            "requested_terminal_state": requested_terminal,
        }, sort_keys=True))
        return 2
    with StateLock():
        # Archival may have moved the row while terminal authority committed.
        # Re-read the winning body through cold storage and publish canonically.
        record = read_record(args.dispatch_id)
        if record is None or record_is_unreadable(record):
            print(json.dumps(_unreadable_dispatch_payload(args.dispatch_id), sort_keys=True))
            return 2
        if (
            getattr(args, "unharvested_work", False) is True
            or winner.observation.get("unharvested_work") is True
        ):
            record["unharvested_work"] = True
        terminal_state = winner.terminal_state
        existing_terminal = _terminal_key(record)
        winner_state = str(winner.observation.get("state") or terminal_state)
        effective_state = (
            record.get("state")
            if winner.idempotent and existing_terminal == terminal_state
            else winner_state
        )
        record["state"] = effective_state
        ended_at = preserve_first_terminal_time(record, winner.terminal_at)
        record["terminal_state"] = terminal_state
        record["liveness_state"] = goalflight_terminal.terminal_liveness_state(effective_state)
        elapsed_s = getattr(args, "elapsed_s", None)
        if elapsed_s is None:
            elapsed_s = elapsed_seconds(record, ended_at)
        if elapsed_s is not None:
            record["elapsed_s"] = round(float(elapsed_s), 3)
        if hasattr(args, "worker_still_alive"):
            record["worker_still_alive"] = args.worker_still_alive
        winner_outcome = winner.observation.get("outcome")
        envelope = dict(winner_outcome) if isinstance(winner_outcome, dict) else None
        record["outcome"] = {"terminal_state": terminal_state}
        if envelope:
            record.update(envelope)
            record["outcome"].update(envelope)
        if "prelaunch_failure" in winner.observation:
            record["prelaunch_failure"] = bool(winner.observation["prelaunch_failure"])
            record["outcome"]["prelaunch_failure"] = record["prelaunch_failure"]
            if record["prelaunch_failure"] and not any(
                record.get(key) not in (None, "", {}, [])
                for key in (
                    "worker_pid",
                    "worker_identity",
                    "worker_pgid",
                    "worker_instance",
                    "worker_process_identity",
                )
            ):
                for key in (
                    "worker_cwd",
                    "engine_session_id",
                    "codex_session_id",
                    "acp_session_id",
                    "session_handle",
                ):
                    record.pop(key, None)
        headline = winner.observation.get("headline")
        if isinstance(headline, str) and headline.strip():
            record["headline"] = headline.strip()
        winner_reason = None
        if isinstance(envelope, dict):
            winner_reason = envelope.get("error") or envelope.get("reason")
        if isinstance(winner_reason, dict) and winner_reason.get("limit_kind"):
            for key in (
                "limit_kind",
                "limit_signature",
                "reset_at",
                "retry_after",
            ):
                value = winner_reason.get(key)
                record[key] = value
                record["outcome"][key] = value
        record["attempt_id"] = winner.attempt_id
        record["transition_id"] = winner.transition_id
        record["terminal_event_uuid"] = winner.event_uuid
        write_record(record)
        # status.json is a watcher heartbeat copy, not a second lifecycle
        # home. Readers derive running/terminal from this ledger/journal
        # write. Updating the sidecar here would mint a third writer of
        # the same fact.
    # The journal hook runs before this ledger projection and can therefore
    # miss a reserved lease whose no-spawn proof is written here. Retry the
    # idempotent cleanup after publishing the terminal ledger row; attached
    # leases remain protected by worker identity.
    try:
        import goalflight_capacity

        goalflight_capacity.release_terminal_dispatch(
            str(args.dispatch_id), terminal_state,
        )
    except Exception as exc:
        print(
            "goalflight_ledger: terminal capacity cleanup deferred: "
            f"{type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
    try:
        import goalflight_messages

        authority = goalflight_journal.open_or_create_journal(
            record.get("project_root") or Path.cwd()
        )
        authority.project_terminal_outbox(messages_dir=goalflight_messages.default_messages_dir())
    except Exception:
        # Projection is derived and retried by reconciliation. The committed
        # journal state/outbox pair remains the terminal authority.
        pass
    try:
        goalflight_fleet_console_history.project_terminal(record)
    except (KeyboardInterrupt, SystemExit):
        # The terminal commit and wake projection above are already durable;
        # say so before honoring the interrupt, so the abort cannot be read
        # as a lost terminal.
        print(
            "history projection interrupted; terminal and wake are already durable",
            file=sys.stderr,
        )
        raise
    except BaseException:
        # Like the terminal outbox projection, history is derived and repaired
        # by the producer's slow catch-up sweep.
        pass
    try:
        import goalflight_trace_archive

        goalflight_trace_archive.archive_finished_dispatch(record, apply=True)
    except Exception:
        # Archive is best-effort. A full disk must not fail a terminal commit.
        pass
    print(json.dumps({
        "ok": True,
        "dispatch_id": args.dispatch_id,
        "state": args.state,
        "attempt_id": winner.attempt_id,
        "transition_id": winner.transition_id,
        "event_uuid": winner.event_uuid,
        "idempotent": winner.idempotent,
    }, sort_keys=True))
    return 0


def _unlink_queue_entry(dispatch_id: str) -> None:
    path = goalflight_dispatch_paths.queue_entry_path(dispatch_id)
    with contextlib.suppress(OSError):
        path.unlink()


def cmd_cancel_requeue(args: argparse.Namespace) -> int:
    """Mark a persisted requeue intent abandoned so it cannot regenerate.

    A ``-retry-<hex>`` id is a hint, not proof. Unlistable ledgers and
    retry ids that are not the intent's ``child_id`` refuse rather than
    abandoning a different live retry.
    """
    requested_id = str(args.dispatch_id or "")
    path = record_path(requested_id, create=False)
    acted_id = requested_id
    via_retry_id = False
    if not path.exists():
        lookup = lookup_requeue_base(requested_id)
        base_id = lookup.get("base_dispatch_id")
        if not base_id:
            print(json.dumps(_missing_dispatch_payload(requested_id), sort_keys=True))
            return 1
        if lookup.get("base_source") == "id_pattern" and lookup.get("listing") != "ok":
            print(json.dumps({
                "ok": False,
                "error": "requeue_base_unproven",
                "dispatch_id": requested_id,
                "base_dispatch_id": base_id,
                "base_source": lookup.get("base_source"),
                "ledger_listing": lookup.get("listing"),
            }, sort_keys=True))
            return 1
        path = record_path(base_id, create=False)
        if not path.exists():
            payload = _missing_dispatch_payload(requested_id)
            payload["error"] = "missing_base_dispatch"
            print(json.dumps(payload, sort_keys=True))
            return 1
        acted_id = base_id
        via_retry_id = True
    with StateLock():
        record = json.loads(path.read_text(encoding="utf-8"))
        intent = record.get("requeue")
        if not isinstance(intent, dict):
            print(json.dumps({
                "ok": False,
                "error": "no_requeue_intent",
                "dispatch_id": acted_id,
            }, sort_keys=True))
            return 1
        if via_retry_id and intent.get("child_id") != requested_id:
            print(json.dumps({
                "ok": False,
                "error": "requeue_child_mismatch",
                "dispatch_id": acted_id,
                "requested_dispatch_id": requested_id,
                "child_id": intent.get("child_id"),
            }, sort_keys=True))
            return 1
        existing = intent.get("disposition")
        if existing in {"satisfied", "abandoned", "expired"}:
            payload = {
                "ok": True,
                "dispatch_id": acted_id,
                "disposition": existing,
                "idempotent": True,
            }
            if via_retry_id:
                payload["requested_dispatch_id"] = requested_id
            print(json.dumps(payload, sort_keys=True))
            return 0
        now = utc_now()
        updated = dict(intent)
        updated["disposition"] = "abandoned"
        updated["disposition_at"] = now
        updated["disposition_reason"] = "operator_cancel"
        record["requeue"] = updated
        write_record(record)
    child_id = updated.get("child_id")
    if isinstance(child_id, str) and child_id:
        _unlink_queue_entry(child_id)
    payload = {
        "ok": True,
        "dispatch_id": acted_id,
        "disposition": "abandoned",
        "idempotent": False,
        "child_id": child_id,
    }
    if via_retry_id:
        payload["requested_dispatch_id"] = requested_id
    print(json.dumps(payload, sort_keys=True))
    return 0


def _record_sidecar_overrule(
    authority: goalflight_journal.Journal,
    record: dict,
    *,
    state: str,
    reason: object,
    terminal_state: str,
    liveness: str,
    liveness_reason: str,
    observed_at: str,
) -> dict[str, object]:
    """Surface a held sidecar verdict as a durable journal attention item.

    The sidecar said terminal and the recorded worker identity disagreed (or
    could not be read). The reconciler holds journal/ledger non-terminal; this
    is the visible half of that decision, so a sidecar verdict is never
    silently dropped. One OPEN item per (dispatch, sidecar state, liveness)
    via the deterministic item id; repeat reconciles do not pile up rows.
    """
    dispatch_id = str(record.get("dispatch_id") or "")
    payload = goalflight_output_redact.redact_data(
        {
            "dispatch_id": dispatch_id,
            "sidecar_state": state,
            "terminal_state": terminal_state,
            "sidecar_reason": reason,
            "liveness": liveness,
            "liveness_reason": liveness_reason,
            "worker_pid": record.get("worker_pid"),
            "observed_at": observed_at,
            "text": (
                f"sidecar verdict '{terminal_state}' for {dispatch_id} not "
                f"promoted: worker identity is {liveness} ({liveness_reason}); "
                "journal and ledger left non-terminal"
                + (
                    ". Held until a later reconcile can determine identity "
                    "(the record gains a pid, a RUNNING journal instance is "
                    "copied onto it, or the process table becomes readable) "
                    "or a human/higher-authority pass acts; not resolved by age"
                    if liveness == "unknown"
                    else ""
                )
            ),
        }
    )
    write = authority.record_system_attention(
        item_type="sidecar_terminal_overruled",
        reason=f"worker_identity_{liveness}",
        dedupe_namespace="sidecar-terminal-overruled",
        dedupe_key=f"{dispatch_id}:{state}:{liveness}",
        payload=payload,
    )
    return {
        "dispatch_id": dispatch_id,
        "sidecar_state": state,
        "terminal_state": terminal_state,
        "liveness": liveness,
        "liveness_reason": liveness_reason,
        "worker_pid": record.get("worker_pid"),
        "attention_item_id": (
            str(write.value["item_id"]) if write.committed and write.value else None
        ),
    }


def terminal_record_projection(
    record: dict, terminal: goalflight_journal.TerminalCommit, reason: object,
) -> dict:
    """Build the ledger mirror of committed authority; callers lock before writing."""
    current = dict(record)
    current.pop("sidecar_hold", None)
    current.pop("sidecar_hold_reason", None)
    terminal_state = terminal.terminal_state
    state = str(terminal.observation.get("state") or terminal_state)
    if terminal_state == "abandoned":
        current["journal_terminal_state"] = terminal_state
        state = terminal_state = "withdrawn"
    current.update(
        state=state,
        terminal_state=terminal_state,
        worker_still_alive=False,
        liveness_state=goalflight_terminal.terminal_liveness_state(terminal_state),
        attempt_id=terminal.attempt_id,
        transition_id=terminal.transition_id,
        terminal_event_uuid=terminal.event_uuid,
        reason=reason,
    )
    preserve_first_terminal_time(current, terminal.terminal_at)
    for key in ("withdrawn_by", "superseded_by"):
        if key in terminal.observation:
            current[key] = terminal.observation[key]
    return current


def _project_committed_terminal(
    record: dict,
    terminal: goalflight_journal.TerminalCommit,
    reason: object,
    *,
    archived_only: bool,
    locked_row: dict | None = None,
) -> dict:
    """History row for one committed terminal. Archived rows are not written.

    ``locked_row`` was loaded under StateLock. Otherwise the read and write
    take that lock themselves.
    """
    if archived_only:
        archived = dict(record)
        archived.pop("_archived_record", None)
        return archived
    if locked_row is None:
        with StateLock():
            current_path = record_path(str(record["dispatch_id"]))
            current = (
                json.loads(current_path.read_text())
                if current_path.exists()
                else dict(record)
            )
            projected = terminal_record_projection(current, terminal, reason)
            write_record(projected)
            return projected
    projected = terminal_record_projection(locked_row, terminal, reason)
    write_record(projected)
    return projected


# Running rows wait out this quiet window before an inferred death. A
# watcher_stopped row has already lost its watcher, so it does not wait.
# Callers cannot shrink the window.
PROVEN_EXITED_STALE_S = 300.0
_PROVEN_EXITED_RUNNING_STATES = frozenset({"running", "running_quiet"})


def _start_token(payload: dict) -> str | None:
    identity = payload.get("worker_identity")
    if not isinstance(identity, dict):
        identity = payload.get("expected_worker_identity")
    if not isinstance(identity, dict):
        return None
    token = identity.get("start_token")
    if isinstance(token, str) and token:
        return token
    return None


def _same_worker_instance(left: dict, right: dict) -> bool:
    return (
        left.get("worker_pid") == right.get("worker_pid")
        and _start_token(left) == _start_token(right)
    )


def _recorded_worker_pgid(record: dict) -> int | None:
    """Return the launch-time pgid, never the group of a reused pid.

    ``cmd_record`` stores ps ``pgid=`` on ``worker_pgid`` while the recorded
    pid is alive. Spawn's ``start_new_session`` makes that the worker session
    for an exec'd engine, moonshot's shell (it execs), the codex wrapper
    (a forked engine stays in the group), and the sandbox-exec child. The
    redact filter is a separate session. A missing pgid is unknown.
    """
    candidates = [record.get("worker_pgid")]
    identity = record.get("worker_identity")
    if isinstance(identity, dict):
        candidates.append(identity.get("pgid"))
    for raw in candidates:
        if isinstance(raw, bool) or raw in (None, ""):
            continue
        try:
            pgid = int(raw)
        except (TypeError, ValueError):
            continue
        if pgid > 1:
            return pgid
    return None


def _worker_process_group_empty(pgid: int) -> bool:
    """True only when ``killpg(pgid, 0)`` reports no members.

    Signal 0 does not kill. Permission errors and other failures are unknown,
    and unknown stays open.
    """
    if pgid <= 1 or not hasattr(os, "killpg"):
        return False
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


def proven_worker_exited(record: dict) -> bool:
    """True when the recorded worker and its process group are both gone.

    The pid probe is proven-exited only when ``process_identity_matches`` is
    ``False`` (the pid is absent or its start token differs). The recorded
    pgid must then have no live member. A missing pid, a missing start token,
    an unreadable process table, or any group probe other than ESRCH stays
    unproven. This never signals a process.
    """
    pid = record.get("worker_pid")
    identity = record.get("worker_identity")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if not isinstance(identity, dict):
        return False
    token = identity.get("start_token")
    if not isinstance(token, str) or not token:
        return False
    if identity.get("pid", pid) != pid:
        return False
    try:
        pid_gone = goalflight_compat.process_identity_matches(pid, token) is False
    except Exception:
        return False
    if not pid_gone:
        return False
    pgid = _recorded_worker_pgid(record)
    if pgid is None:
        return False
    return _worker_process_group_empty(pgid)


def _record_hostname_is_local(
    record: dict,
    hostname_aliases: tuple[str, ...] | list[str] | None = None,
) -> bool:
    host = record.get("hostname")
    if not isinstance(host, str) or not host:
        return False
    try:
        local = socket.gethostname()
    except OSError:
        local = None
    if local is not None and host == local:
        return True
    for alias in hostname_aliases or ():
        if isinstance(alias, str) and alias and host == alias:
            return True
    return False


def _record_transport_is_local_dispatch(record: dict) -> bool:
    # A missing transport is a local ledger row. Local ACP and ACP-resume
    # rows record "acp". fleet-ssh stays excluded.
    return record.get("transport") in (None, "", "dispatch", "acp")


def _recorded_pid_is_engine(record: dict) -> bool:
    """True when this launch stored ``engine_pid`` equal to ``worker_pid``."""
    engine_pid = record.get("engine_pid")
    if isinstance(engine_pid, bool) or not isinstance(engine_pid, int) or engine_pid <= 0:
        return False
    return engine_pid == record.get("worker_pid")


def _progress_stamp(stamps: list[float], raw: object) -> None:
    parsed = parse_utc(raw)
    if parsed is not None:
        stamps.append(parsed.timestamp())
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        stamps.append(float(raw))


def _nonterminal_progress_age_s(
    record: dict, now_s: float | None = None
) -> float | None:
    """Age of the newest ledger or sidecar ``updated_at``, or None."""
    now = time.time() if now_s is None else now_s
    stamps: list[float] = []
    _progress_stamp(stamps, record.get("updated_at"))
    status_path = record.get("status_path")
    if isinstance(status_path, str) and status_path:
        try:
            payload = json.loads(Path(status_path).expanduser().read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeError):
            payload = None
        if isinstance(payload, dict):
            _progress_stamp(stamps, payload.get("updated_at"))
    if not stamps:
        return None
    return now - max(stamps)


def eligible_proven_exited_record(
    record: dict,
    *,
    stale_s: float = PROVEN_EXITED_STALE_S,
    now_s: float | None = None,
    hostname_aliases: tuple[str, ...] | list[str] | None = None,
) -> bool:
    """Rows reconcile may close as worker_dead without killing anything.

    ``watcher_stopped`` needs proven-exited identity only. ``running`` and
    ``running_quiet`` also need a quiet progress window so a watcher can
    still publish a real terminal marker. The window is at least 300s.
    An empty process group counts only when the recorded pid is the engine.
    Unknown liveness stays open. ``hostname_aliases`` match for this call
    only and do not relax any other proof.
    """
    if not isinstance(record, dict):
        return False
    if not record.get("dispatch_id") or not record.get("project_root"):
        return False
    if record_is_unreadable(record):
        return False
    state = str(record.get("state") or "")
    if state != "watcher_stopped" and state not in _PROVEN_EXITED_RUNNING_STATES:
        return False
    if not _record_hostname_is_local(record, hostname_aliases):
        return False
    if not _record_transport_is_local_dispatch(record):
        return False
    if _terminal_sidecar_observation(record) is not None:
        return False
    if state in _PROVEN_EXITED_RUNNING_STATES:
        quiet_s = max(float(stale_s), PROVEN_EXITED_STALE_S)
        age = _nonterminal_progress_age_s(record, now_s)
        if age is None or age < quiet_s:
            return False
    if not proven_worker_exited(record):
        return False
    return _recorded_pid_is_engine(record)


def _reread_same_worker_instance(record: dict) -> dict | None:
    """Re-read the ledger row when it still names the probed worker."""
    if record.get("_archived_record"):
        return record
    dispatch_id = record.get("dispatch_id")
    if not isinstance(dispatch_id, str) or not dispatch_id:
        return None
    path = record_path(dispatch_id, create=False)
    try:
        fresh = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return None
    if not isinstance(fresh, dict) or not _same_worker_instance(fresh, record):
        return None
    return fresh


def reconcile_terminal_outbox(
    project_root: Path | str,
    *,
    messages_dir: Path | None = None,
    stale_s: float = PROVEN_EXITED_STALE_S,
    hostname_aliases: tuple[str, ...] | list[str] | None = None,
) -> dict[str, object]:
    """Repair terminal authority and classify provably dead workers once."""
    canonical_root = goalflight_task.resolve_project_root(str(project_root))
    authority = goalflight_journal.open_or_create_journal(canonical_root)
    reconcile_at = utc_now()
    expired_launches = {
        str(row["dispatch_id"]): row
        for row in authority.read_all(
            """SELECT attempt_id, dispatch_id, launch_token, launch_epoch,
                      lifecycle_state, start_deadline_at
               FROM dispatch_attempts
               WHERE lifecycle_state IN ('PREPARED', 'STARTING')
                 AND start_deadline_at IS NOT NULL
                 AND start_deadline_at <= ?""",
            (reconcile_at,),
        )
    }
    running_attempts = {
        str(row["dispatch_id"]): row
        for row in authority.read_all(
            """SELECT attempt_id, dispatch_id, launch_token, launch_epoch,
                      lifecycle_state, worker_instance_json
               FROM dispatch_attempts
               WHERE lifecycle_state = 'RUNNING'
                 AND worker_instance_json IS NOT NULL"""
        )
    }
    committed = 0
    already_terminal = 0
    retryable = 0
    cas_lost = 0
    overruled: list[dict[str, object]] = []
    history_records: list[dict] = []
    records = read_records()
    records.extend(_read_archived_records())
    known_dispatch_ids = {
        str(record.get("dispatch_id"))
        for record in records
        if isinstance(record, dict) and record.get("dispatch_id")
    }
    for dispatch_id, row in expired_launches.items():
        if dispatch_id not in known_dispatch_ids:
            records.append(
                {
                    "dispatch_id": dispatch_id,
                    "project_root": str(canonical_root),
                    "state": str(row["lifecycle_state"]).lower(),
                    "attempt_id": str(row["attempt_id"]),
                    "launch_token": str(row["launch_token"]),
                    "launch_epoch": int(row["launch_epoch"]),
                }
            )
    for dispatch_id, row in running_attempts.items():
        try:
            worker_instance = json.loads(str(row["worker_instance_json"]))
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
        if not isinstance(worker_instance, dict) or not worker_instance.get("pid"):
            continue
        record = None
        for candidate in records:
            if (
                not isinstance(candidate, dict)
                or str(candidate.get("dispatch_id") or "") != dispatch_id
                or not candidate.get("project_root")
            ):
                continue
            candidate_root = goalflight_task.resolve_project_root_for_read(
                str(candidate["project_root"])
            )
            if candidate_root is None:
                continue
            if candidate_root == canonical_root:
                record = candidate
                break
        if record is None:
            record = {
                "dispatch_id": dispatch_id,
                "project_root": str(canonical_root),
                "state": "running",
            }
            records.append(record)
        if not record.get("worker_pid"):
            # Re-probe path for an unknown hold: a RUNNING journal instance
            # is trusted identity (the worker claimed itself). Copy it onto
            # the in-memory record AND the durable ledger row so the record
            # actually gains a pid. The next identity check in this pass
            # (and later reconciles / operator surfaces) can then resolve
            # live vs dead. Age is not consulted.
            hydrated = {
                "worker_pid": worker_instance["pid"],
                "worker_identity": worker_instance,
                "worker_pgid": worker_instance.get("pgid"),
                "attempt_id": str(row["attempt_id"]),
                "launch_token": str(row["launch_token"]),
                "launch_epoch": int(row["launch_epoch"]),
            }
            if _terminal_key(record) in {"", "unknown", "watcher_stopped"}:
                hydrated["state"] = "running"
            record.update(hydrated)
            _stamp_nonterminal_fields(record, hydrated)
    for record in records:
        identity_locked_commit = False
        if not isinstance(record, dict) or not record.get("dispatch_id"):
            continue
        if not record.get("project_root"):
            continue
        record_root = goalflight_task.resolve_project_root_for_read(
            str(record["project_root"])
        )
        if record_root is None:
            continue
        if record_root != canonical_root:
            continue
        terminal_state = _terminal_key(record)
        state = str(record.get("state") or "")
        reason: object = record.get("reason") or record.get("error")
        headline = None
        status_observation = _terminal_sidecar_observation(record)
        expired_launch = str(record["dispatch_id"]) in expired_launches
        needs_ledger_projection = status_observation is not None or expired_launch or terminal_state in {
            "",
            "unknown",
            "watcher_stopped",
        }
        if status_observation is not None:
            record_terminal_key = terminal_state
            marker = status_observation.get("terminal_marker") or status_observation.get(
                "attention_marker"
            )
            tail_marker_selected = False
            attention_marker = status_observation.get("attention_marker")
            if isinstance(attention_marker, dict) and attention_marker.get("kind") == "BLOCKED":
                tail_value = status_observation.get("tail_path") or record.get("stdout_path")
                if tail_value:
                    import goalflight_status

                    ignored_prompt_lines = goalflight_status._ignore_prefix_lines(
                        record.get("prompt_path") or status_observation.get("prompt_path")
                    )
                    if ignored_prompt_lines is not None:
                        tail_marker = goalflight_status._final_terminal_marker(
                            Path(str(tail_value)).expanduser(),
                            ignore_prefix_lines=ignored_prompt_lines,
                            kimi_output=goalflight_status.moonshot_family(
                                record.get("agent")
                            ),
                            expected_dispatch_id=str(record["dispatch_id"]),
                        )
                        if isinstance(tail_marker, dict):
                            marker = tail_marker
                            tail_marker_selected = True
            sidecar_state = str(status_observation.get("state") or "")
            if goalflight_dispatch_states.is_terminal_state(record_terminal_key):
                state = str(record.get("state") or record_terminal_key)
            elif (
                isinstance(marker, dict)
                and marker.get("kind") in goalflight_terminal.SUCCESS_TERMINAL_MARKERS
            ):
                state = "complete"
            elif goalflight_dispatch_states.is_terminal_state(sidecar_state):
                state = sidecar_state
            else:
                state = str(
                    status_observation.get("terminal_pending_state") or sidecar_state
                )
            reason = (
                f"marker:{marker.get('kind')}:post_watcher_reconciliation"
                if tail_marker_selected and isinstance(marker, dict)
                else status_observation.get("reason") or status_observation.get("error")
            )
            if isinstance(marker, dict):
                headline = str(marker.get("text") or "").strip() or None
                if marker.get("kind") in {"USER-NEED", "USER-CONFIRM", "BLOCKED"}:
                    reason = {
                        "reason": reason,
                        "marker_kind": marker["kind"],
                        "text": headline or "",
                    }
            terminal_state = terminal_state_for(state, reason)
            # Process identity outranks a sidecar verdict. A terminal sidecar
            # (failed / idle_timeout / complete) is a statement about the
            # dispatch channel, not about the worker: watchers write
            # idle_timeout after the worker already did its work, and a
            # status-write-error mirror says failed while the worker runs on.
            # While the recorded identity (pid AND start token, never pid
            # alone) still matches a live process, promoting the sidecar would
            # terminalize a running worker -- first-terminal-wins poisons the
            # journal, frees the capacity lease, and the worktree-GC ownership
            # predicate (keyed on non-terminal ledger state) would read the
            # tree as unowned. Hold instead, and surface the disagreement as
            # an attention item: a silently ignored sidecar is its own defect.
            #
            # Three-state: when liveness cannot be determined (no recorded
            # identity fields, unreadable process table) the verdict is
            # UNKNOWN and UNKNOWN holds. Terminalizing is the destructive
            # direction, so doubt resolves against the write. This is
            # deliberately the opposite default from admission control, which
            # treats an unproven worker as not reusable: there the cheap error
            # is a blocked reuse, here the expensive error is a terminal write
            # over live work. A genuinely dead worker -- identity gone, or the
            # pid now belongs to a different process -- still terminalizes
            # below, exactly as before.
            #
            # Unknown is a hold, not a swallow, and it is not age-based. Each
            # reconcile re-probes identity. The resolution path is: a RUNNING
            # journal instance copied onto the record (the record gains a
            # pid), or the process table becoming readable again. Either makes
            # liveness determinable -- live keeps holding, dead terminalizes.
            # A timer that terminalizes an indeterminate record would
            # terminalize live workers whose identity was merely unreadable
            # at one moment. Still-unknown stays held until that re-probe
            # succeeds or a human / higher-authority pass acts, and the hold
            # is stamped on the ledger so operator surfaces can name it.
            #
            # The gate applies only to the FIRST terminal write. When the
            # record or the journal attempt is already terminal, the terminal
            # authority has already fired: the re-commit below is idempotent
            # and first-terminal-wins keeps the original verdict, so a
            # disagreeing sidecar cannot overwrite it. Gating that path would
            # strand the ledger/journal repair this reconciler exists to do.
            if not goalflight_dispatch_states.is_terminal_state(record_terminal_key):
                attempt = authority.attempt_for_dispatch(str(record["dispatch_id"]))
                attempt_final = (
                    attempt is not None
                    and attempt.lifecycle_state
                    in goalflight_journal.ATTEMPT_FINAL_STATES
                )
                if not attempt_final:
                    liveness, liveness_reason = worker_identity_liveness(record)
                    guard_observation = {
                        **status_observation,
                        "state": state,
                        "reason": reason,
                    }
                    if isinstance(marker, dict):
                        guard_observation["terminal_marker"] = marker
                    if (
                        isinstance(marker, dict)
                        and marker.get("kind") == "BLOCKED"
                        and not isinstance(guard_observation.get("attention_marker"), dict)
                    ):
                        guard_observation["attention_marker"] = marker
                    provisional_blocked = goalflight_terminal.blocked_outcome_is_provisional(
                        guard_observation, liveness
                    )
                    if provisional_blocked or liveness != "dead":
                        authority.resolve_system_attention(
                            item_type="sidecar_terminal_overruled",
                            dispatch_id=str(record["dispatch_id"]),
                            keep_reason=f"worker_identity_{liveness}",
                        )
                        overruled.append(
                            _record_sidecar_overrule(
                                authority,
                                record,
                                state=state,
                                reason=reason,
                                terminal_state=terminal_state,
                                liveness=liveness,
                                liveness_reason=liveness_reason,
                                observed_at=reconcile_at,
                            )
                        )
                        _stamp_nonterminal_fields(
                            record,
                            {
                                "sidecar_hold": liveness,
                                "sidecar_hold_reason": liveness_reason,
                            },
                        )
                        continue
                    if isinstance(marker, dict) and marker.get("kind") == "BLOCKED":
                        state = "blocked"
                        terminal_state = "blocked"
                        reason = {
                            "reason": reason,
                            "marker_kind": "BLOCKED",
                            "text": str(marker.get("text") or ""),
                        }
                authority.resolve_system_attention(
                    item_type="sidecar_terminal_overruled",
                    dispatch_id=str(record["dispatch_id"]),
                )
        elif expired_launch:
            state = "abandoned"
            terminal_state = "abandoned"
            reason = {
                "reason": "start_claim_deadline_expired",
                "prior_state": record.get("state"),
            }
        elif terminal_state in {"", "unknown", "watcher_stopped"}:
            # classify()'s stale_dead arm used to commit here with no host,
            # transport, token, or quiet check. The same predicate covers
            # that arm and proven-exited watcher_stopped rows.
            if not eligible_proven_exited_record(
                record,
                stale_s=stale_s,
                hostname_aliases=hostname_aliases,
            ):
                continue
            fresh = _reread_same_worker_instance(record)
            if fresh is None or not eligible_proven_exited_record(
                fresh,
                stale_s=stale_s,
                hostname_aliases=hostname_aliases,
            ):
                continue
            record = fresh
            state = "worker_dead"
            terminal_state = "worker_dead"
            reason = {
                "reason": "reconciler_observed_identity_dead",
                "prior_state": record.get("state"),
            }
            # Compare, journal commit, and the worker_dead projection share
            # this StateLock: ledger -> journal, then ledger -> capacity.
            # cmd_record re-checks that row under the same lock before publish.
            with StateLock():
                live_path = record_path(str(record["dispatch_id"]))
                try:
                    loaded = (
                        json.loads(live_path.read_text(encoding="utf-8"))
                        if live_path.exists()
                        else None
                    )
                except (OSError, json.JSONDecodeError, UnicodeError):
                    continue
                if live_path.exists():
                    if not isinstance(loaded, dict) or not _same_worker_instance(
                        loaded, record
                    ):
                        continue
                    current = loaded
                elif record.get("_archived_record"):
                    current = record
                else:
                    current = dict(record)
                result = commit_terminal_authority(
                    record,
                    state=state or terminal_state,
                    reason=reason,
                    terminal_state=terminal_state,
                    worker_still_alive=False,
                    headline=headline,
                )
                if (
                    result.committed
                    and result.value is not None
                    and needs_ledger_projection
                ):
                    committed_outcome = result.value.observation.get("outcome")
                    committed_reason = (
                        committed_outcome.get("reason")
                        or committed_outcome.get("error")
                        or reason
                        if isinstance(committed_outcome, dict)
                        else reason
                    )
                    history_records.append(
                        _project_committed_terminal(
                            current,
                            result.value,
                            committed_reason,
                            archived_only=bool(
                                current.get("_archived_record")
                                and not isinstance(loaded, dict)
                            ),
                            locked_row=current,
                        )
                    )
            identity_locked_commit = True
        if not identity_locked_commit:
            if expired_launch:
                policy = _muse_policy_terminal_override(
                    record,
                    state=state or terminal_state,
                    reason=reason,
                    terminal_state=terminal_state,
                )
                if policy is not None and policy.get("defer_reason"):
                    result = goalflight_journal.WriteResult(
                        goalflight_journal.WriteDisposition.RETRYABLE,
                        reason=str(policy["defer_reason"]),
                    )
                else:
                    policy_observation = None
                    if policy is not None:
                        state = str(policy["state"])
                        reason = policy["reason"]
                        terminal_state = terminal_state_for(state, reason)
                        policy_observation = {
                            "proposed_outcome": policy["proposed_outcome"],
                            "failure": policy["failure"],
                        }
                    observation = {
                        "state": state,
                        "terminal_state": terminal_state,
                        "outcome": failure_envelope(reason) or {},
                        "worker_still_alive": False,
                    }
                    if policy_observation is not None:
                        observation["muse_policy_override"] = policy_observation
                    result = authority.commit_expired_attempt(
                        str(expired_launches[str(record["dispatch_id"])]["attempt_id"]),
                        observed_at=reconcile_at,
                        terminal_state=terminal_state,
                        observation=observation,
                    )
            else:
                result = commit_terminal_authority(
                    record,
                    state=state or terminal_state,
                    reason=reason,
                    terminal_state=terminal_state,
                    worker_still_alive=False,
                    headline=headline,
                )
        if result.committed and result.value is not None:
            committed_outcome = result.value.observation.get("outcome")
            committed_reason = (
                committed_outcome.get("reason")
                or committed_outcome.get("error")
                or reason
                if isinstance(committed_outcome, dict)
                else reason
            )
            if result.value.idempotent:
                already_terminal += 1
            else:
                committed += 1
            if needs_ledger_projection and not identity_locked_commit:
                history_records.append(
                    _project_committed_terminal(
                        record,
                        result.value,
                        committed_reason,
                        archived_only=bool(record.get("_archived_record")),
                    )
                )
            try:
                import goalflight_capacity

                goalflight_capacity.release_terminal_dispatch(
                    str(record["dispatch_id"]), result.value.terminal_state,
                )
            except Exception as exc:
                print(
                    "goalflight_ledger: terminal capacity cleanup deferred: "
                    f"{type(exc).__name__}: {exc}",
                    file=sys.stderr,
                )
            if (
                status_observation is not None
                and status_observation.get("state") == "terminal_pending"
                and worker_identity_liveness(record)[0] == "dead"
            ):
                # A failed watcher publication can outlive its worker. Repair
                # only that pending mirror, from committed authority; ordinary
                # heartbeat sidecars remain owned by the watcher. Re-read so a
                # newer watcher verdict or a retired sidecar is not recreated.
                pending_status = _terminal_sidecar_observation(record)
                if pending_status is not None and pending_status.get("state") == "terminal_pending":
                    settled_state = str(
                        result.value.observation.get("state") or result.value.terminal_state
                    )
                    pending_status.update(
                        state=settled_state,
                        worker_alive=False,
                        liveness_state=goalflight_terminal.terminal_liveness_state(settled_state),
                        updated_at=int(time.time()),
                    )
                    pending_status.pop("terminal_pending_state", None)
                    pending_status.pop("ledger_finalize_error", None)
                    try:
                        goalflight_liveness.write_status(Path(record["status_path"]), pending_status)
                    except OSError:
                        # Authority already committed; leave the pending copy
                        # eligible for another reconciliation without losing mail.
                        retryable += 1
        elif result.cas_lost:
            cas_lost += 1
        else:
            retryable += 1
    if messages_dir is None:
        import goalflight_messages

        messages_dir = goalflight_messages.default_messages_dir()
    projected = authority.project_terminal_outbox(messages_dir=messages_dir)
    # Match cmd_finish's ordering: the wake projection is latency-sensitive,
    # while the console history blob is derived, blocking, and repairable by
    # catch-up. A slow or broken history writer must never delay or fail wake.
    for current in history_records:
        try:
            goalflight_fleet_console_history.project_terminal(current)
        except (KeyboardInterrupt, SystemExit):
            print(
                "history projection interrupted; terminals and wake are already durable",
                file=sys.stderr,
            )
            raise
        except BaseException:
            pass
    return {
        "ok": retryable == 0,
        "project_root": str(canonical_root),
        "committed": committed,
        "already_terminal": already_terminal,
        "cas_lost": cas_lost,
        "retryable": retryable,
        "overruled": overruled,
        "projected": len(projected),
    }


def cmd_reconcile_outbox(args: argparse.Namespace) -> int:
    aliases = tuple(
        alias
        for alias in (getattr(args, "local_hostname_alias", None) or ())
        if isinstance(alias, str) and alias
    )
    payload = reconcile_terminal_outbox(
        args.project_root,
        hostname_aliases=aliases,
    )
    print(json.dumps(payload, indent=None if args.json else 2, sort_keys=True))
    return 0 if payload["ok"] else 2


def cmd_archive(args: argparse.Namespace) -> int:
    import goalflight_reap_dispatch_homes as reaper

    payload = archive_terminal_records(
        deadline=time.monotonic() + reaper._SWEEP_TIMEOUT_SECONDS,
    )
    print(json.dumps(payload, indent=None if args.json else 2, sort_keys=True))
    return 0


def status_payload() -> dict:
    records = read_records(
        recent_window_days=STATUS_RECENT_WINDOW_DAYS,
        vanished="absent",
    )
    rows = []
    for r in records:
        classification = classify(r)
        terminal_state = r.get("terminal_state") or terminal_state_for(
            r.get("state"), r.get("reason") or r.get("error")
        )
        if _is_detached_controller_dead_record(r):
            if classification == "expected_live" or classification in {
                "unknown_no_pid",
                "identity_indeterminate",
            } or str(classification).startswith("stale_"):
                terminal_state = "unknown"
            elif classification == "worker_dead":
                terminal_state = "worker_dead"
        row = {
            "dispatch_id": r.get("dispatch_id"),
            "prompt_id": r.get("prompt_id"),
            "agent": r.get("agent"),
            "engine": str(r.get("engine") or infer_engine(r.get("agent"))),
            "shape": infer_shape(r),
            "account": r.get("account") or "unknown",
            "effective_account": r.get("effective_account"),
            "model": r.get("model"),
            "reasoning_effort": r.get("reasoning_effort"),
            "codex_session_id": r.get("codex_session_id"),
            "codex_home": r.get("codex_home"),
            "codex_home_owner_dispatch_id": r.get(
                "codex_home_owner_dispatch_id"
            ),
            "parent_dispatch_id": r.get("parent_dispatch_id"),
            "worktree_id": r.get("worktree_id"),
            "worktree_seat": r.get("worktree_seat"),
            "worktree_path": r.get("worktree_path"),
            "worktree_base": r.get("worktree_base"),
            "worktree_head": r.get("worktree_head"),
            "worktree_branch": r.get("worktree_branch"),
            "worktree_keep_ref": r.get("worktree_keep_ref"),
            "worktree_quarantine_ref": r.get("worktree_quarantine_ref"),
            "transport": r.get("transport"),
            "state": r.get("state"),
            "classification": classification,
            "terminal_state": terminal_state,
            "liveness_state": r.get("liveness_state"),
            "elapsed_s": elapsed_seconds(r),
            "worker_still_alive": r.get("worker_still_alive"),
            "worker_pid": r.get("worker_pid"),
            "worker_identity": r.get("worker_identity"),
            "project_root": r.get("project_root"),
            "controller_pid": r.get("controller_pid"),
            "controller_session_id": r.get("controller_session_id"),
            "prompt_path": r.get("prompt_path"),
            "task_ids": r.get("task_ids") if isinstance(r.get("task_ids"), list) else [],
            "stdout_path": r.get("stdout_path"),
            "stderr_path": r.get("stderr_path"),
            "status_path": r.get("status_path"),
            "detached": r.get("detached"),
            "os_sandbox": r.get("os_sandbox"),
            "started_at": r.get("started_at"),
            "ended_at": r.get("ended_at"),
            "updated_at": r.get("updated_at"),
            "reason": r.get("reason"),
            "error": r.get("error"),
            "artifact_path": r.get("artifact_path"),
            "artifact_paths": r.get("artifact_paths"),
            "artifacts": r.get("artifacts"),
            "declared_artifacts": r.get("declared_artifacts"),
            "draft_path": r.get("draft_path"),
            "draft_paths": r.get("draft_paths"),
            "output_path": r.get("output_path"),
            "output_paths": r.get("output_paths"),
            "result_path": r.get("result_path"),
            "result_paths": r.get("result_paths"),
        }
        hold = sidecar_terminal_hold(r)
        if hold is not None:
            row["sidecar_hold"] = hold["liveness"]
            row["sidecar_hold_reason"] = hold["reason"]
        rows.append(row)
    return {
        "schema": SCHEMA,
        "state_dir": str(state_dir()),
        "records": rows,
        "surplus_processes": scan_surplus(records),
    }


def parse_window(window: str | None) -> tuple[str, int]:
    spec = window or "7d"
    text = spec.strip().lower()
    if not text:
        raise ValueError("empty window")
    if text[-1] in {"h", "d"}:
        number_text = text[:-1]
        unit = text[-1]
    else:
        number_text = text
        unit = "d"
    if not number_text.isdigit():
        raise ValueError(f"malformed window {spec!r}; use <N>h, <N>d, or bare <N> days")
    number = int(number_text)
    if number <= 0:
        raise ValueError(f"malformed window {spec!r}; N must be positive")
    seconds = number * (3600 if unit == "h" else 86400)
    return f"{number}{unit}", seconds


def _record_times(record: dict) -> list[dt.datetime]:
    times = [parse_utc(record.get("started_at")), parse_utc(record.get("ended_at"))]
    return [item for item in times if item is not None]


def _in_window(record: dict, since: dt.datetime) -> bool:
    times = _record_times(record)
    if not times:
        return False
    return any(item >= since for item in times)


def _reason_text(record: dict) -> str | None:
    reason = record.get("reason")
    if reason not in (None, ""):
        return str(reason)
    error = record.get("error")
    if error not in (None, ""):
        if isinstance(error, (dict, list)):
            return json.dumps(error, sort_keys=True)
        return str(error)
    outcome = record.get("outcome")
    if isinstance(outcome, dict):
        for key in ("reason", "error"):
            value = outcome.get(key)
            if value not in (None, ""):
                if isinstance(value, (dict, list)):
                    return json.dumps(value, sort_keys=True)
                return str(value)
    return None


def _new_group() -> dict:
    return {
        "total": 0,
        "outcomes": 0,
        "in_flight": 0,
        "successes": 0,
        "success_rate": 0.0,
        "failure_modes": {},
        "mean_elapsed_s": None,
        "p95_elapsed_s": None,
        "recent_failures": [],
        "_elapsed_values": [],
        "_failure_rows": [],
    }


def _add_to_group(group: dict, record: dict) -> None:
    terminal_state = record.get("terminal_state") or terminal_state_for(
        record.get("state"), record.get("reason") or record.get("error")
    )
    group["total"] += 1
    if terminal_state == "unknown":
        group["in_flight"] += 1
    elif terminal_state == "complete":
        group["outcomes"] += 1
        group["successes"] += 1
    else:
        group["outcomes"] += 1
        failures = group["failure_modes"]
        failures[terminal_state] = failures.get(terminal_state, 0) + 1
        failure_time = parse_utc(record.get("ended_at")) or parse_utc(record.get("started_at")) or dt.datetime.min.replace(tzinfo=dt.timezone.utc)
        group["_failure_rows"].append(
            {
                "dispatch_id": record.get("dispatch_id") or "unknown",
                "terminal_state": terminal_state,
                "reason": _reason_text(record),
                "_time": failure_time,
            }
        )
    elapsed = elapsed_seconds(record)
    if elapsed is not None:
        group["_elapsed_values"].append(elapsed)


def _finalize_group(group: dict, recent_failures: int) -> dict:
    outcomes = group["outcomes"]
    values = sorted(group.pop("_elapsed_values"))
    failure_rows = sorted(group.pop("_failure_rows"), key=lambda item: item["_time"], reverse=True)
    if outcomes:
        group["success_rate"] = round(group["successes"] / outcomes, 4)
    if values:
        group["mean_elapsed_s"] = round(sum(values) / len(values), 3)
        index = max(0, math.ceil(0.95 * len(values)) - 1)
        group["p95_elapsed_s"] = round(values[index], 3)
    group["recent_failures"] = [
        {key: row.get(key) for key in ("dispatch_id", "terminal_state", "reason")}
        for row in failure_rows[:recent_failures]
    ]
    return group


def stats_payload(window: str | None = None, *, now: dt.datetime | None = None, recent_failures: int = 5) -> dict:
    spec, seconds = parse_window(window)
    if now is None:
        now = dt.datetime.now(dt.timezone.utc)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)
    now = now.astimezone(dt.timezone.utc)
    since = now - dt.timedelta(seconds=seconds)
    by_engine: dict[str, dict] = {}
    by_shape: dict[str, dict] = {}
    considered = 0
    for record in read_records(vanished="absent"):
        if not _in_window(record, since):
            continue
        considered += 1
        engine = str(record.get("engine") or infer_engine(record.get("agent")))
        shape = infer_shape(record)
        _add_to_group(by_engine.setdefault(engine, _new_group()), record)
        _add_to_group(by_shape.setdefault(shape, _new_group()), record)
    return {
        "schema": f"{SCHEMA}.stats.v1",
        "window": {
            "spec": spec,
            "seconds": seconds,
            "since": since.isoformat(timespec="seconds"),
            "until": now.isoformat(timespec="seconds"),
        },
        "records_considered": considered,
        "by_engine": {key: _finalize_group(value, recent_failures) for key, value in sorted(by_engine.items())},
        "by_shape": {key: _finalize_group(value, recent_failures) for key, value in sorted(by_shape.items())},
    }


def _format_recent_failures(rows: list[dict]) -> str:
    if not rows:
        return "-"
    parts = []
    for row in rows:
        reason = row.get("reason") or "-"
        if len(reason) > 60:
            reason = reason[:57] + "..."
        parts.append(f"{row.get('dispatch_id')}:{row.get('terminal_state')}:{reason}")
    return "; ".join(parts)


def format_stats_table(payload: dict) -> str:
    lines = [
        f"window={payload['window']['spec']} records={payload['records_considered']} "
        f"since={payload['window']['since']} until={payload['window']['until']}"
    ]
    for label, key in (("engine", "by_engine"), ("shape", "by_shape")):
        lines.append(f"by {label}:")
        groups = payload.get(key, {})
        if not groups:
            lines.append("  (none)")
            continue
        lines.append("  key total outcomes in_flight success_rate failures mean_s p95_s recent_failures")
        for name, row in groups.items():
            failures = ",".join(
                f"{mode}:{count}" for mode, count in sorted(row.get("failure_modes", {}).items())
            ) or "-"
            mean_s = "-" if row.get("mean_elapsed_s") is None else row["mean_elapsed_s"]
            p95_s = "-" if row.get("p95_elapsed_s") is None else row["p95_elapsed_s"]
            success_pct = round(float(row.get("success_rate", 0.0)) * 100, 1)
            lines.append(
                f"  {name} {row.get('total', 0)} {row.get('outcomes', 0)} "
                f"{row.get('in_flight', 0)} {success_pct}% {failures} "
                f"{mean_s} {p95_s} {_format_recent_failures(row.get('recent_failures', []))}"
            )
    return "\n".join(lines)


NONE_SANDBOX_TRIPLET = "requested=none supported=none enforced=none"


def sandbox_triplet(posture: object) -> str | None:
    if not isinstance(posture, dict):
        return None
    if not any(
        key in posture
        for key in ("requested_profile", "supported_profile", "enforced_profile")
    ):
        return None
    return (
        f"requested={posture.get('requested_profile') or 'none'}"
        f" supported={posture.get('supported_profile') or 'none'}"
        f" enforced={posture.get('enforced_profile') or 'none'}"
    )


def _record_status_line(row: dict, sandbox_suffix: str) -> str:
    return (
        f"- {row['classification']}: {row.get('dispatch_id')} "
        f"agent={row.get('agent')} pid={row.get('worker_pid')} "
        f"state={row.get('state')}{sandbox_suffix}"
    )


def format_status_lines(
    payload: dict, *, limit: int = 20, verbose: bool = False
) -> list[str]:
    """Human ledger status. Uniform none-sandbox is omitted unless --verbose."""
    lines = [f"dispatch ledger: {payload['state_dir']}"]
    all_rows = list(payload.get("records") or [])
    failed = unknown = 0
    for row in all_rows:
        classification = row.get("classification") or row.get("state")
        outcome = terminal_state_for(classification)
        if record_is_unreadable(row):
            unknown += 1
        elif classification in {"expected_live", "queued_capacity"}:
            continue
        elif outcome in goalflight_dispatch_states.TERMINAL_FAILURE_STATES:
            failed += 1
        elif outcome != "complete":
            unknown += 1
    rows = all_rows[:limit]
    lines.append(
        f"records: shown={len(rows)} total={len(all_rows)} failed={failed} unknown={unknown}"
    )
    if len(rows) < len(all_rows):
        lines.append(
            f"omitted {len(all_rows) - len(rows)} records; "
            f"detail: {Path(payload['state_dir']) / 'runs.d'}; "
            f"goalflight_ledger.py status --limit {len(all_rows)} (or status --json)"
        )
    triplets = [sandbox_triplet(row.get("os_sandbox")) for row in rows]
    interesting = {item for item in triplets if item and item != NONE_SANDBOX_TRIPLET}
    unique = set(triplets)
    if verbose:
        show_on = "all"
        summary: str | None = None
    elif not interesting:
        show_on = "none"
        summary = None
    elif unique == interesting and len(interesting) == 1:
        show_on = "none"
        summary = f"sandbox {next(iter(interesting))}"
    else:
        show_on = "interesting"
        summary = None
    if summary:
        lines.append(summary)
    for row, triplet in zip(rows, triplets):
        if show_on == "all" and triplet:
            suffix = f" sandbox {triplet}"
        elif show_on == "interesting" and triplet and triplet != NONE_SANDBOX_TRIPLET:
            suffix = f" sandbox {triplet}"
        else:
            suffix = ""
        lines.append(_record_status_line(row, suffix))
    surplus_value = payload.get("surplus_processes")
    if surplus_value is None:
        lines.append("surplus worker-like process scan unavailable")
    else:
        surplus = list(surplus_value)[:limit]
        if surplus:
            lines.append("surplus worker-like processes:")
            for proc in surplus:
                lines.append(
                    f"- pid={proc['pid']} comm={proc['comm']} args={proc['args']}"
                )
    return lines


def cmd_status(args: argparse.Namespace) -> int:
    payload = status_payload()
    if args.json:
        print(json.dumps(payload, sort_keys=True))
        return 0
    for line in format_status_lines(
        payload,
        limit=args.limit,
        verbose=getattr(args, "verbose", False),
    ):
        print(line)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="goal-flight dispatch ledger")
    sub = parser.add_subparsers(dest="cmd", required=True)

    rec = sub.add_parser("record")
    rec.add_argument("--dispatch-id")
    rec.add_argument("--prompt-id")
    rec.add_argument("--prompt-path")
    rec.add_argument("--task-id", help="Legacy singular linked task/bug id.")
    rec.add_argument("--task-ids", action="append", help="Comma-separated linked task/bug ids.")
    rec.add_argument("--agent", required=True)
    rec.add_argument("--engine")
    rec.add_argument("--shape", choices=["bash", "acp", "unknown"])
    rec.add_argument("--account")
    rec.add_argument("--effective-account")
    rec.add_argument("--request-envelope-json", help=argparse.SUPPRESS)
    rec.add_argument("--transport", default="unknown")
    rec.add_argument("--project-root")
    rec.add_argument("--controller-pid", type=int)
    rec.add_argument("--controller-session-id")
    rec.add_argument("--controller-label")
    rec.add_argument("--claimant-pid", type=int)
    rec.add_argument("--worker-pid", type=int)
    rec.add_argument("--acp-session-id")
    rec.add_argument("--logical-session-id")
    rec.add_argument("--lease-id")
    rec.add_argument("--stdout-path")
    rec.add_argument("--stderr-path")
    rec.add_argument("--status-path")
    rec.add_argument("--worktree-id", help=argparse.SUPPRESS)
    rec.add_argument("--worktree-seat", help=argparse.SUPPRESS)
    rec.add_argument("--worktree-path", help=argparse.SUPPRESS)
    rec.add_argument("--worktree-base", help=argparse.SUPPRESS)
    rec.add_argument(
        "--worktree-reclaimed-dispatch-id", help=argparse.SUPPRESS
    )
    rec.add_argument("--os-sandbox-json")
    # RUNNING belongs to the worker's pre-exec journal claim. A bare record
    # command can truthfully prepare STARTING, but it cannot impersonate that
    # worker-owned transition.
    rec.add_argument("--state", default="starting")
    rec.add_argument("--detached", action="store_true")
    rec.add_argument("--json", action="store_true")
    rec.set_defaults(func=cmd_record)

    fin = sub.add_parser("finish")
    fin.add_argument("--dispatch-id", required=True)
    fin.add_argument("--state", default="complete")
    fin.add_argument("--reason")
    fin.add_argument("--terminal-state", choices=sorted(
        {"complete", "idle_timeout", "watcher_stopped", "unknown"}
        | set(goalflight_dispatch_states.TERMINAL_FAILURE_STATES)
    ))
    fin.add_argument("--elapsed-s", type=float)
    fin.set_defaults(func=cmd_finish)

    cancel_requeue = sub.add_parser(
        "cancel-requeue",
        help="abandon a persisted quota/auth requeue intent so it cannot regenerate",
    )
    cancel_requeue.add_argument("--dispatch-id", required=True)
    cancel_requeue.set_defaults(func=cmd_cancel_requeue)

    reconcile = sub.add_parser(
        "reconcile-outbox",
        help="repair terminal journal authority and project pending outbox rows",
    )
    reconcile.add_argument("--project-root", type=Path, default=Path.cwd())
    reconcile.add_argument(
        "--local-hostname-alias",
        action="append",
        default=None,
        metavar="NAME",
        help=(
            "Treat rows stored under NAME as this host for this invocation "
            "only. Repeatable. Other exit proofs still apply."
        ),
    )
    reconcile.add_argument("--json", action="store_true")
    reconcile.set_defaults(func=cmd_reconcile_outbox)

    archive = sub.add_parser(
        "archive",
        help="move terminal ledger rows outside the recent history window",
    )
    archive.add_argument("--json", action="store_true")
    archive.set_defaults(func=cmd_archive)

    stat = sub.add_parser("status")
    stat.add_argument("--json", action="store_true")
    stat.add_argument("--limit", type=int, default=20)
    stat.add_argument(
        "--verbose",
        action="store_true",
        help="include per-row sandbox triplets even when they are uniform",
    )
    stat.set_defaults(func=cmd_status)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
