#!/usr/bin/env python3
"""Goal-flight ACP SDK wrapper.

Owns only process management, SDK connection setup, liveness observation, and
pidfile cleanup. Runner policy stays in ``goalflight_acp_run.py``.
"""

from __future__ import annotations

import asyncio
import argparse
import contextlib
from dataclasses import dataclass, field
from functools import lru_cache
import io
import inspect
import json
import logging
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Protocol

import goalflight_compat
import goalflight_acp_permits as permits
import goalflight_dispatch_states
import goalflight_journal
import goalflight_ledger
import goalflight_native_launch
import goalflight_quota_stuck
import goalflight_terminal
from goalflight_adapter_readiness import validate_os_sandbox_request
from goalflight_liveness import active_monotonic
from goalflight_os_sandbox import OS_SANDBOX_OFF, canonical_os_sandbox, prepare_os_sandbox_command


log = logging.getLogger("goal-flight.acp_client")

_VERSION = "0.4.5-sdk"
DEFAULT_ACP_LIMIT = 32 * 1024 * 1024
DEFAULT_OVERSIZED_DRAIN_CAP = 1024 * 1024
STDERR_DRAIN_CHUNK_BYTES = 64 * 1024
OVERSIZED_DROP_HEAD_BYTES = 1024
OVERSIZED_CLASSIFY_SCAN_BYTES = 64 * 1024
MAX_DROPPED_FRAME_RECORDS = 20
DEFAULT_PERMISSION_TIMEOUT_S = 30.0
# Inline permission mode, phase 1: controller-responsiveness window. How long the
# worker HOLDS its ACP permission open (awake-time) waiting for the orchestrator to
# ack OR decide before AUTO-DECLINING (deny + worker continues, no re-dispatch).
# 3 min assumes the orchestrator polls+acks each turn (see acp_pool.managed_pool
# "CONTROLLER CONTRACT"); short enough that a rate-limited/asleep orchestrator never
# blocks a worker on its own provider, long enough for the orchestrator to get a turn.
DEFAULT_INLINE_PERMISSION_TIMEOUT_S = 180.0
# Post-ACK user-decision window (awake-time): how long the worker waits for the
# human after the orchestrator acks, before auto-declining. Long by design (a
# coffee break); still bounded so a forgotten ack can't hold a slot forever.
DEFAULT_USER_PERMISSION_TIMEOUT_S = 36000.0  # 10h
INLINE_PERMISSION_POLL_S = 0.5
INLINE_HOLD_GRACE_S = 30.0
PERMISSION_MODE_AUTO = "auto"
PERMISSION_MODE_INLINE = "inline"
_PERMISSION_MODES = (PERMISSION_MODE_AUTO, PERMISSION_MODE_INLINE)
TERMINAL_TOOL_STATUSES = {"completed", "failed", "cancelled"}
WEDGE_PROGRESS_KINDS = {
    "agent_message_chunk",
    "agent_thought_chunk",
    "tool_call",
    "tool_call_update",
    "plan",
}
class _ClientBase(Protocol):
    pass


class AcpError(Exception):
    pass


class _UnavailableAcpSymbol:
    """Fail loudly when an ACP SDK name is used without the SDK.

    Bound in the import fallback so missing schema names raise a named
    ACP_IMPORT_ERROR instead of NameError. Must not silently succeed.
    """

    __slots__ = ("_symbol_name",)

    def __init__(self, name: str) -> None:
        object.__setattr__(self, "_symbol_name", name)

    def _unavailable(self, *_args: Any, **_kwargs: Any) -> Any:
        name = object.__getattribute__(self, "_symbol_name")
        detail = " ".join(str(ACP_IMPORT_ERROR).split()) or "no detail"
        raise AcpError(
            f"ACP_IMPORT_ERROR: ACP SDK is unavailable "
            f"({type(ACP_IMPORT_ERROR).__name__}: {detail}); cannot use {name}"
        ) from ACP_IMPORT_ERROR

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._unavailable()

    def __getattr__(self, item: str) -> Any:
        return self._unavailable()


try:  # Import lazily enough that non-ACP commands still run without the SDK.
    from acp import (  # type: ignore
        Client as _SdkClient,
        PROTOCOL_VERSION,
        RequestError,
        connect_to_agent,
        text_block,
    )
    from acp.connection import StreamDirection, StreamEvent  # type: ignore
    from acp.schema import (  # type: ignore
        AllowedOutcome,
        ClientCapabilities,
        DeniedOutcome,
        Implementation,
        RequestPermissionResponse,
    )

    ACP_IMPORT_ERROR: BaseException | None = None
    ClientBase = _SdkClient
except BaseException as e:  # pragma: no cover - exercised by doctor/system python
    ACP_IMPORT_ERROR = e
    PROTOCOL_VERSION = 1
    ClientBase = _ClientBase

    class RequestError(Exception):  # type: ignore[no-redef]
        @classmethod
        def method_not_found(cls, method: str) -> "RequestError":
            return cls(f"Method not found: {method}")

        @classmethod
        def invalid_params(cls, data: dict[str, Any] | None = None) -> "RequestError":
            return cls(f"Invalid params: {data}")

    AllowedOutcome = _UnavailableAcpSymbol("AllowedOutcome")
    ClientCapabilities = _UnavailableAcpSymbol("ClientCapabilities")
    DeniedOutcome = _UnavailableAcpSymbol("DeniedOutcome")
    Implementation = _UnavailableAcpSymbol("Implementation")
    RequestPermissionResponse = _UnavailableAcpSymbol("RequestPermissionResponse")
    StreamDirection = _UnavailableAcpSymbol("StreamDirection")
    StreamEvent = _UnavailableAcpSymbol("StreamEvent")
    connect_to_agent = _UnavailableAcpSymbol("connect_to_agent")
    text_block = _UnavailableAcpSymbol("text_block")


ACP_SDK_IMPORTABLE = "importable"
ACP_SDK_REEXEC = "reexec"
ACP_SDK_UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class AcpSdkResolution:
    state: str
    current_python: str
    target_python: str | None
    reason: str


def _acp_import_error_summary() -> str:
    if ACP_IMPORT_ERROR is None:
        return "none"
    detail = " ".join(str(ACP_IMPORT_ERROR).split()) or "no detail"
    return f"{type(ACP_IMPORT_ERROR).__name__}: {detail}"


def acp_sdk_resolution() -> AcpSdkResolution:
    """Classify whether ACP is importable, re-executable, or unsatisfied."""
    current = str(sys.executable)
    if ACP_IMPORT_ERROR is None:
        return AcpSdkResolution(
            state=ACP_SDK_IMPORTABLE,
            current_python=current,
            target_python=None,
            reason="acp is importable in the current interpreter",
        )

    override = os.environ.get("GOALFLIGHT_ACP_PYTHON")
    target = (
        Path(override).expanduser()
        if override
        else Path.home() / ".goal-flight" / "venvs" / "acp-0.10" / "bin" / "python"
    )
    target_text = str(target)
    import_error = _acp_import_error_summary()
    try:
        target_exists = target.exists()
        target_is_file = target.is_file()
    except OSError as exc:
        return AcpSdkResolution(
            state=ACP_SDK_UNAVAILABLE,
            current_python=current,
            target_python=target_text,
            reason=(
                f"could not inspect configured ACP interpreter {target_text}: "
                f"{type(exc).__name__}: {exc}; current import failed with {import_error}"
            ),
        )
    if not target_exists:
        remedy = (
            "set GOALFLIGHT_ACP_PYTHON to an interpreter containing "
            "agent-client-protocol==0.10.*"
            if override
            else "run install to create the managed agent-client-protocol==0.10.* environment"
        )
        return AcpSdkResolution(
            state=ACP_SDK_UNAVAILABLE,
            current_python=current,
            target_python=target_text,
            reason=(
                f"configured ACP interpreter does not exist at {target_text}; {remedy}; "
                f"current import failed with {import_error}"
            ),
        )
    if not target_is_file:
        return AcpSdkResolution(
            state=ACP_SDK_UNAVAILABLE,
            current_python=current,
            target_python=target_text,
            reason=(
                f"configured ACP interpreter is not a file: {target_text}; "
                f"current import failed with {import_error}"
            ),
        )

    target_path = os.path.abspath(os.path.normpath(target_text))
    current_path = os.path.abspath(os.path.normpath(current))
    if target_path == current_path:
        return AcpSdkResolution(
            state=ACP_SDK_UNAVAILABLE,
            current_python=current,
            target_python=target_text,
            reason=(
                f"configured ACP interpreter is already the current interpreter {current}, "
                f"but it cannot import acp ({import_error}); repair the SDK installation "
                "in that interpreter"
            ),
        )
    if not os.access(target, os.X_OK):
        return AcpSdkResolution(
            state=ACP_SDK_UNAVAILABLE,
            current_python=current,
            target_python=target_text,
            reason=(
                f"configured ACP interpreter is not executable: {target_text}; "
                f"current import failed with {import_error}"
            ),
        )
    return AcpSdkResolution(
        state=ACP_SDK_REEXEC,
        current_python=current,
        target_python=target_text,
        reason=(
            f"current interpreter cannot import acp ({import_error}); "
            f"re-exec is required with configured interpreter {target_text}"
        ),
    )


def require_acp_sdk() -> None:
    resolution = acp_sdk_resolution()
    if resolution.state == ACP_SDK_IMPORTABLE:
        return
    if resolution.state == ACP_SDK_REEXEC:
        message = f"ACP SDK requires a different interpreter: {resolution.reason}"
    else:
        message = f"ACP SDK requirement cannot be satisfied: {resolution.reason}"
    raise AcpError(message) from ACP_IMPORT_ERROR


def acp_limit_from_env() -> int:
    raw = os.environ.get("GOALFLIGHT_ACP_LIMIT")
    if not raw:
        return DEFAULT_ACP_LIMIT
    value = raw.strip().lower()
    multiplier = 1
    for suffix, scale in (("mb", 1024 * 1024), ("m", 1024 * 1024), ("kb", 1024), ("k", 1024)):
        if value.endswith(suffix):
            value = value[: -len(suffix)]
            multiplier = scale
            break
    try:
        limit = int(float(value) * multiplier)
    except ValueError as e:
        raise AcpError(f"invalid GOALFLIGHT_ACP_LIMIT={raw!r}") from e
    if limit <= 0:
        raise AcpError("GOALFLIGHT_ACP_LIMIT must be positive")
    return limit


def acp_oversized_drain_cap_from_env(limit: int) -> int:
    default = limit + DEFAULT_OVERSIZED_DRAIN_CAP
    raw = os.environ.get("GOALFLIGHT_ACP_OVERSIZED_DRAIN_CAP")
    if not raw:
        return default
    value = raw.strip().lower()
    multiplier = 1
    for suffix, scale in (("mb", 1024 * 1024), ("m", 1024 * 1024), ("kb", 1024), ("k", 1024)):
        if value.endswith(suffix):
            value = value[: -len(suffix)]
            multiplier = scale
            break
    try:
        cap = int(float(value) * multiplier)
    except ValueError as e:
        raise AcpError(f"invalid GOALFLIGHT_ACP_OVERSIZED_DRAIN_CAP={raw!r}") from e
    if cap <= 0:
        raise AcpError("GOALFLIGHT_ACP_OVERSIZED_DRAIN_CAP must be positive")
    return max(limit, cap)


def _ps_meta(pid: int) -> tuple[str, str] | None:
    try:
        r = subprocess.run(
            ["ps", "-o", "lstart=,comm=", "-p", str(pid)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=2,
        )
        if r.returncode != 0:
            return None
        line = r.stdout.strip()
        if not line:
            return None
        parts = line.split(None, 5)
        if len(parts) < 6:
            return None
        return " ".join(parts[:5]), parts[5]
    except Exception:
        return None


def _normalize_lstart(value: str) -> str:
    """Canonicalize ps lstart whitespace across producer and consumer formats."""
    return " ".join(value.split())


def _identity_token(identity: dict[str, Any] | None) -> dict[str, Any] | None:
    if not identity:
        return None
    return {
        key: identity[key]
        for key in ("pid", "start_token", "lstart", "comm")
        if identity.get(key)
    }


@dataclass(frozen=True)
class AcpTerminationResult:
    """Three-state worker-scope termination evidence.

    Capacity may be released only when ``confirmed`` is true and
    ``scope_alive`` is false. Live and unknown scopes remain accounted; reap
    deadlines bound cleanup latency, never the capacity record.
    """

    pid: int
    pgid: int
    confirmed: bool
    scope_alive: bool | None
    reason: str
    reap_timed_out: bool = False


class AcpTerminationUnconfirmed(AcpError):
    """Cleanup returned on deadline without proving worker-group death."""

    def __init__(
        self,
        message: str,
        *,
        result: AcpTerminationResult,
        proc: asyncio.subprocess.Process,
        started_identity: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.result = result
        self.proc = proc
        self.started_identity = started_identity


class PoolExhaustedError(AcpError):
    pass


_PIDFILE_DIR = Path(
    os.environ.get(
        "GOAL_FLIGHT_PIDFILE_DIR",
        goalflight_compat.temp_base() / "goal-flight-acp-pids.d",
    )
)
_live_connections: dict[int, "GoalflightAcpConnection"] = {}
_registry_lock = threading.Lock()


def _register_connection(conn: "GoalflightAcpConnection") -> None:
    with _registry_lock:
        _live_connections[conn.proc.pid] = conn
        _write_through_pidfile_locked()


def _unregister_connection(conn: "GoalflightAcpConnection") -> None:
    with _registry_lock:
        _live_connections.pop(conn.proc.pid, None)
        _write_through_pidfile_locked()


def mark_connection_detached(pid: int) -> bool:
    """Flag a live connection as intentionally detached (D2 non-destructive stall).

    Rewrites the orchestrator's pidfile so the worker's entry carries ``detached:
    true`` -> cleanup_ghosts (this orchestrator's next dispatch OR any sibling
    project sharing the pidfile dir) will SKIP it instead of SIGKILLing the
    still-running, intentionally-detached worker. Returns True if the pid was a
    live tracked connection.
    """
    with _registry_lock:
        conn = _live_connections.get(pid)
        if conn is None:
            return False
        conn._detached = True
        _write_through_pidfile_locked()
        return True


def _write_through_pidfile_locked() -> None:
    try:
        _PIDFILE_DIR.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        log.warning("could not create pidfile dir %s: %s", _PIDFILE_DIR, e)
        return
    own_pidfile = _PIDFILE_DIR / f"{os.getpid()}.jsonl"
    controller_identity = _identity_token(
        goalflight_compat.process_start_identity(os.getpid())
    )
    entries: list[str] = []
    for conn in _live_connections.values():
        if goalflight_compat.is_windows():
            identity = goalflight_compat.windows_process_identity(conn.proc.pid)
            if identity is None:
                continue
            entries.append(
                json.dumps(
                    {
                        "pid": conn.proc.pid,
                        "pgid": conn.verified_pgid,
                        "controller_identity": controller_identity,
                        "creation_time": identity.get("creation_time"),
                        "identity_source": identity.get("identity_source"),
                        "agent": conn.agent,
                        "session_id": conn.session_id,
                        "detached": conn._detached,
                    }
                )
            )
            continue
        identity = conn._started_identity
        meta = _ps_meta(conn.proc.pid)
        if identity is None and meta is None:
            continue
        lstart = str((identity or {}).get("lstart") or (meta or ("", ""))[0])
        comm = str((identity or {}).get("comm") or (meta or ("", ""))[1])
        entries.append(
            json.dumps(
                {
                    "pid": conn.proc.pid,
                    "pgid": conn.verified_pgid,
                    "controller_identity": controller_identity,
                    "started_at": lstart,
                    "cmd": comm,
                    "worker_identity": _identity_token(identity),
                    "agent": conn.agent,
                    "session_id": conn.session_id,
                    "detached": conn._detached,
                }
            )
        )
    try:
        if entries:
            own_pidfile.write_text("\n".join(entries) + "\n")
        else:
            own_pidfile.unlink(missing_ok=True)
    except OSError as e:
        log.warning("pidfile write failed (%s): %s", own_pidfile, e)


CLAUDE_ACP_SHIM_BASENAME = "claude-code-cli-acp"
DEFAULT_SHIM_ORPHAN_TTL_S = 600.0
_SHIM_REAP_GRACE_S = 5.0
_SHIM_REAP_POST_KILL_GRACE_S = 1.0
_SHIM_REAP_POLL_S = 0.05
# A non-advancing monotonic clock, or a PGID that remains visible after
# SIGKILL (for example while an uninterruptible member is stuck), must not let
# either grace loop spin forever. The poll caps are independent of the clock;
# a target still live at the cap is reported as stubborn and left unreaped.
_SHIM_REAP_MAX_GRACE_POLLS = 100
_SHIM_REAP_MAX_POST_KILL_GRACE_POLLS = 20
DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S = 2.0
# Dedicated provenance marker injected into every goal-flight-launched shim's
# environment (see spawn_acp_connection). The reaper DEFAULT-DENIES any orphan
# whose environment does not carry this var: the claude-code-cli-acp shim's
# primary use is editor-driven (Zed etc.), so an editor-launched shim that
# orphans to ppid==1 must NEVER be SIGKILLed by us. Presence of the var is the
# positive proof that goal-flight (not an editor/foreign launcher) owns it.
GOALFLIGHT_ACP_SHIM_OWNER_ENV = "GOALFLIGHT_ACP_SHIM_OWNER"


def _shim_owner_marker() -> str:
    """Stable, goal-flight-identifying owner value for this orchestrator.

    Stable for the orchestrator's lifetime (keyed on its pid) and prefixed with a
    fixed sentinel so the value is unmistakably goal-flight provenance. The reaper
    only checks PRESENCE of the marker var, not the value, but a stable value
    keeps logs/diagnostics legible across a single orchestrator run.
    """
    return f"goal-flight:{os.getpid()}"


def cleanup_ghosts(
    active_worker_pids: set[int] | None = None,
    *,
    process_rows: list[dict[str, Any]] | None = None,
) -> int:
    """Reap owned ACP ghosts while preserving live bash-tail workers."""
    own_worker_pids = active_worker_pids or set()
    rows = process_rows
    if rows is None and not goalflight_compat.is_windows():
        rows = _list_posix_process_rows()
    shim_paths = None if goalflight_compat.is_windows() else _claude_acp_shim_executable_paths()
    killed = 0
    if not _PIDFILE_DIR.exists():
        return (
            killed
            + _shim_reap_killed_count(
                reap_orphaned_acp_shims(
                    active_worker_pids=own_worker_pids,
                    process_rows=rows,
                    shim_paths=shim_paths,
                )
            )
            + _quota_reap_killed_count(reap_quota_stuck_workers(process_rows=rows))
        )
    skipped_stale = 0
    skipped_live_controller = 0
    skipped_live_bashtail = 0
    skipped_detached = 0
    skipped_unowned = 0
    controller_identities: dict[int, dict[str, Any] | None] = {}
    for pf in _PIDFILE_DIR.glob("*.jsonl"):
        owner_key = pf.stem.split(".", 1)[0]
        try:
            controller_pid = None if owner_key == "unowned" else int(owner_key)
        except ValueError:
            continue
        is_bash_tail_pidfile = ".bashtail." in pf.name
        try:
            lines = pf.read_text().splitlines()
        except OSError:
            continue
        entries: list[dict[str, Any]] = []
        for line in lines:
            line = line.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(entry, dict):
                entries.append(entry)
        if not is_bash_tail_pidfile and controller_pid is not None:
            if not any(
                isinstance(entry.get("controller_identity"), dict)
                and entry["controller_identity"].get("start_token")
                for entry in entries
            ):
                # Older pidfiles cannot prove which controller generation owns
                # the worker. Preserve them; unknown ownership is not a reap
                # warrant during the mixed-version upgrade window.
                skipped_stale += 1
                continue
            if controller_pid not in controller_identities:
                controller_identities[controller_pid] = (
                    goalflight_compat.process_start_identity(controller_pid)
                )
            current_controller = controller_identities[controller_pid]
            if not isinstance(current_controller, dict) or not current_controller.get(
                "start_token"
            ):
                # An unavailable controller probe cannot distinguish a dead
                # owner from a reused or inaccessible PID. Preserve the whole
                # pidfile and defer the decision to a later proven sweep.
                skipped_stale += 1
                log.warning(
                    "ghost_cleanup: controller pid=%d identity unavailable; "
                    "preserving pidfile",
                    controller_pid,
                )
                continue
            owner_matches = False
            for entry in entries:
                recorded_controller = entry.get("controller_identity")
                if not isinstance(recorded_controller, dict):
                    continue
                matched, _reason = goalflight_ledger.compare_fine_process_identities(
                    controller_pid, recorded_controller, current_controller
                )
                if matched:
                    owner_matches = True
                    break
            if owner_matches:
                skipped_live_controller += 1
                continue
        preserve_pidfile = False
        for entry in entries:
            pid = entry.get("pid")
            if not isinstance(pid, int) or pid in own_worker_pids:
                continue
            try:
                pgid = int(entry.get("pgid", pid))
            except (TypeError, ValueError):
                pgid = pid

            def group_not_proven_gone() -> bool:
                # Never pass an invalid/low PGID to killpg(0): that could probe
                # the controller's own process group. Unknown group identity
                # retains the pidfile as recovery evidence.
                return pgid <= 1 or _pgid_liveness(pgid) is not False

            is_bash_tail = is_bash_tail_pidfile and str(
                entry.get("agent", "")
            ).endswith("-bash-tail")
            if is_bash_tail or entry.get("detached") or controller_pid is None:
                # Detached workers were deliberately left for re-attach. Unowned
                # workers have no controller beacon proving they are abandoned.
                # A bash-tail worker can outlive its controller before the launcher's
                # finally block detach-stamps it. None is a ghost merely because no
                # live owner is known. Keep an identity-matching live worker and its
                # pidfile; once the worker and its whole group are gone, unlink it.
                protected_live = False
                if goalflight_compat.is_windows():
                    protected_live = goalflight_compat.pid_alive(pid)
                else:
                    meta = _ps_meta(pid)
                    current_identity = goalflight_ledger.process_identity(pid)
                    recorded_identity = entry.get("worker_identity")
                    recorded_lstart = entry.get("started_at")
                    recorded_comm = entry.get("cmd")
                    recorded_meta = (
                        (recorded_lstart, recorded_comm)
                        if isinstance(recorded_lstart, str) and isinstance(recorded_comm, str)
                        else None
                    )
                    if isinstance(recorded_identity, dict):
                        protected_live, _reason = (
                            goalflight_ledger.compare_process_identities(
                                pid, recorded_identity, current_identity
                            )
                        )
                    else:
                        # Legacy pidfiles have no generation token. A live PID
                        # is still preserved as unknown; it is never treated
                        # as identity-confirmed for a destructive action.
                        protected_live = goalflight_compat.pid_alive(pid)
                    if (is_bash_tail or controller_pid is None) and meta is None:
                        # Bash-tail and unowned entries lack an explicit reapable
                        # transition. When ps identity is unavailable, kill(0)
                        # liveness is enough to preserve metadata; the safe failure
                        # is a stale pidfile, never killing or forgetting a worker.
                        protected_live = goalflight_compat.pid_alive(pid)
                if protected_live:
                    if is_bash_tail:
                        skipped_live_bashtail += 1
                    elif entry.get("detached"):
                        skipped_detached += 1
                    else:
                        skipped_unowned += 1
                    preserve_pidfile = True
                    continue
                if group_not_proven_gone():
                    # A dead or unprobeable leader does not prove its group is
                    # gone. Retain the pidfile until a later sweep can recover
                    # the remaining group or prove the group absent.
                    preserve_pidfile = True
                continue
            if goalflight_compat.is_windows():
                liveness = goalflight_compat.pid_liveness(pid)
                if liveness is False:
                    continue
                if liveness is None:
                    # Boolean pid_alive would treat this as live and fall through
                    # to kill. Unknown is not a kill warrant; keep the pidfile.
                    skipped_stale += 1
                    preserve_pidfile = True
                    continue
                if not entry.get("creation_time"):
                    skipped_stale += 1
                    preserve_pidfile = True
                    log.warning(
                        "ghost_cleanup: windows pid=%d missing creation identity; "
                        "preserving pidfile without killing",
                        pid,
                    )
                    continue
                hard_signal = getattr(signal, "SIGKILL", signal.SIGTERM)
                if goalflight_compat.kill_pid(
                    pid,
                    hard_signal,
                    process_group=False,
                    expected_identity=entry,
                ):
                    killed += 1
                else:
                    skipped_stale += 1
                continue
            recorded_identity = entry.get("worker_identity")
            if not isinstance(recorded_identity, dict):
                skipped_stale += 1
                # Legacy lstart-only pidfiles cannot confirm a PID generation.
                # Preserve a currently live PID as unknown so cleanup never
                # discards re-attach metadata or authorizes a kill.
                if goalflight_compat.pid_alive(pid):
                    preserve_pidfile = True
                elif group_not_proven_gone():
                    preserve_pidfile = True
                log.warning(
                    "ghost_cleanup: pid=%d missing fine process identity; skipping kill",
                    pid,
                )
                continue
            current_identity = goalflight_ledger.process_identity(pid)
            matched, reason = goalflight_ledger.compare_fine_process_identities(
                pid, recorded_identity, current_identity
            )
            if not matched:
                skipped_stale += 1
                if group_not_proven_gone():
                    preserve_pidfile = True
                log.warning(
                    "ghost_cleanup: pid=%d stale reason=%s live=%r recorded=%r",
                    pid,
                    reason,
                    _identity_token(current_identity),
                    _identity_token(recorded_identity),
                )
                continue
            current_identity2 = goalflight_ledger.process_identity(pid)
            matched2, _reason2 = goalflight_ledger.compare_fine_process_identities(
                pid, current_identity, current_identity2
            )
            if not matched2:
                skipped_stale += 1
                if group_not_proven_gone():
                    preserve_pidfile = True
                continue
            agent = entry.get("agent", "")
            is_bash_tail = str(agent).endswith("-bash-tail")
            hard_signal = getattr(signal, "SIGKILL", signal.SIGTERM)
            killed_worker = False
            if is_bash_tail and pgid != pid:
                if goalflight_compat.kill_pid(pid, hard_signal, process_group=False):
                    killed += 1
                    killed_worker = True
            elif goalflight_compat.kill_pid(
                pid,
                hard_signal,
                pgid=pgid,
                process_group=True,
                fallback_to_pid=False,
            ):
                killed += 1
                killed_worker = True
            if not killed_worker and goalflight_compat.pid_alive(pid):
                preserve_pidfile = True
            if not killed_worker and group_not_proven_gone():
                preserve_pidfile = True
            if killed_worker and group_not_proven_gone():
                # A successful signal is not proof that the whole group has
                # reaped. Keep recovery evidence while any group remains.
                preserve_pidfile = True
        if not preserve_pidfile:
            pf.unlink(missing_ok=True)
    if (
        killed
        or skipped_stale
        or skipped_live_controller
        or skipped_live_bashtail
        or skipped_detached
        or skipped_unowned
    ):
        log.info(
            "ghost_cleanup: killed=%d skipped_stale=%d skipped_live_controllers=%d "
            "skipped_live_bashtail=%d skipped_detached=%d skipped_unowned=%d",
            killed,
            skipped_stale,
            skipped_live_controller,
            skipped_live_bashtail,
            skipped_detached,
            skipped_unowned,
        )
    return (
        killed
        + _shim_reap_killed_count(
            reap_orphaned_acp_shims(
                active_worker_pids=own_worker_pids,
                process_rows=rows,
                shim_paths=shim_paths,
            )
        )
        + _quota_reap_killed_count(reap_quota_stuck_workers(process_rows=rows))
    )


def _shim_reap_killed_count(result: dict[str, Any]) -> int:
    reaped = result.get("reaped")
    if not isinstance(reaped, list):
        return 0
    return len(reaped)


def _quota_reap_killed_count(result: dict[str, Any]) -> int:
    reaped = result.get("reaped")
    if not isinstance(reaped, list):
        return 0
    return len(reaped)


def _parse_etime_seconds(etime: str) -> float | None:
    raw = etime.strip()
    if not raw:
        return None
    days = 0
    if "-" in raw:
        day_part, raw = raw.split("-", 1)
        try:
            days = int(day_part)
        except ValueError:
            return None
    parts = raw.split(":")
    try:
        if len(parts) == 3:
            hours, minutes, seconds = (int(part) for part in parts)
            return float(days * 86400 + hours * 3600 + minutes * 60 + seconds)
        if len(parts) == 2:
            minutes, seconds = (int(part) for part in parts)
            return float(days * 86400 + minutes * 60 + seconds)
        if len(parts) == 1:
            return float(days * 86400 + int(parts[0]))
    except ValueError:
        return None
    return None


@lru_cache(maxsize=1)
def _npm_root_global(npm_path: str) -> Path | None:
    try:
        npm_root = subprocess.run(
            [npm_path, "root", "-g"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=4,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if npm_root.returncode != 0 or not npm_root.stdout.strip():
        return None
    return Path(npm_root.stdout.strip())


def _claude_acp_shim_executable_paths() -> set[str]:
    paths: set[str] = set()
    launcher = shutil.which(CLAUDE_ACP_SHIM_BASENAME)
    if launcher:
        with contextlib.suppress(OSError):
            paths.add(os.path.realpath(launcher))
    override = goalflight_compat.allowed_env_override(
        "GOALFLIGHT_CLAUDE_ACP_BIN_PATH",
        "GOALFLIGHT_ALLOW_CLAUDE_ACP_BIN_OVERRIDE",
    )
    if override:
        candidate = Path(override).expanduser()
        if candidate.is_file():
            with contextlib.suppress(OSError):
                paths.add(os.path.realpath(str(candidate)))
    npm_path = shutil.which("npm")
    root = _npm_root_global(npm_path) if npm_path else None
    if root is not None:
        platform_name = {
            "darwin": "darwin",
            "linux": "linux",
            "win32": "win32",
        }.get(sys.platform)
        machine = os.uname().machine.lower() if hasattr(os, "uname") else ""
        arch = {
            "x86_64": "x64",
            "amd64": "x64",
            "arm64": "arm64",
            "aarch64": "arm64",
        }.get(machine)
        if platform_name and arch:
            exe = (
                f"{CLAUDE_ACP_SHIM_BASENAME}.exe"
                if platform_name == "win32"
                else CLAUDE_ACP_SHIM_BASENAME
            )
            candidate = root / f"{CLAUDE_ACP_SHIM_BASENAME}-{platform_name}-{arch}" / "bin" / exe
            if candidate.is_file():
                with contextlib.suppress(OSError):
                    paths.add(os.path.realpath(str(candidate)))
    return paths


def _is_claude_acp_shim_executable(comm: str, shim_paths: set[str]) -> bool:
    if comm == CLAUDE_ACP_SHIM_BASENAME:
        return True
    if comm in shim_paths:
        return True
    basename = os.path.basename(comm)
    if basename != CLAUDE_ACP_SHIM_BASENAME:
        return False
    with contextlib.suppress(OSError):
        real_comm = os.path.realpath(comm)
        if real_comm in shim_paths:
            return True
    return False


def _list_posix_process_rows() -> list[dict[str, Any]]:
    try:
        result = subprocess.run(
            ["ps", "-axo", "pid=,ppid=,etime=,lstart=,comm="],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("shim_reap: process listing failed: %s", exc)
        return []
    if result.returncode != 0:
        log.warning("shim_reap: ps failed rc=%s", result.returncode)
        return []
    rows: list[dict[str, Any]] = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 8)
        if len(parts) < 9:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
        except ValueError:
            continue
        etime = parts[2]
        lstart = " ".join(parts[3:8])
        comm = parts[8].strip()
        rows.append(
            {
                "pid": pid,
                "ppid": ppid,
                "comm": comm,
                "lstart": lstart,
                "age_s": _parse_etime_seconds(etime),
            }
        )
    return rows


def _read_process_environ(pid: int) -> str | None:
    """Best-effort read of a process's environment block (POSIX).

    macOS exposes the environment in ``ps -E -ww -o command=`` (the env appears
    appended to the command column). Returns the raw text on success, or ``None``
    if it cannot be read (process gone, permission denied, ps error). The caller
    DEFAULT-DENIES on ``None`` -- an unreadable environment is treated as
    NOT-goal-flight, never as provenance.
    """
    try:
        result = subprocess.run(
            ["ps", "-E", "-ww", "-o", "command=", "-p", str(int(pid))],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=4,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("shim_reap: env read failed pid=%d: %s", pid, exc)
        return None
    if result.returncode != 0:
        return None
    text = result.stdout.strip()
    return text or None


def _shim_has_goalflight_provenance(pid: int) -> bool:
    """DEFAULT-DENY provenance check for an orphaned shim candidate.

    Returns True ONLY when the candidate process's environment carries the
    dedicated GOALFLIGHT_ACP_SHIM_OWNER marker that spawn_acp_connection injects.
    If the environment cannot be read OR the marker is absent, returns False so
    the reaper leaves the process alone. This is the positive goal-flight gate
    that prevents reaping an editor-launched (Zed etc.) claude-acp shim.
    """
    environ = _read_process_environ(pid)
    if not environ:
        return False
    return f"{GOALFLIGHT_ACP_SHIM_OWNER_ENV}=" in environ


def _ledger_tracked_worker_pids(active_worker_pids: set[int] | None = None) -> set[int]:
    tracked = set(active_worker_pids or ())
    with _registry_lock:
        tracked.update(_live_connections.keys())
    if not _PIDFILE_DIR.exists():
        return tracked
    for pidfile in _PIDFILE_DIR.glob("*.jsonl"):
        try:
            lines = pidfile.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            pid = entry.get("pid")
            if isinstance(pid, int):
                tracked.add(pid)
    return tracked


def _orphan_shim_candidates(
    rows: list[dict[str, Any]],
    *,
    tracked_pids: set[int],
    shim_paths: set[str],
    min_age_s: float | None,
    provenance_check: Callable[[int], bool] | None = None,
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for row in rows:
        pid = row.get("pid")
        ppid = row.get("ppid")
        comm = row.get("comm")
        if not isinstance(pid, int) or not isinstance(ppid, int) or not isinstance(comm, str):
            continue
        if ppid != 1:
            continue
        if pid in tracked_pids:
            continue
        if not _is_claude_acp_shim_executable(comm, shim_paths):
            continue
        age_s = row.get("age_s")
        if min_age_s is not None:
            if not isinstance(age_s, (int, float)) or float(age_s) <= float(min_age_s):
                continue
        # DEFAULT-DENY goal-flight provenance gate (kill path only). When a
        # provenance_check is supplied, a candidate is reaped ONLY if its env
        # carries our owner marker; absent/unreadable env => not reaped. The
        # count path passes no check (reporting is allowed to enumerate all
        # orphans, including editor-launched ones).
        if provenance_check is not None and not provenance_check(pid):
            continue
        candidates.append(row)
    return candidates


def count_orphaned_acp_shims(
    *,
    active_worker_pids: set[int] | None = None,
    process_rows: list[dict[str, Any]] | None = None,
    provenance_check: Callable[[int], bool] | None = None,
) -> dict[str, Any]:
    """Report orphaned claude-acp shims (ppid==1, not ledger-tracked; no TTL).

    This is REPORTING ONLY (it never kills). ``orphan_count`` enumerates ALL
    orphaned shims, which MAY include editor-launched (Zed etc.) shims that
    goal-flight did NOT spawn and would NEVER reap -- the count is informative
    about PTY pressure, not a count of reapable processes. To avoid implying all
    orphans are reapable, each orphan is labelled with ``goalflight_owned`` (its
    provenance) and ``reapable_count`` reports the goal-flight-owned subset that
    the reaper would actually act on. ``provenance_check`` is injectable (pid ->
    bool) so callers/tests can avoid the per-pid ``ps`` env read; when omitted it
    defaults to the real environment probe.
    """
    if goalflight_compat.is_windows():
        return {
            "orphan_count": 0,
            "orphans": [],
            "reapable_count": 0,
            "count_includes_foreign_shims": True,
            "skipped": "windows",
        }
    shim_paths = _claude_acp_shim_executable_paths()
    rows = process_rows if process_rows is not None else _list_posix_process_rows()
    tracked = _ledger_tracked_worker_pids(active_worker_pids)
    orphans = _orphan_shim_candidates(
        rows,
        tracked_pids=tracked,
        shim_paths=shim_paths,
        min_age_s=None,
    )
    prov = provenance_check or _shim_has_goalflight_provenance
    labelled: list[dict[str, Any]] = []
    reapable = 0
    for row in orphans:
        owned = bool(prov(int(row["pid"])))
        if owned:
            reapable += 1
        labelled.append(
            {
                "pid": row["pid"],
                "ppid": row["ppid"],
                "age_s": row.get("age_s"),
                "comm": row.get("comm"),
                "goalflight_owned": owned,
            }
        )
    return {
        "orphan_count": len(orphans),
        "reapable_count": reapable,
        # The total may include editor/foreign shims goal-flight never launched
        # and would never reap; do not present orphan_count as reapable.
        "count_includes_foreign_shims": True,
        "orphans": labelled,
    }


def _pgid_alive(pgid: int) -> bool:
    return _pgid_liveness(pgid) is not False


def _pgid_liveness(pgid: int) -> bool | None:
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except (PermissionError, OSError):
        return None


def _termination_scope_liveness(*, pid: int, pgid: int) -> tuple[bool | None, str]:
    """Return live/dead/unknown for the full worker scope.

    A successful ``ps`` walk can prove the group empty (zombies do not consume
    capacity). Failed probes stay unknown unless both direct PID and PGID
    fallbacks independently report absence.
    """
    try:
        result = subprocess.run(
            ["ps", "-axo", "pid=,pgid=,stat="],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
            timeout=5.0,
        )
    except (OSError, subprocess.TimeoutExpired):
        result = None
    if result is not None and result.returncode == 0:
        for line in result.stdout.splitlines():
            parts = line.split(None, 2)
            if len(parts) != 3:
                continue
            try:
                row_pid = int(parts[0])
                row_pgid = int(parts[1])
            except ValueError:
                continue
            if row_pid != pid and row_pgid != pgid:
                continue
            state = parts[2].strip().upper()
            if not state or not state.startswith("Z"):
                return True, "process_group_live"
        return False, "process_group_gone"

    pid_live = goalflight_compat.pid_alive(pid)
    pgid_live = _pgid_liveness(pgid)
    if pid_live or pgid_live is True:
        return True, "process_group_live_probe_fallback"
    if not pid_live and pgid_live is False:
        return False, "process_group_gone_probe_fallback"
    return None, "process_group_liveness_indeterminate"


def _termination_targets_live(*, pid: int, pgid: int) -> bool:
    """Report non-zombie target/group members, falling back conservatively."""
    alive, _reason = _termination_scope_liveness(pid=pid, pgid=pgid)
    return alive is not False


def termination_result_for_process(
    *,
    pid: int,
    pgid: int,
    reason: str,
    reap_timed_out: bool = False,
) -> AcpTerminationResult:
    scope_alive, scope_reason = _termination_scope_liveness(pid=pid, pgid=pgid)
    return AcpTerminationResult(
        pid=pid,
        pgid=pgid,
        confirmed=scope_alive is False,
        scope_alive=scope_alive,
        reason=f"{reason}:{scope_reason}",
        reap_timed_out=reap_timed_out,
    )


async def bounded_process_reap(
    proc: asyncio.subprocess.Process,
    *,
    timeout_s: float = DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S,
) -> bool:
    """Await one child reap under a deadline; false means not confirmed reaped."""
    if proc.returncode is not None:
        return True
    try:
        await asyncio.wait_for(proc.wait(), timeout=max(0.001, float(timeout_s)))
    except (asyncio.TimeoutError, TimeoutError):
        return proc.returncode is not None
    except Exception:
        return False
    return proc.returncode is not None


def _terminate_process_group(
    pgid: int,
    *,
    pid: int | None = None,
    expected_identity: dict[str, Any] | None = None,
    identity_probe: Callable[[int], dict[str, Any] | None] | None = None,
    grace_s: float = _SHIM_REAP_GRACE_S,
) -> str:
    """Escalate SIGTERM -> SIGKILL for a POSIX process group."""
    if goalflight_compat.is_windows():
        return "skipped_windows"
    target = int(pgid)
    worker_pid = int(pid or target)
    probe = identity_probe or goalflight_ledger.process_identity

    def identity_status() -> tuple[bool, str]:
        return goalflight_ledger.compare_fine_process_identities(
            worker_pid, expected_identity, probe(worker_pid)
        )

    def wait_for_group_exit(
        deadline: float, max_polls: int
    ) -> bool:
        for _ in range(max_polls):
            if time.monotonic() >= deadline:
                return _pgid_alive(target)
            if not _pgid_alive(target):
                return False
            time.sleep(_SHIM_REAP_POLL_S)
        return _pgid_alive(target)

    identity_ok, identity_reason = identity_status()
    if not identity_ok:
        return f"skip_identity:{identity_reason}"
    actions: list[str] = []
    group_term_sent = False
    try:
        os.killpg(target, signal.SIGTERM)
        actions.append("SIGTERM")
        group_term_sent = True
    except (ProcessLookupError, PermissionError, OSError):
        identity_ok, identity_reason = identity_status()
        if not identity_ok:
            actions.append(f"skip_identity:{identity_reason}")
            return "+".join(actions)
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.kill(worker_pid, signal.SIGTERM)
            actions.append("SIGTERM(pid)")
    deadline = time.monotonic() + grace_s
    still_alive = wait_for_group_exit(deadline, _SHIM_REAP_MAX_GRACE_POLLS)
    if still_alive:
        identity_ok, identity_reason = identity_status()
        leader_exited = identity_reason == "dead"
        if not identity_ok and not (leader_exited and group_term_sent):
            actions.append(f"skip_identity:{identity_reason}")
            return "+".join(actions)
        # A successful group SIGTERM established this PGID while the leader's
        # fine identity still matched. The group ID remains allocated while any
        # member survives, so a dead leader does not by itself invalidate the
        # same still-live group for escalation.
        try:
            os.killpg(target, getattr(signal, "SIGKILL", signal.SIGTERM))
            actions.append("SIGKILL")
        except (ProcessLookupError, PermissionError, OSError):
            if leader_exited:
                return "+".join(actions) if actions else "noop"
            identity_ok, identity_reason = identity_status()
            if not identity_ok:
                actions.append(f"skip_identity:{identity_reason}")
                return "+".join(actions)
            with contextlib.suppress(
                ProcessLookupError, PermissionError, OSError
            ):
                os.kill(
                    worker_pid, getattr(signal, "SIGKILL", signal.SIGTERM)
                )
                actions.append("SIGKILL(pid)")
    if any(action.startswith("SIGKILL") for action in actions):
        deadline = time.monotonic() + _SHIM_REAP_POST_KILL_GRACE_S
        still_alive = wait_for_group_exit(
            deadline, _SHIM_REAP_MAX_POST_KILL_GRACE_POLLS
        )
        if still_alive:
            # Intermediate killpg(0) probes are cheap and bounded. Only the
            # deadline confirmation needs the process table, and it must happen
            # once so a stubborn group cannot turn a one-second grace into a
            # 20 Hz ps storm.
            if _termination_targets_live(pid=worker_pid, pgid=target):
                actions.append("stubborn")
                log.warning(
                    "process group pgid=%d survived SIGKILL grace; leaving it unreaped",
                    target,
                )
    return "+".join(actions) if actions else "noop"


def _termination_incomplete(
    *,
    pid: int,
    pgid: int,
    action: str,
    target_liveness_probe: Callable[[int, int], bool] | None = None,
) -> bool:
    del action  # Completion is determined by live targets, not signal history.
    if target_liveness_probe is not None:
        return target_liveness_probe(pid, pgid)
    return _termination_targets_live(pid=pid, pgid=pgid)


def reap_orphaned_acp_shims(
    *,
    active_worker_pids: set[int] | None = None,
    ttl_s: float = DEFAULT_SHIM_ORPHAN_TTL_S,
    process_rows: list[dict[str, Any]] | None = None,
    shim_paths: set[str] | None = None,
    terminate_group: Callable[[int], str] | None = None,
    provenance_check: Callable[[int], bool] | None = None,
    identity_probe: Callable[[int], dict[str, Any] | None] | None = None,
    target_liveness_probe: Callable[[int, int], bool] | None = None,
) -> dict[str, Any]:
    """Ledger-independent reaper for orphaned claude-acp shims (ppid==1 past TTL).

    A candidate is reaped ONLY if it passes a DEFAULT-DENY goal-flight provenance
    gate: its environment must carry the GOALFLIGHT_ACP_SHIM_OWNER marker that
    spawn_acp_connection injects. An editor-launched (foreign) shim that orphans
    to ppid==1 past TTL will NOT carry the marker and is left untouched. The
    provenance_check is injectable (callable pid -> bool) so tests need no real
    shell-out; it defaults to reading the process environment via ps.
    """
    if os.environ.get("GOALFLIGHT_NO_SHIM_REAP", "").strip() in {"1", "true", "yes"}:
        return {"skipped": "GOALFLIGHT_NO_SHIM_REAP", "reaped": [], "candidates": []}
    if goalflight_compat.is_windows():
        return {"skipped": "windows", "reaped": [], "candidates": []}
    try:
        paths = shim_paths if shim_paths is not None else _claude_acp_shim_executable_paths()
        rows = process_rows if process_rows is not None else _list_posix_process_rows()
        tracked = _ledger_tracked_worker_pids(active_worker_pids)
        prov = provenance_check or _shim_has_goalflight_provenance
        probe_identity = identity_probe or goalflight_ledger.process_identity
        preliminary_candidates = _orphan_shim_candidates(
            rows,
            tracked_pids=tracked,
            shim_paths=paths,
            min_age_s=ttl_s,
            provenance_check=None,
        )
        captured_identities: dict[int, dict[str, Any] | None] = {}
        for row in preliminary_candidates:
            pid = row.get("pid")
            if not isinstance(pid, int):
                continue
            captured = probe_identity(pid)
            listed_lstart = row.get("lstart")
            if (
                captured
                and isinstance(listed_lstart, str)
                and captured.get("lstart")
                and _normalize_lstart(str(captured["lstart"]))
                != _normalize_lstart(listed_lstart)
            ):
                captured = None
            captured_identities[pid] = captured
        candidates = [
            row for row in preliminary_candidates if prov(int(row["pid"]))
        ]
        reaped: list[dict[str, Any]] = []
        for row in candidates:
            pid = int(row["pid"])
            age_s = row.get("age_s")
            expected_identity = captured_identities.get(pid)
            try:
                pgid = os.getpgid(pid)
            except (OSError, ProcessLookupError):
                pgid = pid
            current_identity = probe_identity(pid)
            identity_ok, identity_reason = (
                goalflight_ledger.compare_fine_process_identities(
                    pid, expected_identity, current_identity
                )
            )
            if not identity_ok:
                log.warning(
                    "shim_reap: skip pid=%d identity=%s",
                    pid,
                    identity_reason,
                )
                continue
            if terminate_group is not None:
                action = terminate_group(pgid)
            else:
                action = _terminate_process_group(
                    pgid,
                    pid=pid,
                    expected_identity=expected_identity,
                    identity_probe=probe_identity,
                )
            if _termination_incomplete(
                pid=pid,
                pgid=pgid,
                action=action,
                target_liveness_probe=target_liveness_probe,
            ):
                log.warning(
                    "shim_reap: pid=%d termination incomplete action=%s",
                    pid,
                    action,
                )
                continue
            entry = {
                "pid": pid,
                "age_s": age_s,
                "pgid": pgid,
                "action": action,
                "comm": row.get("comm"),
            }
            reaped.append(entry)
            log.info(
                "shim_reap: pid=%d age_s=%s action=%s comm=%s",
                pid,
                age_s,
                action,
                row.get("comm"),
            )
        return {"reaped": reaped, "candidates": candidates, "skipped": None}
    except Exception as exc:
        log.warning("shim_reap: failed: %s", exc)
        return {"reaped": [], "candidates": [], "error": str(exc)}


def _quota_stuck_record_for_pid(pid: int, records: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]] | None:
    for record in records:
        try:
            worker_pid = int(record.get("worker_pid") or 0)
        except (TypeError, ValueError):
            continue
        if worker_pid != pid:
            continue
        if _quota_record_is_acp(record):
            continue
        info = goalflight_quota_stuck.record_quota_signature(record, require_tail=True)
        if info:
            return record, info
    return None


def _quota_record_is_acp(record: dict[str, Any]) -> bool:
    agent = str(record.get("agent") or "").strip().lower()
    return bool(
        str(record.get("shape") or "").strip().lower() == "acp"
        or str(record.get("transport") or "").strip().lower() == "acp"
        or agent.endswith("-acp")
        or record.get("acp_session_id")
    )


def _quota_worker_identity_matches(
    record: dict[str, Any],
    row: dict[str, Any],
    *,
    identity_probe: Callable[[int], dict[str, Any] | None] | None = None,
) -> tuple[bool, str]:
    recorded = record.get("worker_identity")
    if not isinstance(recorded, dict):
        return False, "missing_worker_identity"
    try:
        pid = int(row.get("pid") or record.get("worker_pid") or 0)
    except (TypeError, ValueError):
        return False, "no_pid"
    probe = identity_probe or goalflight_ledger.process_identity
    current = probe(pid)
    return goalflight_ledger.compare_fine_process_identities(
        pid, recorded, current
    )


def _quota_no_controller_progress(record: dict[str, Any]) -> bool:
    state = str(record.get("state") or record.get("classification") or "").strip()
    if state in goalflight_quota_stuck.RATE_LIMITED_STATES:
        return True
    return record.get("worker_alive") is False or record.get("worker_still_alive") is False


def _release_quota_stuck_lease(worker_pid: int, *, dispatch_id: object, reason: dict[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {
        "released_lease_id": None,
        "lease_expected": bool(dispatch_id),
        "lease_release_error": None,
    }
    try:
        import goalflight_capacity
    except Exception as exc:
        result["lease_release_error"] = str(exc)
        log.error("quota_stuck_reap: lease release import failed: %s", exc)
        return result
    try:
        with goalflight_capacity.StateLock():
            data = goalflight_capacity.load_state()
            for lease_id, lease in list((data.get("leases") or {}).items()):
                if lease.get("state") != "active":
                    continue
                same_pid = False
                lease_pid = lease.get("worker_pid")
                lease_has_pid = lease_pid not in (None, "")
                if lease_has_pid:
                    with contextlib.suppress(TypeError, ValueError):
                        same_pid = int(lease_pid) == int(worker_pid)
                same_dispatch = bool(dispatch_id and lease.get("dispatch_id") == dispatch_id)
                if same_dispatch:
                    result["lease_expected"] = True
                if not same_pid and not (same_dispatch and not lease_has_pid):
                    continue
                lease["state"] = "rate_limited"
                lease["released_at"] = goalflight_capacity.iso()
                lease["reason"] = reason
                result["released_lease_id"] = str(lease_id)
                break
            if result["released_lease_id"]:
                goalflight_capacity.save_state(data)
    except OSError as exc:
        # Capacity state I/O can be retried by the next quota-stuck sweep.
        # Invalid lease payloads/serialization are permanent and must escape.
        result["lease_release_error"] = str(exc)
        log.error(
            "quota_stuck_reap: lease release failed pid=%s dispatch_id=%s: %s",
            worker_pid,
            dispatch_id,
            exc,
        )
    return result


def _finish_quota_stuck_ledger(record: dict[str, Any], *, reason: dict[str, Any]) -> bool:
    dispatch_id = record.get("dispatch_id")
    if not dispatch_id:
        return False
    try:
        if not goalflight_ledger.record_path(str(dispatch_id)).exists():
            return False
        # The reaper required a live tail quota signature, so the measured
        # limit state exists: commit it through the sole terminal emitter.
        limit_state = str(
            reason.get("limit_state") or goalflight_dispatch_states.LIMIT_UNKNOWN_STATE
        )
        with contextlib.redirect_stdout(io.StringIO()):
            code = goalflight_ledger.cmd_finish(
                argparse.Namespace(
                    dispatch_id=str(dispatch_id),
                    state=limit_state,
                    terminal_state=limit_state,
                    reason=reason,
                    worker_still_alive=False,
                )
            )
        return code == 0
    except OSError as exc:
        # Transient filesystem may recover on a later sweep. After terminate,
        # that retry is best-effort: a dead PID may drop out of selection.
        log.error("quota_stuck_reap: ledger update failed dispatch_id=%s: %s", dispatch_id, exc)
    except (goalflight_journal.JournalDisappeared, goalflight_journal.JournalIOError):
        # Fatal journal subtypes. A one-shot IO/disappearance cannot be
        # re-selected once the worker PID is gone; swallowing would leave a
        # permanently nonterminal ledger row.
        raise
    except goalflight_journal.JournalBusy as exc:
        # Busy/contention is the only journal class this handler treats as
        # deferrable.
        log.error("quota_stuck_reap: ledger update failed dispatch_id=%s: %s", dispatch_id, exc)
    return False


def _terminate_quota_process_group(
    pgid: int,
    *,
    expected_identity: dict[str, Any] | None = None,
    identity_probe: Callable[[int], dict[str, Any] | None] | None = None,
) -> str:
    return _terminate_process_group(
        int(pgid),
        pid=int(pgid),
        expected_identity=expected_identity,
        identity_probe=identity_probe,
    )


def reap_quota_stuck_workers(
    *,
    process_rows: list[dict[str, Any]] | None = None,
    records: list[dict[str, Any]] | None = None,
    ttl_s: float | None = None,
    getpgid: Callable[[int], int] | None = None,
    terminate_group: Callable[[int], str] | None = None,
    now_ts: float | None = None,
    enabled: bool | None = None,
    identity_probe: Callable[[int], dict[str, Any] | None] | None = None,
    target_liveness_probe: Callable[[int, int], bool] | None = None,
) -> dict[str, Any]:
    """Reap bash-tail workers proven stuck on provider quota.

    DEFAULT-DENY gates: explicit opt-in, ACP record hard-deny, tail quota
    signature, aged signature, bash-tail comm allowlist, pgid == pid, and
    orphan/no-progress evidence. ACP shims stay on the existing ACP-specific
    teardown path.
    """
    if enabled is None:
        enabled = goalflight_quota_stuck.quota_reap_enabled()
    if not enabled:
        return {"skipped": goalflight_quota_stuck.QUOTA_STUCK_REAP_ENABLE_ENV, "reaped": [], "candidates": []}
    if goalflight_compat.is_windows():
        return {"skipped": "windows", "reaped": [], "candidates": []}
    min_age_s = float(ttl_s if ttl_s is not None else goalflight_quota_stuck.quota_reap_min_age_s())
    rows = process_rows if process_rows is not None else _list_posix_process_rows()
    ledger_records = records if records is not None else goalflight_ledger.read_records()
    pgid_for = getpgid or os.getpgid
    now = time.time() if now_ts is None else now_ts
    candidates: list[dict[str, Any]] = []
    reaped: list[dict[str, Any]] = []
    for row in rows:
        pid = row.get("pid")
        ppid = row.get("ppid")
        comm = Path(str(row.get("comm") or "")).name
        if not isinstance(pid, int) or not isinstance(ppid, int):
            continue
        if comm not in goalflight_quota_stuck.BASH_TAIL_WORKER_COMM_ALLOWLIST:
            continue
        age_s = row.get("age_s")
        if not isinstance(age_s, (int, float)) or float(age_s) < min_age_s:
            continue
        matched = _quota_stuck_record_for_pid(pid, ledger_records)
        if matched is None:
            continue
        record, info = matched
        tail_mtime = info.get("tail_mtime")
        if not isinstance(tail_mtime, (int, float)) or float(tail_mtime) > now - min_age_s:
            continue
        if ppid != 1 and not _quota_no_controller_progress(record):
            continue
        identity_ok, identity_reason = _quota_worker_identity_matches(
            record, row, identity_probe=identity_probe
        )
        if not identity_ok:
            log.info(
                "quota_stuck_reap: skip pid=%d dispatch_id=%s identity=%s",
                pid,
                record.get("dispatch_id"),
                identity_reason,
            )
            continue
        try:
            pgid = int(pgid_for(pid))
        except (OSError, TypeError, ValueError):
            continue
        if pgid != pid:
            continue
        reason = {
            "message": "quota_stuck_worker_reaped",
            "provider": goalflight_quota_stuck.provider_for_agent(record.get("agent")),
            "rate_limit_signature": info.get("signature"),
            "limit_signature": info.get("signature"),
            "limit_kind": info.get("limit_kind"),
            "limit_state": info.get("limit_state"),
            "reset_at": info.get("reset_at"),
            "retry_after": info.get("retry_after"),
            "tail_path": info.get("tail_path"),
        }
        candidate = {
            "pid": pid,
            "ppid": ppid,
            "pgid": pgid,
            "comm": comm,
            "age_s": age_s,
            "dispatch_id": record.get("dispatch_id"),
            "provider": reason["provider"],
            "signature": info.get("signature"),
        }
        candidates.append(candidate)
        identity_ok, identity_reason = _quota_worker_identity_matches(
            record, row, identity_probe=identity_probe
        )
        if not identity_ok:
            if identity_reason != "dead":
                candidate["action"] = f"skipped:{identity_reason}"
                continue
            action = "skip_identity:dead"
        else:
            try:
                if terminate_group is not None:
                    action = terminate_group(pgid)
                else:
                    action = _terminate_process_group(
                        pgid,
                        pid=pid,
                        expected_identity=record.get("worker_identity"),
                        identity_probe=identity_probe,
                    )
            except (ProcessLookupError, PermissionError, OSError) as exc:
                candidate["action"] = f"failed:{type(exc).__name__}"
                continue
        if _termination_incomplete(
            pid=pid,
            pgid=pgid,
            action=action,
            target_liveness_probe=target_liveness_probe,
        ):
            candidate["action"] = action
            continue
        lease_result = _release_quota_stuck_lease(pid, dispatch_id=record.get("dispatch_id"), reason=reason)
        ledger_updated = _finish_quota_stuck_ledger(record, reason=reason)
        entry = dict(candidate)
        entry.update(
            {
                "action": action,
                "released_lease_id": lease_result.get("released_lease_id"),
                "ledger_updated": ledger_updated,
            }
        )
        bookkeeping_errors: list[str] = []
        if lease_result.get("lease_release_error"):
            bookkeeping_errors.append(f"lease_release_error:{lease_result['lease_release_error']}")
        if lease_result.get("lease_expected") and not lease_result.get("released_lease_id"):
            bookkeeping_errors.append("lease_not_released")
        if not ledger_updated:
            bookkeeping_errors.append("ledger_not_updated")
        if bookkeeping_errors:
            entry["partial_failure"] = True
            entry["bookkeeping_errors"] = bookkeeping_errors
            candidates[-1]["partial_failure"] = True
            candidates[-1]["bookkeeping_errors"] = bookkeeping_errors
            log.error(
                "quota_stuck_reap: partial bookkeeping failure pid=%d dispatch_id=%s errors=%s",
                pid,
                record.get("dispatch_id"),
                ",".join(bookkeeping_errors),
            )
            continue
        reaped.append(entry)
        log.info(
            "quota_stuck_reap: pid=%d pgid=%d provider=%s signature=%s action=%s",
            pid,
            pgid,
            reason["provider"],
            info.get("signature"),
            action,
        )
    partial_failures = [candidate for candidate in candidates if candidate.get("partial_failure")]
    return {"skipped": None, "reaped": reaped, "partial_failures": partial_failures, "candidates": candidates}


def resume_startup_reap(**kwargs: Any) -> dict[str, Any]:
    """Reap orphaned claude-acp shims on orchestrator resume startup."""
    return reap_orphaned_acp_shims(**kwargs)


def classify_message(message: dict[str, Any]) -> str:
    method = message.get("method")
    if method == "session/update":
        update = ((message.get("params") or {}).get("update") or {})
        return str(update.get("sessionUpdate") or update.get("session_update") or method)
    if method == "session/request_permission":
        return "request_permission"
    if method:
        return str(method)
    if "error" in message:
        return "response_error"
    if "result" in message:
        return "response"
    return "event"


def _tool_id(payload: dict[str, Any]) -> str | None:
    value = (
        payload.get("toolCallId")
        or payload.get("tool_call_id")
        or payload.get("id")
        or payload.get("title")
    )
    return str(value) if value else None


def _tool_status(payload: dict[str, Any]) -> str | None:
    value = payload.get("status")
    return str(value).lower() if value is not None else None


@dataclass
class AcpLivenessActivity:
    permission_timeout_s: float = DEFAULT_PERMISSION_TIMEOUT_S
    raw_events_seen: int = 0
    wedge_progress_seen: int = 0
    last_event_mono: float = field(default_factory=active_monotonic)
    last_progress_mono: float = field(default_factory=active_monotonic)
    last_event_kind: str | None = None
    outstanding_tools: dict[str, float] = field(default_factory=dict)
    pending_permissions: dict[str, float] = field(default_factory=dict)
    # Permissions the inline router is deliberately HOLDING open while it asks the
    # controller/user (permission_mode="inline"). Tracked separately from
    # pending_permissions because the semantics differ: a held inline permission
    # is healthy (the worker is intentionally paused), so it counts toward
    # outstanding_count (granting the heartbeat's silence grace) but is EXEMPT
    # from the short permission_timeout_s expiry. Each value is the hold's own
    # deadline; a stuck hold is reaped only after that deadline plus grace.
    inline_held_permissions: dict[str, float] = field(default_factory=dict)
    dropped_frames: int = 0
    dropped_frame_records: list[dict[str, Any]] = field(default_factory=list)
    turn_started_mono: float | None = None
    turn_completed_mono: float | None = None
    turn_stop_reason: str | None = None
    turn_completed_count: int = 0

    def begin_turn(self, now: float | None = None) -> None:
        now = active_monotonic() if now is None else now
        self.turn_started_mono = now
        self.turn_completed_mono = None
        self.turn_stop_reason = None

    def finish_turn(self, stop_reason: str | None = None, now: float | None = None) -> None:
        now = active_monotonic() if now is None else now
        self.turn_completed_mono = now
        self.turn_stop_reason = stop_reason or "unknown"
        self.turn_completed_count += 1

    def turn_in_flight(self) -> bool:
        return self.turn_started_mono is not None and self.turn_stop_reason is None

    def turn_silent_for(self, now: float | None = None) -> float:
        if self.turn_started_mono is None:
            return 0.0
        now = active_monotonic() if now is None else now
        return max(0.0, now - max(self.turn_started_mono, self.last_event_mono))

    def note_message(self, message: dict[str, Any], now: float | None = None) -> str:
        now = active_monotonic() if now is None else now
        kind = classify_message(message)
        self.raw_events_seen += 1
        self.last_event_mono = now
        self.last_event_kind = kind
        if kind in WEDGE_PROGRESS_KINDS:
            self.wedge_progress_seen += 1
            self.last_progress_mono = now
        self._apply_tool_activity(message, kind, now)
        return kind

    def _apply_tool_activity(self, message: dict[str, Any], kind: str, now: float) -> None:
        if kind in {"tool_call", "tool_call_update"}:
            update = ((message.get("params") or {}).get("update") or {})
            tool_id = _tool_id(update)
            status = _tool_status(update)
            if tool_id and status in TERMINAL_TOOL_STATUSES:
                self.outstanding_tools.pop(tool_id, None)
            elif tool_id:
                self.outstanding_tools.setdefault(tool_id, now)
        elif kind == "request_permission":
            params = message.get("params") or {}
            tool_call = params.get("toolCall") or params.get("tool_call") or {}
            tool_id = _tool_id(tool_call) or _tool_id(params) or str(message.get("id") or "")
            if tool_id:
                self.pending_permissions.setdefault(tool_id, now)

    def note_dropped_frame(self, record: dict[str, Any] | None = None) -> None:
        self.dropped_frames += 1
        if record is not None:
            self.dropped_frame_records.append(record)
            if len(self.dropped_frame_records) > MAX_DROPPED_FRAME_RECORDS:
                del self.dropped_frame_records[:-MAX_DROPPED_FRAME_RECORDS]

    def reset_progress_clock(self, now: float | None = None) -> None:
        self.last_progress_mono = active_monotonic() if now is None else now

    def resolve_permission(self, tool_id: str | None = None) -> None:
        if tool_id:
            self.pending_permissions.pop(tool_id, None)
        elif self.pending_permissions:
            self.pending_permissions.clear()

    def hold_inline_permission(self, tool_id: str, deadline: float) -> None:
        """Mark a permission as held-open by the inline router (healthy pause)."""
        if tool_id:
            self.inline_held_permissions.setdefault(tool_id, deadline)

    def extend_inline_hold(self, tool_id: str, deadline: float) -> None:
        """Push out an existing inline hold's deadline (orchestrator acked; the worker
        is now waiting on the user). No-op if the hold isn't tracked."""
        if tool_id and tool_id in self.inline_held_permissions:
            self.inline_held_permissions[tool_id] = deadline

    def release_inline_permission(self, tool_id: str | None = None) -> None:
        if tool_id:
            self.inline_held_permissions.pop(tool_id, None)
        elif self.inline_held_permissions:
            self.inline_held_permissions.clear()

    def has_inline_holds(self) -> bool:
        return bool(self.inline_held_permissions)

    # Removed _prune_permissions: timed_out now expires and reports permissions; silent pruning hid timeouts.

    def _expired_permissions(self, now: float) -> list[tuple[str, float]]:
        if self.permission_timeout_s <= 0:
            return []
        return [
            (key, started_at)
            for key, started_at in self.pending_permissions.items()
            if now - started_at >= self.permission_timeout_s
        ]

    def outstanding_count(self, now: float | None = None) -> int:
        return (
            len(self.outstanding_tools)
            + len(self.pending_permissions)
            + len(self.inline_held_permissions)
        )

    def timed_out(self, now: float, max_tool_s: float) -> tuple[str, float] | None:
        expired_permissions = self._expired_permissions(now)
        if expired_permissions:
            tool_id, started_at = expired_permissions[0]
            for expired_id, _ in expired_permissions:
                self.pending_permissions.pop(expired_id, None)
            return tool_id, now - started_at
        if self.permission_timeout_s <= 0:
            self.pending_permissions.clear()
        for tool_id, deadline in list(self.inline_held_permissions.items()):
            age_past_deadline = now - deadline
            if now >= deadline + INLINE_HOLD_GRACE_S:
                self.inline_held_permissions.pop(tool_id, None)
                return tool_id, age_past_deadline
        if max_tool_s <= 0:
            return None
        for tool_id, started_at in self.outstanding_tools.items():
            age = now - started_at
            if age >= max_tool_s:
                return tool_id, age
        for tool_id, started_at in list(self.pending_permissions.items()):
            age = now - started_at
            if age >= max_tool_s:
                self.pending_permissions.pop(tool_id, None)
                return tool_id, age
        return None

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        now = active_monotonic() if now is None else now
        turn_completed_for_s = (
            max(0.0, now - self.turn_completed_mono)
            if self.turn_completed_mono is not None
            else 0.0
        )
        return {
            "raw_events_seen": self.raw_events_seen,
            "wedge_progress_seen": self.wedge_progress_seen,
            "last_event_kind": self.last_event_kind,
            "quiet_for_s": now - self.last_event_mono,
            "progress_quiet_for_s": now - self.last_progress_mono,
            "outstanding_count": self.outstanding_count(now),
            "inline_held": len(self.inline_held_permissions),
            "dropped_frames": self.dropped_frames,
            "dropped_frame_records": list(self.dropped_frame_records),
            "turn_in_flight": self.turn_in_flight(),
            "turn_silent_for_s": self.turn_silent_for(now),
            "turn_stop_reason": self.turn_stop_reason,
            "turn_completed_for_s": turn_completed_for_s,
            "turn_completed_count": self.turn_completed_count,
        }


def _looks_like_json_rpc_line(line: bytes) -> bool:
    stripped = line.lstrip()
    return bool(stripped) and stripped.startswith(b"{")


_JSON_RPC_METHOD_RE = re.compile(rb'"method"\s*:')
_JSON_RPC_RESPONSE_RE = re.compile(rb'"(?:result|error)"\s*:')
_JSON_RPC_ID_RE = re.compile(rb'"id"\s*:\s*(?P<value>"(?:\\.|[^"\\])*"|-?(?:0|[1-9]\d*)|null)')
_JSON_RPC_METHOD_VALUE_RE = re.compile(rb'"method"\s*:\s*(?P<value>"(?:\\.|[^"\\])*")')
_ACP_NOTIFICATION_METHODS = {"session/update"}
_ACP_REQUEST_METHODS = {"session/request_permission"}


def _reader_buffer_head(reader: Any, max_bytes: int = OVERSIZED_DROP_HEAD_BYTES) -> bytes:
    current = reader
    seen: set[int] = set()
    for _ in range(8):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        buffer = getattr(current, "_buffer", None)
        if buffer:
            try:
                return bytes(buffer[:max_bytes])
            except TypeError:
                pass
        next_reader = None
        for attr in ("_inner", "inner", "_reader", "reader"):
            candidate = getattr(current, attr, None)
            if candidate is not None and id(candidate) not in seen:
                next_reader = candidate
                break
        if next_reader is None:
            break
        current = next_reader
    return b""


def _recover_json_rpc_id(head: bytes) -> tuple[bool, Any]:
    match = _JSON_RPC_ID_RE.search(head)
    if match is None:
        return False, None
    try:
        return True, json.loads(match.group("value").decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False, None


def _recover_json_rpc_method(head: bytes) -> str | None:
    match = _JSON_RPC_METHOD_VALUE_RE.search(head)
    if match is None:
        return None
    try:
        value = json.loads(match.group("value").decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, str) else None


def _classify_oversized_json_rpc_head(
    head: bytes,
    *,
    scan_complete: bool = True,
    scan_truncated: bool = False,
) -> tuple[str, bool, Any, bool]:
    stripped = head.lstrip()
    if not stripped:
        return "request", False, None, True
    if not stripped.startswith(b"{"):
        return "unknown", False, None, False
    has_method = _JSON_RPC_METHOD_RE.search(head) is not None
    has_response = _JSON_RPC_RESPONSE_RE.search(head) is not None
    method = _recover_json_rpc_method(head)
    has_id, request_id = _recover_json_rpc_id(head)
    if has_method and has_id:
        return "request", True, request_id, False
    if has_method and method in _ACP_REQUEST_METHODS:
        return "request", False, None, True
    if has_method and method in _ACP_NOTIFICATION_METHODS:
        return "notification", False, None, False
    if has_method:
        if scan_complete and not scan_truncated:
            return "notification", False, None, False
        return "request", False, None, True
    if not has_response and (scan_truncated or not scan_complete):
        return "request", False, None, True
    return "unknown", False, None, False


class _OversizedFrameScan:
    def __init__(self, initial_head: bytes = b"") -> None:
        self._surface = bytearray(initial_head[:OVERSIZED_DROP_HEAD_BYTES])
        self._classify = bytearray()
        self.truncated = False
        self.complete = False

    def feed(self, data: bytes) -> None:
        if not data:
            return
        surface_remaining = OVERSIZED_DROP_HEAD_BYTES - len(self._surface)
        if surface_remaining > 0:
            self._surface.extend(data[:surface_remaining])
        classify_remaining = OVERSIZED_CLASSIFY_SCAN_BYTES - len(self._classify)
        if classify_remaining > 0:
            self._classify.extend(data[:classify_remaining])
        if len(data) > classify_remaining:
            self.truncated = True

    @property
    def surface_head(self) -> bytes:
        return bytes(self._surface)

    @property
    def classify_head(self) -> bytes:
        if self._classify:
            return bytes(self._classify)
        return bytes(self._surface)


class JsonRpcLineFilterReader(asyncio.StreamReader):
    """Drop stdout lines that are not JSON-RPC objects.

    Some ACP workers (notably OpenCode with the LiteLLM plugin) print human
    diagnostics to stdout during startup. The ACP SDK expects newline-delimited
    JSON only; skipping non-object lines keeps the transport stable.
    """

    def __init__(self, inner: asyncio.StreamReader) -> None:
        super().__init__()
        self._inner = inner
        self.skipped_lines = 0

    async def readuntil(self, separator: bytes = b"\n") -> bytes:
        while True:
            line = await self._inner.readuntil(separator)
            if _looks_like_json_rpc_line(line):
                return line
            self.skipped_lines += 1
            if log.isEnabledFor(logging.DEBUG):
                log.debug(
                    "skipping non-json acp stdout: %r",
                    line.decode(errors="replace").rstrip()[:200],
                )

    async def read(self, n: int = -1) -> bytes:
        return await self._inner.read(n)


class GuardedStreamReader(asyncio.StreamReader):
    """StreamReader subclass that drops over-limit newline frames and continues."""

    def __init__(
        self,
        inner: asyncio.StreamReader,
        *,
        limit: int,
        drain_cap: int | None = None,
        on_drop: Callable[[dict[str, Any]], Any] | None = None,
        response_writer: Any | None = None,
        on_pathological_drop: Callable[[], Any] | None = None,
    ) -> None:
        super().__init__(limit=limit)
        self._inner = inner
        self._limit = limit
        self._drain_cap = drain_cap if drain_cap is not None else limit + DEFAULT_OVERSIZED_DRAIN_CAP
        self._on_drop = on_drop
        self._response_writer = response_writer
        self._on_pathological_drop = on_pathological_drop
        self.dropped_frames = 0

    async def readuntil(self, separator: bytes = b"\n") -> bytes:
        while True:
            try:
                return await self._inner.readuntil(separator)
            except asyncio.LimitOverrunError as e:
                await self._drop_oversized_frame(e, separator)

    async def read(self, n: int = -1) -> bytes:
        # LimitOverrunError is newline-frame specific and is handled by
        # readuntil(); raw read(n) has no safe separator to drain toward.
        return await self._inner.read(n)

    async def _drop_oversized_frame(self, error: asyncio.LimitOverrunError, separator: bytes) -> None:
        initial_head = _reader_buffer_head(self._inner)
        frame_scan = _OversizedFrameScan(initial_head)
        total_drained = 0
        safe_reply_sent = False
        drain_cap_exceeded = False
        drop_recorded = False
        drop_record: dict[str, Any] | None = None

        async def drain_exactly_bounded(count: int) -> int:
            remaining = self._drain_cap - total_drained
            read_count = min(max(1, count), max(1, remaining + 1))
            try:
                data = await self._inner.readexactly(read_count)
            except asyncio.IncompleteReadError as e:
                data = e.partial
            frame_scan.feed(data)
            return len(data)

        async def record_drop() -> None:
            nonlocal drop_recorded, drop_record, safe_reply_sent
            if drop_recorded:
                return
            kind, has_request_id, request_id, id_unrecoverable = _classify_oversized_json_rpc_head(
                frame_scan.classify_head,
                scan_complete=frame_scan.complete,
                scan_truncated=frame_scan.truncated,
            )
            if kind == "request":
                safe_reply_sent = await self._send_oversized_request_error(request_id)
            record = {
                "byte_count": total_drained,
                "kind": kind,
                "head": frame_scan.surface_head[:OVERSIZED_DROP_HEAD_BYTES].decode("utf-8", errors="replace"),
            }
            if drain_cap_exceeded:
                record["drain_cap_exceeded"] = True
                record["drain_cap"] = self._drain_cap
            if kind == "request":
                if has_request_id:
                    record["id"] = request_id
                if id_unrecoverable:
                    record["id_unrecoverable"] = True
                record["safe_reply_sent"] = safe_reply_sent
            self.dropped_frames += 1
            drop_recorded = True
            drop_record = record
            log.error("dropped over-limit ACP frame (%s): %s", error, record)
            if self._on_drop is not None:
                result = self._on_drop(record)
                if inspect.isawaitable(result):
                    await result

        async def note_pathological_once() -> None:
            nonlocal drain_cap_exceeded
            if drain_cap_exceeded:
                return
            drain_cap_exceeded = True
            await record_drop()
            if self._on_pathological_drop is not None:
                result = self._on_pathological_drop()
                if inspect.isawaitable(result):
                    await result

        try:
            consumed = max(1, int(getattr(error, "consumed", 0) or 0))
            total_drained += await drain_exactly_bounded(consumed)
            if total_drained > self._drain_cap:
                await note_pathological_once()
            while True:
                await asyncio.sleep(0)
                if drain_cap_exceeded:
                    chunk = await self._inner.read(65536)
                    if not chunk:
                        break
                    total_drained += len(chunk)
                    continue
                try:
                    tail = await self._inner.readuntil(separator)
                    frame_scan.feed(tail)
                    frame_scan.complete = True
                    total_drained += len(tail)
                    if total_drained > self._drain_cap:
                        await note_pathological_once()
                        continue
                    break
                except asyncio.LimitOverrunError as e:
                    consumed = max(1, int(getattr(e, "consumed", 0) or 0))
                    total_drained += await drain_exactly_bounded(consumed)
                    if total_drained > self._drain_cap:
                        await note_pathological_once()
                except asyncio.IncompleteReadError as e:
                    frame_scan.feed(e.partial)
                    frame_scan.complete = True
                    total_drained += len(e.partial)
                    break
        finally:
            await record_drop()
            if drop_record is not None:
                drop_record["byte_count"] = total_drained

    async def _send_oversized_request_error(self, request_id: Any) -> bool:
        writer = self._response_writer
        if writer is None or getattr(writer, "is_closing", lambda: True)():
            return False
        response = {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32600, "message": "oversized frame dropped"},
        }
        try:
            writer.write(json.dumps(response, separators=(",", ":")).encode("utf-8") + b"\n")
            return True
        except Exception:
            log.exception("failed to send oversized ACP request error response")
            return False


def _tc_get(obj: Any, *names: str) -> Any:
    """Read a field from an ACP tool_call/location that may be an SDK object OR a
    raw dict (snake_case and camelCase keys). Returns the first present value, so
    the policy behaves the same whether codex-acp sent a typed object (prod) or a
    dict reaches us (tests, future transports)."""
    for name in names:
        if isinstance(obj, dict):
            if name in obj and obj[name] is not None:
                return obj[name]
        else:
            val = getattr(obj, name, None)
            if val is not None:
                return val
    return None


def _tool_call_locations(tool_call: Any) -> list[str]:
    """Path strings from an ACP ToolCall/ToolCallUpdate ``locations`` array
    (each entry is {path, line?}), tolerating both SDK objects and dicts."""
    out: list[str] = []
    for loc in _tc_get(tool_call, "locations") or []:
        path = _tc_get(loc, "path")
        if path:
            out.append(str(path))
    return out


def _path_outside_cwd(raw: str, root: Path) -> bool:
    """True if ``raw`` is NOT within ``root`` (already ``Path(cwd).resolve()``)
    after symlink resolution -- the same resolve()+is_relative_to test the
    existing scope-leak audit (_scan_out_of_scope_paths) uses. Resolving BOTH
    sides makes a symlink cwd and a symlink-inside-cwd escape compare
    consistently (no case/spelling mismatch from mixing resolved vs lexical
    forms). Relative paths resolve against root. Fails CLOSED: an
    unresolvable/uncomparable path is treated as outside (escalate), never
    silently in-scope."""
    try:
        p = Path(raw)
        if not p.is_absolute():
            p = root / p
        return not p.resolve().is_relative_to(root)
    except (OSError, ValueError, RuntimeError):
        return True  # cannot classify -> fail closed (escalate)


def _targets_outside_cwd(tool_call: Any, cwd: str | None) -> list[str]:
    """Location paths that are NOT PROVABLY inside the worker's cwd (the worktree
    sandbox). Relative paths resolve against cwd. Fails CLOSED: when there are
    located targets but no usable boundary (cwd empty/unresolvable), EVERY target
    counts as outside -- we cannot prove in-scope, so we escalate rather than
    silently allow. No locations -> nothing to prove -> empty (benign)."""
    locs = _tool_call_locations(tool_call)
    if not locs:
        return []
    if not cwd:
        return list(locs)  # no boundary to prove against -> fail closed
    try:
        root = Path(cwd).resolve()
    except (OSError, ValueError, TypeError):
        return list(locs)  # unresolvable cwd -> fail closed
    return [raw for raw in locs if _path_outside_cwd(raw, root)]


def _same_dir(a: str | None, b: str | None) -> bool:
    """True if a and b resolve to the same directory. Fail-safe: unknown/
    unresolvable -> False (rebuild rather than reuse a wrong-cwd worker).
    Compares realpath at call time; assumes cwd is a stable directory, not a
    symlink retargeted mid-session (goal-flight cwds are worktrees, not mutable
    symlinks)."""
    if not a or not b:
        return False
    try:
        return os.path.realpath(a) == os.path.realpath(b)
    except OSError:
        return False


# Permission router decisions. The orchestrator (this client) auto-allows obvious
# in-scope work so the worker perceives no delay, denies hardcoded-dangerous
# operations, and ESCALATES genuinely boundary-crossing requests to the user.
PERMISSION_ALLOW = "allow"
PERMISSION_DENY = "deny"
PERMISSION_ESCALATE = "escalate"
MAX_PERMISSION_ROUTER_DECISIONS = 50
_PERMISSION_ROUTER_TITLE_MAX = 160
_PERMISSION_ROUTER_STR_MAX = 240
_PERMISSION_ROUTER_LIST_MAX = 10
_PERMISSION_ROUTER_OPTIONS_MAX = 8

# Tool kinds that MODIFY state (ACP ToolKind). A write-like permission whose
# targets we cannot see (no locations) cannot be proven in-worktree -> escalate.
_WRITE_KINDS = frozenset({"edit", "delete", "move"})
_READ_SAFE_KINDS = frozenset({"", "read", "search", "think"})
# Once a worker has asked USER-CONFIRM, kindless requests lose the narrow
# compatibility exemption above: only an explicitly read-only kind may proceed
# until the correlated question is resolved. A kindless adapter request could be
# state-changing, so treating it as safe while authorization is outstanding
# would turn the question into implicit approval.
_USER_CONFIRM_READ_SAFE_KINDS = frozenset({"read", "search", "think"})
_USER_CONFIRM_MARKER_RE = re.compile(
    rf"^\**{goalflight_terminal.MARKER_SIGIL_OPT_RE}\**"
    r"USER-CONFIRM:\**\s*(.+?)\s*\**$"
)


def _has_actionable_user_confirm_marker(text: str) -> bool:
    """Match USER-CONFIRM with the same fence/payload rules as acp_runner."""
    fence = goalflight_terminal.MarkdownFenceTracker()
    for line in str(text or "").splitlines():
        if fence.consume_boundary(line):
            continue
        if fence.in_fence:
            continue
        match = _USER_CONFIRM_MARKER_RE.match(line.strip())
        if match:
            payload = match.group(1).rstrip("* \t")
            if payload and not goalflight_terminal.marker_is_template_example("USER-CONFIRM", payload):
                return True
    return False


def _compact_router_str(value: Any, limit: int = _PERMISSION_ROUTER_STR_MAX) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _compact_router_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    out: list[str] = []
    for item in value[:_PERMISSION_ROUTER_LIST_MAX]:
        compact = _compact_router_str(item)
        if compact:
            out.append(compact)
    return out


def _compact_router_options(value: Any) -> list[dict[str, str]]:
    if not isinstance(value, list):
        return []
    out: list[dict[str, str]] = []
    for item in value[:_PERMISSION_ROUTER_OPTIONS_MAX]:
        kind = _compact_router_str(_tc_get(item, "kind"), 80)
        option_id = _compact_router_str(_tc_get(item, "option_id", "optionId"), 160)
        row: dict[str, str] = {}
        if kind is not None:
            row["kind"] = kind
        if option_id is not None:
            row["option_id"] = option_id
        if row:
            out.append(row)
    return out


def _compact_router_record(record: dict[str, Any]) -> dict[str, Any]:
    compact: dict[str, Any] = {}
    for key, limit in (
        ("key", 160),
        ("tool_call_id", 160),
        ("session_id", 160),
        ("kind", 80),
        ("cwd", _PERMISSION_ROUTER_STR_MAX),
        ("decision", 80),
        ("option_id", 160),
        ("reason", 160),
    ):
        value = _compact_router_str(record.get(key), limit)
        if value is not None:
            compact[key] = value
    title = _compact_router_str(record.get("title"), _PERMISSION_ROUTER_TITLE_MAX)
    if title is not None:
        compact["title"] = title
    compact["locations"] = _compact_router_list(record.get("locations"))
    compact["targets_outside_cwd"] = _compact_router_list(record.get("targets_outside_cwd"))
    compact["options"] = _compact_router_options(record.get("options"))
    return compact


def default_permission_policy(tool_call: Any, options: list[Any], cwd: str | None) -> str:
    """Scope-aware default permission policy (controller-as-auto-mode router).

    Auto-allow only bounded in-worktree writes and read-safe/no-side-effect kinds.
    Escalate shell/network side effects (execute/fetch), unknown/future kinds, and
    writes whose targets cannot be proven in-worktree. This is a fail-closed
    allowlist:
      - any tool target NOT provably inside cwd          -> escalate
      - fetch / execute                                 -> escalate
      - edit/delete/move with in-cwd locations          -> allow
      - edit/delete/move with NO locations              -> escalate
      - "", read, search, think                         -> allow
      - other / switch_mode / unknown                   -> escalate

    Returns PERMISSION_ALLOW / PERMISSION_ESCALATE (a custom policy may also
    return PERMISSION_DENY). Replaceable per-dispatch via
    GoalflightClient(permission_policy=...) so the orchestrator can fold in chunk
    SCOPE/FORBIDDEN and re-dispatch decisions.

    NOTE (deliberate): a kindless request with no locations (kind == "") is
    AUTO-ALLOWED -- this is the shape of an in-workspace MCP elicitation (e.g.
    context-mode ctx_index 'Approve Index Content'), auto-allowed so the worker
    does not wedge. The residual risk (a misbehaving / non-codex adapter sending
    a state-changing action with NO kind AND NO locations would also auto-allow;
    codex-acp never does -- its edits carry kind+locations) is accepted and
    bounded by (a) a custom permission_policy for security-strict deployments and
    (b) the worker's OS sandbox. When OS sandbox is enabled, use
    permission_policy_for_dispatch() instead — it auto-allows in-worktree execute/
    fetch because sandbox-exec is the backstop. To fail closed on kindless, supply
    a policy that escalates when kind == "".
    """
    if _targets_outside_cwd(tool_call, cwd):
        return PERMISSION_ESCALATE
    kind = str(_tc_get(tool_call, "kind") or "")
    locations = _tool_call_locations(tool_call)
    if kind in {"fetch", "execute"}:
        return PERMISSION_ESCALATE
    if kind in _WRITE_KINDS:
        return PERMISSION_ESCALATE if not locations else PERMISSION_ALLOW
    if kind in _READ_SAFE_KINDS:
        return PERMISSION_ALLOW
    return PERMISSION_ESCALATE


def permission_policy_for_dispatch(
    os_sandbox: str,
    *,
    base: Callable[[Any, list[Any], str | None], str] | None = None,
) -> Callable[[Any, list[Any], str | None], str]:
    """Permission router for a dispatch, keyed on OS sandbox posture.

    Without OS sandbox, shell/network side effects (execute/fetch) escalate to the
    orchestrator. With sandbox-exec wrapping the worker subprocess, in-worktree
    execute and fetch may auto-allow because the OS fence is the backstop.
    """
    base_policy = base or default_permission_policy
    sandbox_on = canonical_os_sandbox(os_sandbox) != OS_SANDBOX_OFF

    def policy(tool_call: Any, options: list[Any], cwd: str | None) -> str:
        if sandbox_on:
            if _targets_outside_cwd(tool_call, cwd):
                return PERMISSION_ESCALATE
            kind = str(_tc_get(tool_call, "kind") or "")
            if kind in {"fetch", "execute"}:
                return PERMISSION_ALLOW
        return base_policy(tool_call, options, cwd)

    return policy


class GoalflightClient(ClientBase):  # type: ignore[misc, valid-type]
    def __init__(
        self,
        *,
        activity: AcpLivenessActivity | None = None,
        auto_allow_tools: bool = True,
        turn_queue: asyncio.Queue[dict[str, Any]] | None = None,
        cwd: str | None = None,
        permission_policy: Callable[[Any, list[Any], str | None], str] | None = None,
        permission_mode: str = PERMISSION_MODE_AUTO,
        permission_dir: str | os.PathLike[str] | None = None,
        permission_inline_timeout_s: float | None = None,
        permission_user_timeout_s: float | None = None,
    ) -> None:
        self.activity = activity or AcpLivenessActivity()
        self.auto_allow_tools = auto_allow_tools
        self.turn_queue = turn_queue
        self.typed_updates: list[dict[str, Any]] = []
        # Permission router: cwd defines the worktree boundary; permission_policy
        # is the orchestrator's decision function (default = scope-aware). Escalated
        # requests are recorded here for the runner to surface to the user.
        # A plain list is safe (no lock): request_permission (the appender) and
        # run_prompt (the reader/clearer) both run as coroutines on the SAME
        # asyncio event loop -- the acp SDK dispatches requests via asyncio tasks,
        # not a worker thread -- so append/list/clear never interleave mid-call.
        self.cwd = cwd
        self.permission_policy = permission_policy
        self.permission_escalations: list[dict[str, Any]] = []
        # Requests the orchestrator auto-declined because it did not answer the
        # inline hold in time (or the IPC failed). Informational only -- the
        # worker was given a deny and CONTINUED; this does NOT trigger re-dispatch.
        self.permission_auto_declined: list[dict[str, Any]] = []
        # Per-turn audit trail for the auto permission router. Live push gates
        # need to prove the router allowed bounded in-cwd writes and escalated
        # boundary crossings; permission_escalations alone only records the
        # escalation half.
        self.permission_router_decisions: list[dict[str, Any]] = []
        # A worker-marker USER-CONFIRM permanently closes every non-read
        # permission gate on this ACP connection. The marker cannot name an ACP
        # tool call, kind, or canonical target, so even a correlated yes records
        # consent without authorizing a later request. Safe reads and thinking
        # may continue; inline permission mode or a new explicitly authorized
        # dispatch is the non-read path.
        self.user_confirm_guard = "none"
        self._user_confirm_marker_buffer = ""
        self._user_confirm_typed_updates_start = 0
        # Escalation TRANSPORT. "auto" (default): an escalated request is answered
        # with a cancel immediately and surfaced via permission_escalations. The
        # unattended runner routes that question while preserving the turn; legacy
        # direct run_prompt callers may still cancel the turn. "inline": HOLD the request open, publish it
        # via file IPC (goalflight_acp_permits), poll for the orchestrator's decision,
        # and return the real outcome IN PLACE -- it never re-dispatches. Two-phase
        # awake-time timeout: orchestrator window (permission_inline_timeout_s) then,
        # on an orchestrator ack, user window (permission_user_timeout_s); each expiry
        # AUTO-DECLINES (deny + the worker continues, recorded in
        # permission_auto_declined). Inline requires the router
        # (auto_allow_tools=True); with auto_allow_tools=False every request is
        # denied before the router runs.
        self.permission_mode = (
            permission_mode if permission_mode in _PERMISSION_MODES else PERMISSION_MODE_AUTO
        )
        self.permission_dir = (
            permits.permission_dir(permission_dir)
            if self.permission_mode == PERMISSION_MODE_INLINE
            else None
        )
        if permission_inline_timeout_s is None:
            self.permission_inline_timeout_s = DEFAULT_INLINE_PERMISSION_TIMEOUT_S
        else:
            try:
                inline_timeout = float(permission_inline_timeout_s)
            except (TypeError, ValueError):
                log.warning(
                    "invalid inline permission timeout %r; using default %.0fs",
                    permission_inline_timeout_s,
                    DEFAULT_INLINE_PERMISSION_TIMEOUT_S,
                )
                inline_timeout = DEFAULT_INLINE_PERMISSION_TIMEOUT_S
            if not math.isfinite(inline_timeout) or inline_timeout <= 0:
                log.warning(
                    "invalid inline permission timeout %r; using default %.0fs",
                    permission_inline_timeout_s,
                    DEFAULT_INLINE_PERMISSION_TIMEOUT_S,
                )
                inline_timeout = DEFAULT_INLINE_PERMISSION_TIMEOUT_S
            self.permission_inline_timeout_s = inline_timeout
        if permission_user_timeout_s is None:
            self.permission_user_timeout_s = DEFAULT_USER_PERMISSION_TIMEOUT_S
        else:
            try:
                user_timeout = float(permission_user_timeout_s)
            except (TypeError, ValueError):
                log.warning(
                    "invalid user permission timeout %r; using default %.0fs",
                    permission_user_timeout_s,
                    DEFAULT_USER_PERMISSION_TIMEOUT_S,
                )
                user_timeout = DEFAULT_USER_PERMISSION_TIMEOUT_S
            if not math.isfinite(user_timeout) or user_timeout <= 0:
                log.warning(
                    "invalid user permission timeout %r; using default %.0fs",
                    permission_user_timeout_s,
                    DEFAULT_USER_PERMISSION_TIMEOUT_S,
                )
                user_timeout = DEFAULT_USER_PERMISSION_TIMEOUT_S
            self.permission_user_timeout_s = user_timeout
        self.permission_inline_poll_s = INLINE_PERMISSION_POLL_S

    def set_turn_queue(self, queue: asyncio.Queue[dict[str, Any]] | None) -> None:
        self.turn_queue = queue
        if queue is not None:
            self._user_confirm_marker_buffer = ""
            self._user_confirm_typed_updates_start = len(self.typed_updates)

    def set_user_confirm_guard(self, state: str) -> None:
        next_state = state if state in {"none", "pending", "denied"} else "pending"
        if self.user_confirm_guard == "denied":
            return
        if self.user_confirm_guard == "pending" and next_state == "none":
            return
        self.user_confirm_guard = next_state

    def _append_permission_router_decision(self, record: dict[str, Any]) -> None:
        self.permission_router_decisions.append(_compact_router_record(record))
        overflow = len(self.permission_router_decisions) - MAX_PERMISSION_ROUTER_DECISIONS
        if overflow > 0:
            del self.permission_router_decisions[:overflow]

    def observe_stream_event(self, event: Any) -> None:
        if StreamDirection is not None and event.direction != StreamDirection.INCOMING:
            return
        message = dict(event.message)
        params = message.get("params") or {}
        update = params.get("update") or {}
        update_kind = update.get("sessionUpdate") or update.get("session_update")
        content = update.get("content") or {}
        if update_kind == "agent_message_chunk" and isinstance(content, dict):
            # Keep the current turn's complete text for a permission-boundary
            # check. Do not activate the guard from raw regex here: chunks may
            # contain fenced examples or split a marker across updates.
            self._user_confirm_marker_buffer += str(content.get("text") or "")
        kind = self.activity.note_message(message)
        if self.turn_queue is not None:
            self.turn_queue.put_nowait({"source": "observer", "kind": kind, "message": message})

    @staticmethod
    def _select_allow_option(options: list[Any]) -> str | None:
        """Pick the option id to auto-grant, or None if none is grantable.

        Prefer the least-privilege ALLOW (allow_once > allow_always), then ANY
        explicit allow_* kind (covers future allow_* kinds), in offered order.
        NEVER auto-select a ``reject_*`` option: real adapters send e.g.
        codex-acp's ``[allow_once 'approved', reject_once 'abort']`` (no
        allow_always), and a worker may offer them reject-first -- the old
        ``options[0]`` fallback would then turn an auto-allow into an auto-DENY.
        Returns None when only reject options exist; the caller then cancels
        cleanly (still a definitive answer, so the worker never wedges).
        """
        opts = list(options or [])
        for pref in ("allow_once", "allow_always"):
            for opt in opts:
                if _tc_get(opt, "kind") == pref:
                    option_id = _tc_get(opt, "option_id", "optionId")
                    if option_id:
                        return option_id
        for opt in opts:
            kind = _tc_get(opt, "kind")
            option_id = _tc_get(opt, "option_id", "optionId")
            # Fail closed: only an explicit allow_* kind may be auto-granted (this
            # catches any future allow_* beyond allow_always/allow_once). A
            # kindless or unknown kind -- cancel / defer / deny_once / ... -- must
            # NOT be treated as allow-like, or an auto-allow could approve a deny
            # variant. Those fall through to a clean DeniedOutcome(cancelled).
            if option_id and kind is not None and str(kind).startswith("allow_"):
                return option_id
        return None

    async def request_permission(self, options: list[Any], session_id: str, tool_call: Any, **kwargs: Any) -> Any:
        tool_id = _tc_get(tool_call, "tool_call_id", "toolCallId", "id")
        if self.user_confirm_guard == "none":
            recent_text = self._user_confirm_marker_buffer
            if not recent_text:
                for event in self.typed_updates[self._user_confirm_typed_updates_start :]:
                    update = ((event.get("params") or {}).get("update") or {})
                    if (
                        update.get("sessionUpdate") or update.get("session_update")
                    ) != "agent_message_chunk":
                        continue
                    content = update.get("content") or {}
                    if isinstance(content, dict):
                        recent_text += str(content.get("text") or "")
            if _has_actionable_user_confirm_marker(recent_text):
                self.user_confirm_guard = "pending"
        # Always clear pending-permission liveness tracking: we ARE answering the
        # request, on every path below (grant OR deny).
        self.activity.resolve_permission(str(tool_id) if tool_id else None)
        if not self.auto_allow_tools:
            # Deny cleanly rather than raising method_not_found. method_not_found
            # advertises "this client has no permission method at all", and some
            # adapters (the 0.3.0-era codex-acp) then HANG on the unanswered gate
            # -- the "every worker hangs on its first tool call" regression. A
            # DeniedOutcome is a definitive answer: the worker cancels the gated
            # call and proceeds/fails instead of wedging. auto_allow_tools=False
            # means "do not auto-grant", which is exactly a deny.
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        # Controller-as-auto-mode router: decide allow / deny / escalate. The
        # decision must ALWAYS resolve the (synchronous) request promptly so the
        # worker never wedges on the permission channel -- escalation answers with
        # a cancel and is surfaced to the user out-of-band. The unattended runner
        # may keep unrelated work alive, but never holds or retroactively approves
        # this already-denied request.
        policy = self.permission_policy or default_permission_policy
        title = _tc_get(tool_call, "title") or "?"
        base_record = {
            "key": permits.make_key(session_id, str(tool_id) if tool_id else None),
            "tool_call_id": str(tool_id) if tool_id else None,
            "session_id": session_id,
            "title": title,
            "kind": _tc_get(tool_call, "kind"),
            "cwd": self.cwd,
            "locations": _tool_call_locations(tool_call),
            "targets_outside_cwd": _targets_outside_cwd(tool_call, self.cwd),
            "options": [
                {"kind": _tc_get(o, "kind"), "option_id": _tc_get(o, "option_id", "optionId")}
                for o in (options or [])
            ],
        }
        kind = str(base_record.get("kind") or "")
        if (
            self.user_confirm_guard in {"pending", "denied"}
            and kind not in _USER_CONFIRM_READ_SAFE_KINDS
        ):
            record = dict(base_record)
            record.update(
                {
                    "decision": PERMISSION_DENY,
                    "reason": f"user_confirm_{self.user_confirm_guard}",
                }
            )
            self._append_permission_router_decision(record)
            log.info("deny permission while USER-CONFIRM is %s: %s", self.user_confirm_guard, title)
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        try:
            decision = policy(tool_call, options, self.cwd)
        except Exception:
            log.exception("permission policy raised for %s; escalating", title)
            decision = PERMISSION_ESCALATE
        if decision == PERMISSION_ALLOW:
            chosen_id = self._select_allow_option(options)
            if chosen_id:
                record = dict(base_record)
                record.update({"decision": PERMISSION_ALLOW, "option_id": chosen_id})
                self._append_permission_router_decision(record)
                log.info("auto-allow permission (in scope): %s -> optionId=%s", title, chosen_id)
                return RequestPermissionResponse(
                    outcome=AllowedOutcome(outcome="selected", option_id=chosen_id)
                )
            record = dict(base_record)
            record.update({"decision": PERMISSION_DENY, "reason": "no_allow_option"})
            self._append_permission_router_decision(record)
            log.warning("permission allow but no allow option offered (%s); cancelling", title)
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        if decision == PERMISSION_ESCALATE:
            record = dict(base_record)
            record["decision"] = PERMISSION_ESCALATE
            self._append_permission_router_decision(record)
            if self.permission_mode == PERMISSION_MODE_INLINE:
                # HOLD the request open and authorize it IN PLACE via the orchestrator
                # (file IPC). Returns a definitive outcome on EVERY normal path -- a
                # decision (allow/deny) OR an auto-decline-deny on timeout/IPC-error
                # (the worker then continues; never re-dispatches). Returns None ONLY
                # when inline is unconfigured (no permission_dir); that lone case
                # falls through to the auto escalate path below.
                outcome = await self._await_inline_decision(record, options, tool_id, session_id)
                if outcome is not None:
                    return outcome
                log.info("inline mode has no permission_dir; escalating instead: %s", title)
            self.permission_escalations.append(record)
            # Wake run_prompt immediately so it surfaces the escalation now rather
            # than on its next ~1s poll. The event carries no "message"; the loop
            # treats it as a no-op and re-checks escalations at the top. (Same
            # event loop as this handler, so this is ordered after the append.)
            if self.turn_queue is not None:
                with contextlib.suppress(Exception):
                    self.turn_queue.put_nowait({"source": "permission_escalation"})
            log.info("escalate permission to controller/user: %s", title)
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        # PERMISSION_DENY (a custom policy rejecting a hardcoded-dangerous op).
        record = dict(base_record)
        record["decision"] = PERMISSION_DENY
        self._append_permission_router_decision(record)
        log.info("deny permission (policy): %s", title)
        return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))

    def _outcome_from_decision(self, decision: dict[str, Any], options: list[Any]) -> Any:
        """Map an orchestrator decision file to an ACP outcome. An ``allow`` honors
        the named option_id ONLY if it is an allow option. A missing id falls back
        to the safe allow selector; a reject/unknown id fails closed."""
        if decision.get("decision") == permits.DECISION_ALLOW:
            offered = set()
            for option in (options or []):
                kind = _tc_get(option, "kind")
                option_id = _tc_get(option, "option_id", "optionId")
                if isinstance(kind, str) and kind.startswith("allow_") and option_id:
                    offered.add(option_id)
            chosen = decision.get("option_id")
            if chosen and chosen in offered:
                return RequestPermissionResponse(
                    outcome=AllowedOutcome(outcome="selected", option_id=chosen)
                )
            if not chosen:
                chosen = self._select_allow_option(options)
                if chosen:
                    return RequestPermissionResponse(
                        outcome=AllowedOutcome(outcome="selected", option_id=chosen)
                    )
        return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))

    async def _await_inline_decision(
        self, record: dict[str, Any], options: list[Any], tool_id: Any, session_id: str
    ) -> Any | None:
        """Hold the ACP permission open across two awake-time phases: a short
        orchestrator ACK window, then a longer post-ACK user-decision window.
        Returns an ACP outcome on a decision, or a deny on timeout / IPC error.
        The held permission is registered with the liveness activity so the
        heartbeat treats the pause as healthy, not as a wedge."""
        directory = self.permission_dir
        if directory is None:
            return None
        key = record["key"]
        hold_id = str(tool_id) if tool_id else key
        ack_deadline = active_monotonic() + self.permission_inline_timeout_s
        self.activity.hold_inline_permission(hold_id, ack_deadline)
        acked = False
        deadline = ack_deadline
        try:
            # Opportunistic cruft removal (one cheap listing): reap orphan files
            # from crashes or the timeout/late-write race. Never touches a live
            # round-trip (only files older than DEFAULT_SWEEP_AGE_S). Losing
            # this best-effort write gives up only stale-file cleanup.
            with contextlib.suppress(Exception):
                permits.sweep(directory)
            permits.write_request(directory, record)
            # Nudge any in-process relay that watches the turn queue; harmless to
            # an orchestrator that polls the directory instead.
            if self.turn_queue is not None:
                with contextlib.suppress(Exception):
                    self.turn_queue.put_nowait(
                        {"source": "permission_inline_request", "key": key}
                    )
            while True:
                got = permits.read_decision(directory, key)
                if got is not None:
                    return self._outcome_from_decision(got, options)
                if not acked and permits.read_ack(directory, key):
                    # An ack noticed up to one poll interval after the orchestrator deadline still
                    # extends -- intentional: an orchestrator that acked at the edge IS alive, so honor
                    # it rather than auto-decline a live orchestrator on a sub-second timing race.
                    acked = True
                    deadline = active_monotonic() + self.permission_user_timeout_s
                    self.activity.extend_inline_hold(hold_id, deadline)
                    log.info(
                        "inline permission ACKed by orchestrator; extending to "
                        "user-decision window (%.0fs awake): %s",
                        self.permission_user_timeout_s,
                        record.get("title"),
                    )
                if active_monotonic() >= deadline:
                    got = permits.read_decision(directory, key)
                    if got is not None:
                        return self._outcome_from_decision(got, options)
                    reason = "user_timeout" if acked else "controller_timeout"
                    self.permission_auto_declined.append({
                        "key": record.get("key"),
                        "tool_call_id": record.get("tool_call_id"),
                        "title": record.get("title"),
                        "kind": record.get("kind"),
                        "reason": reason,
                        "timeout_s": (self.permission_user_timeout_s if acked
                                      else self.permission_inline_timeout_s),
                    })
                    log.warning(
                        "inline permission auto-declined (%s) after %.0fs awake-time; "
                        "worker continues without the tool: %s",
                        reason,
                        (self.permission_user_timeout_s if acked else self.permission_inline_timeout_s),
                        record.get("title"),
                    )
                    return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
                await asyncio.sleep(self.permission_inline_poll_s)
        except asyncio.CancelledError:
            # The handler was cancelled mid-hold (event-loop / connection teardown).
            # request_permission is a SYNCHRONOUS gate for the worker: if we
            # propagate without answering, a still-alive worker is left waiting on
            # the permission and wedges. Answer with a definitive deny (a returned
            # value here suppresses the cancellation, which is correct for an RPC
            # handler that must always reply) so the worker can never hang. The
            # finally below still releases the hold and clears the IPC files.
            log.info("inline permission cancelled; denying so the worker stays answerable")
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        except Exception:
            # A request file that cannot be published is deliberately denied.
            # Losing this write gives up the tool invocation, not an unresolved
            # permission; the exception log and auto-decline record stay visible.
            log.exception("inline permission IPC failed (%s); auto-declining so the worker continues", record.get("title"))
            self.permission_auto_declined.append({
                "key": record.get("key"),
                "tool_call_id": record.get("tool_call_id"),
                "title": record.get("title"),
                "kind": record.get("kind"),
                "reason": "ipc_error",
                "timeout_s": self.permission_inline_timeout_s,
            })
            return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))
        finally:
            self.activity.release_inline_permission(hold_id)
            # The permission already has a definitive allow/deny outcome.
            # Losing this best-effort cleanup leaves only sweepable IPC cruft.
            with contextlib.suppress(Exception):
                permits.clear(directory, key)

    async def session_update(self, session_id: str, update: Any, **kwargs: Any) -> None:
        update_dict = update.model_dump(
            mode="json",
            by_alias=True,
            exclude_none=True,
            exclude_unset=True,
        )
        event = {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": session_id, "update": update_dict},
        }
        self.typed_updates.append(event)

    async def write_text_file(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("fs/write_text_file")

    async def read_text_file(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("fs/read_text_file")

    async def create_terminal(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("terminal/create")

    async def terminal_output(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("terminal/output")

    async def release_terminal(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("terminal/release")

    async def wait_for_terminal_exit(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("terminal/wait_for_exit")

    async def kill_terminal(self, *args: Any, **kwargs: Any) -> None:
        raise RequestError.method_not_found("terminal/kill")

    async def ext_method(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        return {}

    async def ext_notification(self, method: str, params: dict[str, Any]) -> None:
        return None


async def _terminate_tracked_process(
    proc: asyncio.subprocess.Process,
    *,
    pgid: int,
    started_identity: dict[str, Any] | None,
    reap_timeout_s: float,
) -> AcpTerminationResult:
    """Signal one tracked scope and return bounded whole-group evidence."""
    outcome_reason = "already_exited"
    reap_timed_out = False
    if proc.returncode is None:
        live_identity = goalflight_ledger.process_identity(proc.pid)
        matched, reason = goalflight_ledger.compare_fine_process_identities(
            proc.pid, started_identity, live_identity
        )
        if not matched:
            log.warning(
                "kill skipped: pid=%d identity changed reason=%s live=%r recorded=%r",
                proc.pid,
                reason,
                _identity_token(live_identity),
                _identity_token(started_identity),
            )
            outcome_reason = reason
        else:
            signal_sent = False
            try:
                hard_signal = getattr(signal, "SIGKILL", signal.SIGTERM)
                signal_sent = goalflight_compat.kill_pid(
                    proc.pid,
                    hard_signal,
                    pgid=pgid,
                    process_group=True,
                    fallback_to_pid=False,
                )
            except (ProcessLookupError, PermissionError, OSError):
                signal_sent = False
            if not signal_sent:
                retry_identity = goalflight_ledger.process_identity(proc.pid)
                retry_ok, retry_reason = (
                    goalflight_ledger.compare_fine_process_identities(
                        proc.pid,
                        started_identity,
                        retry_identity,
                    )
                )
                if not retry_ok:
                    log.warning(
                        "kill fallback skipped: pid=%d identity changed "
                        "reason=%s live=%r recorded=%r",
                        proc.pid,
                        retry_reason,
                        _identity_token(retry_identity),
                        _identity_token(started_identity),
                    )
                    outcome_reason = retry_reason
                else:
                    try:
                        proc.kill()
                        signal_sent = True
                    except ProcessLookupError:
                        outcome_reason = "fallback_process_gone"
                    except (PermissionError, OSError):
                        outcome_reason = "fallback_signal_failed"
            if signal_sent:
                reaped = await bounded_process_reap(
                    proc,
                    timeout_s=reap_timeout_s,
                )
                reap_timed_out = not reaped
                outcome_reason = (
                    "hard_signal_reaped" if reaped else "hard_signal_reap_deadline"
                )
    return termination_result_for_process(
        pid=proc.pid,
        pgid=pgid,
        reason=outcome_reason,
        reap_timed_out=reap_timed_out,
    )


@dataclass
class GoalflightAcpConnection:
    agent: str
    session_id: str
    proc: asyncio.subprocess.Process
    conn: Any
    client: GoalflightClient
    guarded_reader: GuardedStreamReader
    verified_pgid: int
    verbose: bool = False
    auto_allow_tools: bool = True
    context_mode: bool = True
    os_sandbox: str = OS_SANDBOX_OFF
    os_sandbox_metadata: dict[str, Any] | None = None
    acp_session_id: str | None = None
    cwd: str | None = None
    pass_fds: tuple[int, ...] = ()
    lock_holder: str | None = None
    lock_holder_warning: str | None = None
    engine_pid: int | None = None
    reusable: bool = True
    last_active: float = field(default_factory=time.time)
    session_reset: bool = False
    _started_identity: dict[str, Any] | None = None
    _credential_env: dict[str, str] | None = None
    _stderr_task: asyncio.Task | None = None
    _registered: bool = False
    # Set when the runner intentionally DETACHES this worker on a non-destructive
    # stall (D2): the pidfile entry is then marked detached so cleanup_ghosts will
    # NOT reap the still-running worker after the orchestrator exits.
    _detached: bool = False

    def __post_init__(self) -> None:
        self._started_identity = goalflight_ledger.process_identity(self.proc.pid)
        _register_connection(self)
        self._registered = True
        if self.proc.stderr is not None:
            self._stderr_task = asyncio.create_task(self._drain_stderr())

    @property
    def alive(self) -> bool:
        return self.proc.returncode is None

    async def _drain_stderr(self) -> None:
        if self.proc.stderr is None:
            return
        try:
            while True:
                chunk = await self.proc.stderr.read(STDERR_DRAIN_CHUNK_BYTES)
                if not chunk:
                    break
                if self.verbose:
                    log.debug("acp_stderr: %s", chunk.decode(errors="replace").rstrip()[:300])
                # Yield each chunk (grok D3 P2): under a stderr flood the verbose-log
                # path could otherwise starve other tasks on this loop; the read()
                # already suspends, this guarantees fairness.
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def initialize(self, timeout: float = 60.0) -> Any:
        require_acp_sdk()
        try:
            return await asyncio.wait_for(
                self.conn.initialize(
                    protocol_version=PROTOCOL_VERSION,
                    client_capabilities=ClientCapabilities(),
                    client_info=Implementation(name="goal-flight", version=_VERSION),
                ),
                timeout=timeout,
            )
        except asyncio.TimeoutError as e:
            raise AcpError(
                f"initialize: no response within {timeout:.0f}s -- worker likely wedged in handshake"
            ) from e
        except Exception as e:
            raise AcpError(f"initialize failed: {e}") from e

    async def new_session(self, cwd: str, timeout: float = 60.0) -> str:
        require_acp_sdk()
        self._recheck_grok_binding(cwd)
        self.cwd = cwd
        try:
            response = await asyncio.wait_for(
                self.conn.new_session(cwd=cwd, mcp_servers=[]),
                timeout=timeout,
            )
        except asyncio.TimeoutError as e:
            raise AcpError(
                f"session/new: no response within {timeout:.0f}s -- worker likely wedged in handshake"
            ) from e
        except Exception as e:
            raise AcpError(f"session/new failed: {e}") from e
        self.acp_session_id = response.session_id
        return self.acp_session_id

    async def load_session(
        self, session_id: str, cwd: str, timeout: float = 60.0
    ) -> str:
        """Resume an existing ACP session. Reuses the recorded id; never forks."""
        require_acp_sdk()
        self._recheck_grok_binding(cwd)
        self.cwd = cwd
        loader = getattr(self.conn, "load_session", None)
        if loader is None:
            raise AcpError(
                "ACP SDK has no load_session; cannot resume this ACP dispatch"
            )
        try:
            response = await asyncio.wait_for(
                loader(session_id=session_id, cwd=cwd, mcp_servers=[]),
                timeout=timeout,
            )
        except asyncio.TimeoutError as e:
            raise AcpError(
                f"session/load: no response within {timeout:.0f}s -- worker likely wedged in handshake"
            ) from e
        except AcpError:
            raise
        except Exception as e:
            raise AcpError(f"session/load failed: {e}") from e
        loaded = getattr(response, "session_id", None) or session_id
        self.acp_session_id = loaded
        return self.acp_session_id

    def _recheck_grok_binding(self, cwd: str) -> None:
        try:
            import goalflight_dispatch

            goalflight_dispatch.bind_grok_worker_credentials(
                self._credential_env or {}, cwd=cwd, agent_label=self.agent
            )
        except Exception as exc:
            raise AcpError(
                f"ACP session cwd credential admission refused: {exc}"
            ) from exc

    async def session_new(self, cwd: str, timeout: float = 60.0) -> str:
        return await self.new_session(cwd, timeout=timeout)

    async def set_session_model(self, model: str, timeout: float = 60.0) -> Any:
        require_acp_sdk()
        if not self.acp_session_id:
            raise AcpError("set_session_model called before new_session")
        try:
            return await asyncio.wait_for(
                self.conn.set_session_model(model_id=model, session_id=self.acp_session_id),
                timeout=timeout,
            )
        except asyncio.TimeoutError as e:
            raise AcpError(
                f"session/set_model: no response within {timeout:.0f}s -- worker likely wedged in handshake"
            ) from e
        except Exception as e:
            raise AcpError(f"session/set_model failed: {e}") from e

    async def prompt(self, text: str) -> Any:
        require_acp_sdk()
        if not self.acp_session_id:
            raise AcpError("prompt called before new_session")
        self.client.activity.begin_turn(active_monotonic())
        try:
            response = await self.conn.prompt(session_id=self.acp_session_id, prompt=[text_block(text)])
        except asyncio.CancelledError:
            self.client.activity.finish_turn("cancelled", active_monotonic())
            raise
        except Exception:
            self.client.activity.finish_turn("error", active_monotonic())
            raise
        self.client.activity.finish_turn(getattr(response, "stop_reason", None), active_monotonic())
        return response

    async def cancel(self, session_id: str | None = None) -> None:
        if not self.acp_session_id and not session_id:
            return
        await self.conn.cancel(session_id=session_id or self.acp_session_id)

    async def close_gracefully(
        self,
        soft_timeout: float = 2.0,
        *,
        reap_timeout_s: float = DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S,
    ) -> AcpTerminationResult:
        if self.alive and self.acp_session_id is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.conn.close_session(self.acp_session_id), timeout=soft_timeout)
        try:
            if self.proc.stdin and not self.proc.stdin.is_closing():
                self.proc.stdin.close()
        except Exception:
            pass
        if self.alive:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.proc.wait(), timeout=soft_timeout)
        return await self.kill(reap_timeout_s=reap_timeout_s)

    async def kill(
        self,
        *,
        reap_timeout_s: float = DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S,
    ) -> AcpTerminationResult:
        """Signal safely, reap under a deadline, and prove whole-group death.

        Unconfirmed is a first-class result: the connection remains registered
        and capacity callers must retain its lease. Leader ``returncode`` alone
        never proves descendants are gone.
        """
        outcome = await _terminate_tracked_process(
            self.proc,
            pgid=self.verified_pgid,
            started_identity=self._started_identity,
            reap_timeout_s=reap_timeout_s,
        )
        if not outcome.confirmed:
            log.warning(
                "kill unconfirmed: pid=%d pgid=%d scope_alive=%r reason=%s",
                outcome.pid,
                outcome.pgid,
                outcome.scope_alive,
                outcome.reason,
            )
            return outcome
        if self._registered:
            with contextlib.suppress(Exception):
                _unregister_connection(self)
            self._registered = False
        current = asyncio.current_task()
        if self._stderr_task and self._stderr_task is not current and not self._stderr_task.done():
            self._stderr_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._stderr_task
        with contextlib.suppress(Exception):
            await self.conn.close()
        return outcome

    async def __aenter__(self) -> "GoalflightAcpConnection":
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.close_gracefully()

    async def ping(self, timeout: float = 5.0) -> bool:
        if not self.alive:
            return False
        try:
            await asyncio.wait_for(self.conn.ext_method("ping", {}), timeout=timeout)
            return True
        except Exception:
            return self.alive


# codex-acp routes MCP-server elicitation (request_user_input) into a hang
# UNLESS told to surface it through the ACP permission channel. Without this flag
# an MCP tool that elicits -- e.g. context-mode's ctx_index -- wedges the worker
# on its first tool call: codex-acp neither forwards the elicitation over ACP
# (even when the client advertises ClientCapabilities.elicitation) nor rejects it
# the way `codex exec` does ("request_user_input is not supported in exec mode");
# the tool_call stays in_progress at ~0% CPU forever (reproduced + bisected
# 2026-05-21). With the flag the elicitation arrives as a session/request_permission
# (title "Approve <tool>", standard allow_*/reject_* options) that
# GoalflightClient.request_permission auto-allows, so the tool completes.
_ELICIT_KEY = "features.tool_call_mcp_elicitation"
_CTX_ENABLED_KEY = "mcp_servers.context-mode.enabled"
# Back-compat: the only flag injected before the context-mode toggle existed.
CODEX_ACP_ELICITATION_ARGS = ["-c", f"{_ELICIT_KEY}=true"]


def _strip_c_key(acp_args: list[str], key: str) -> list[str]:
    """Drop any `-c <key>=...` pair (codex's two-token form) from acp_args so our
    injected value is the ONLY one for that key -- order-independent and not
    defeatable by a stray/conflicting caller arg."""
    out: list[str] = []
    i, n = 0, len(acp_args)
    while i < n:
        if (
            acp_args[i] == "-c"
            and i + 1 < n
            and str(acp_args[i + 1]).split("=", 1)[0].strip() == key
        ):
            i += 2
            continue
        out.append(acp_args[i])
        i += 1
    return out


def ensure_codex_acp_args(command: str, acp_args: list[str], *, context_mode: bool = True) -> list[str]:
    """Guarantee codex-acp's MCP posture at the SINGLE spawn boundary, for every
    caller (runner agent_command, AcpProcessPool config, custom launcher). No-op
    for any other adapter.

    context_mode=True (default): route MCP-server elicitation through the ACP
    permission channel (features.tool_call_mcp_elicitation=true) so an eliciting
    tool surfaces as an answerable permission instead of wedging the worker.
    context_mode=False: disable the context-mode MCP server for THIS worker
    (mcp_servers.context-mode.enabled=false) -- no MCP elicitation surface at all.
    The orchestrator chooses per dispatch (goalflight_acp_run --context-mode).

    The chosen flag is appended LAST after stripping any caller value for the same
    key, so a conflicting/stray caller arg can't defeat the guarantee.
    """
    if os.path.basename(str(command)) != "codex-acp":
        return acp_args
    # Strip BOTH related keys first so a caller's OPPOSITE-posture arg can't
    # survive (e.g. a stray enabled=false in context_mode=True), then append the
    # single flag for the chosen posture last (last-wins + conflict-free).
    stripped = _strip_c_key(_strip_c_key(acp_args, _ELICIT_KEY), _CTX_ENABLED_KEY)
    if context_mode:
        return [*stripped, "-c", f"{_ELICIT_KEY}=true"]
    return [*stripped, "-c", f"{_CTX_ENABLED_KEY}=false"]


# Back-compat alias (pre-toggle name); thin wrapper over ensure_codex_acp_args.
def ensure_codex_acp_elicitation(command: str, acp_args: list[str]) -> list[str]:
    return ensure_codex_acp_args(command, acp_args, context_mode=True)


def _validated_pass_fds(pass_fds: tuple[int, ...] | list[int] | None) -> tuple[int, ...]:
    """Validate and de-duplicate descriptors before handing them to asyncio."""

    fds: list[int] = []
    seen: set[int] = set()
    for raw_fd in pass_fds or ():
        try:
            fd = int(raw_fd)
            os.fstat(fd)
        except (TypeError, ValueError, OSError) as exc:
            raise AcpError(f"invalid inherited lock fd: {raw_fd!r}") from exc
        if fd not in seen:
            fds.append(fd)
            seen.add(fd)
    return tuple(fds)


async def _raise_after_failed_spawn_cleanup(
    proc: asyncio.subprocess.Process,
    *,
    pgid: int,
    message: str,
    force_unconfirmed: bool = False,
    started_identity: dict[str, Any] | None = None,
    reap_timeout_s: float = DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S,
) -> None:
    """Kill a rejected spawn without ever blocking or hiding a live scope."""
    signal_failed = False
    try:
        proc.kill()
    except ProcessLookupError:
        pass
    except (PermissionError, OSError):
        signal_failed = True
    reap_task = asyncio.create_task(
        bounded_process_reap(proc, timeout_s=reap_timeout_s)
    )
    cancellation_seen = False
    while True:
        try:
            reaped = await asyncio.shield(reap_task)
            break
        except asyncio.CancelledError:
            # A cancellation request cannot erase ownership between spawn and
            # the group probe. The reap task has its own deadline; finish it,
            # derive three-state evidence, then re-propagate cancellation only
            # if the full group is confirmed gone.
            cancellation_seen = True
            current = asyncio.current_task()
            if current is not None and hasattr(current, "uncancel"):
                current.uncancel()
    result = termination_result_for_process(
        pid=proc.pid,
        pgid=pgid,
        reason=(
            "spawn_cleanup_signal_failed"
            if signal_failed
            else "spawn_cleanup"
        ),
        reap_timed_out=not reaped,
    )
    if result.confirmed:
        # GoalflightAcpConnection.__post_init__ registers before starting its
        # stderr task. If a later constructor step raises, confirmed cleanup
        # must remove only that exact partial handle from the live registry.
        with _registry_lock:
            tracked = _live_connections.get(proc.pid)
            if tracked is not None and tracked.proc is proc:
                _live_connections.pop(proc.pid, None)
                _write_through_pidfile_locked()
    if force_unconfirmed or not result.confirmed:
        raise AcpTerminationUnconfirmed(
            message,
            result=result,
            proc=proc,
            started_identity=started_identity,
        )
    if cancellation_seen:
        raise asyncio.CancelledError()
    raise AcpError(message)


async def spawn_acp_connection(
    command: str,
    acp_args: list[str],
    *,
    agent: str,
    session_id: str,
    cwd: str,
    auto_allow_tools: bool = True,
    verbose: bool = False,
    activity: AcpLivenessActivity | None = None,
    permission_policy: Callable[[Any, list[Any], str | None], str] | None = None,
    permission_mode: str = PERMISSION_MODE_AUTO,
    permission_dir: str | os.PathLike[str] | None = None,
    permission_inline_timeout_s: float | None = None,
    permission_user_timeout_s: float | None = None,
    context_mode: bool = True,
    os_sandbox: str = OS_SANDBOX_OFF,
    cursor_data_dir: str | None = None,
    env: dict[str, str] | None = None,
    pass_fds: tuple[int, ...] = (),
) -> GoalflightAcpConnection:
    if goalflight_compat.is_windows():
        raise AcpError(goalflight_compat.windows_dispatch_refusal())
    require_acp_sdk()
    # codex-acp's Node wrapper historically turns a signalled child into
    # ``process.exit(result.status || 0)``. The native path intentionally keeps
    # asyncio's negative signal returncode: Goal Flight classifies ACP turns by
    # protocol/status evidence and treats a signal as failure, while cleanup
    # proves process-group death independently of the leader's exit code.
    acp_args = ensure_codex_acp_args(command, acp_args, context_mode=context_mode)
    validated_pass_fds = _validated_pass_fds(pass_fds)
    child_env = dict(env if env is not None else os.environ)
    lock_holder = None
    lock_holder_warning = None
    native_launch = goalflight_native_launch.prepare_codex_launch_for_command(
        command,
        acp_args,
        env=child_env,
        cwd=cwd,
    )
    if native_launch is not None:
        command = native_launch.argv[0]
        acp_args = list(native_launch.argv[1:])
        child_env = native_launch.env
        lock_holder = native_launch.lock_holder
        lock_holder_warning = native_launch.warning
    limit = acp_limit_from_env()
    os.makedirs(cwd, exist_ok=True)
    sandboxed = prepare_os_sandbox_command(
        command,
        acp_args,
        cwd=cwd,
        os_sandbox=os_sandbox,
        agent=agent,
        environment=child_env,
        cursor_data_dir=cursor_data_dir,
    )
    # Inject a DEDICATED goal-flight provenance marker into the spawned shim's
    # environment. This GUARANTEES every goal-flight-launched shim is positively
    # identifiable by the orphan reaper; editor/foreign-launched shims will not
    # carry it and are therefore default-denied (never reaped). Build off the
    # caller env if provided, else inherit os.environ so the rest of the worker
    # environment is preserved. Done for every command (the marker is harmless on
    # non-claude-acp agents) so the guarantee can't be defeated by an agent-type
    # branch drifting out of sync.
    child_env[GOALFLIGHT_ACP_SHIM_OWNER_ENV] = _shim_owner_marker()
    try:
        import goalflight_dispatch

        child_env = goalflight_dispatch.bind_grok_worker_credentials(
            child_env, cwd=cwd, agent_label=agent
        )
    except Exception as exc:
        if isinstance(exc, AcpError):
            raise
        if type(exc).__name__ == "DispatchUsageError":
            raise AcpError(str(exc)) from exc
        raise AcpError(
            "ACP account admission could not be verified before spawn: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    proc = await asyncio.create_subprocess_exec(
        sandboxed.command,
        *sandboxed.args,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        cwd=cwd,
        start_new_session=True,
        limit=limit,
        env=child_env,
        pass_fds=validated_pass_fds,
    )
    spawned_worker_identity = goalflight_ledger.process_identity(proc.pid)
    if proc.stdin is None or proc.stdout is None:
        await _raise_after_failed_spawn_cleanup(
            proc,
            pgid=proc.pid,
            message="failed to create ACP stdio pipes",
            started_identity=spawned_worker_identity,
        )
    try:
        verified_pgid = os.getpgid(proc.pid)
    except (ProcessLookupError, PermissionError, OSError) as e:
        try:
            await _raise_after_failed_spawn_cleanup(
                proc,
                pgid=proc.pid,
                message=f"could not verify process group for pid={proc.pid}",
                started_identity=spawned_worker_identity,
            )
        except AcpError as cleanup_error:
            raise cleanup_error from e
    if verified_pgid != proc.pid:
        await _raise_after_failed_spawn_cleanup(
            proc,
            pgid=verified_pgid,
            message=(
                f"process group isolation failed: pid={proc.pid} pgid={verified_pgid}; "
                "start_new_session=True did not produce a session leader"
            ),
            # No worker-owned group exists, so group death cannot be proven.
            force_unconfirmed=True,
            started_identity=spawned_worker_identity,
        )
    oversized_worker_identity = spawned_worker_identity

    try:
        activity = activity or AcpLivenessActivity()
        effective_policy = permission_policy or permission_policy_for_dispatch(
            sandboxed.profile
        )
        client = GoalflightClient(
            activity=activity,
            auto_allow_tools=auto_allow_tools,
            cwd=cwd,
            permission_policy=effective_policy,
            permission_mode=permission_mode,
            permission_dir=permission_dir,
            permission_inline_timeout_s=permission_inline_timeout_s,
            permission_user_timeout_s=permission_user_timeout_s,
        )
        stdout_reader: asyncio.StreamReader = proc.stdout
        if os.path.basename(str(sandboxed.command)) == "opencode":
            stdout_reader = JsonRpcLineFilterReader(proc.stdout)
    except Exception as exc:
        try:
            await _raise_after_failed_spawn_cleanup(
                proc,
                pgid=verified_pgid,
                message="failed to configure spawned ACP connection",
                started_identity=spawned_worker_identity,
            )
        except AcpError as cleanup_error:
            raise cleanup_error from exc

    async def kill_pathological_oversized_frame() -> None:
        if proc.returncode is not None:
            return
        live_identity = goalflight_ledger.process_identity(proc.pid)
        identity_ok, identity_reason = (
            goalflight_ledger.compare_fine_process_identities(
                proc.pid, oversized_worker_identity, live_identity
            )
        )
        if not identity_ok:
            log.warning(
                "oversized frame kill skipped: pid=%d identity=%s",
                proc.pid,
                identity_reason,
            )
            return
        hard_signal = getattr(signal, "SIGKILL", signal.SIGTERM)
        signal_sent = goalflight_compat.kill_pid(
            proc.pid,
            hard_signal,
            pgid=verified_pgid,
            process_group=True,
            fallback_to_pid=False,
        )
        if not signal_sent:
            retry_identity = goalflight_ledger.process_identity(proc.pid)
            retry_ok, retry_reason = (
                goalflight_ledger.compare_fine_process_identities(
                    proc.pid, oversized_worker_identity, retry_identity
                )
            )
            if not retry_ok:
                log.warning(
                    "oversized frame fallback kill skipped: pid=%d identity=%s",
                    proc.pid,
                    retry_reason,
                )
                return
            try:
                proc.kill()
                signal_sent = True
            except ProcessLookupError:
                return
            except (PermissionError, OSError):
                return
        if signal_sent:
            await bounded_process_reap(proc)

    try:
        guarded_reader = GuardedStreamReader(
            stdout_reader,
            limit=limit,
            drain_cap=acp_oversized_drain_cap_from_env(limit),
            on_drop=activity.note_dropped_frame,
            response_writer=proc.stdin,
            on_pathological_drop=kill_pathological_oversized_frame,
        )
        conn = connect_to_agent(
            client,
            proc.stdin,
            guarded_reader,
            observers=[client.observe_stream_event],
        )
        return GoalflightAcpConnection(
            agent=agent,
            session_id=session_id,
            proc=proc,
            conn=conn,
            client=client,
            guarded_reader=guarded_reader,
            verified_pgid=verified_pgid,
            verbose=verbose,
            auto_allow_tools=auto_allow_tools,
            context_mode=context_mode,
            os_sandbox=sandboxed.profile,
            os_sandbox_metadata=sandboxed.metadata(),
            cwd=cwd,
            _credential_env=dict(child_env),
            pass_fds=validated_pass_fds,
            lock_holder=lock_holder,
            lock_holder_warning=lock_holder_warning,
            engine_pid=(
                proc.pid
                if lock_holder == "native" and not sandboxed.enabled
                else None
            ),
        )
    except Exception as exc:
        try:
            await _raise_after_failed_spawn_cleanup(
                proc,
                pgid=verified_pgid,
                message="failed to construct spawned ACP connection",
                started_identity=spawned_worker_identity,
            )
        except AcpError as cleanup_error:
            raise cleanup_error from exc


@dataclass
class AcpTerminationHold:
    """Count an unconfirmed spawned scope until whole-group death is proved."""

    agent: str
    session_id: str
    proc: asyncio.subprocess.Process
    verified_pgid: int
    _started_identity: dict[str, Any] | None
    pass_fds: tuple[int, ...] = ()
    lock_holder: str | None = None
    lock_holder_warning: str | None = None
    reusable: bool = False
    last_active: float = field(default_factory=time.time)
    _registered: bool = False
    _detached: bool = False

    def __post_init__(self) -> None:
        _register_connection(self)
        self._registered = True

    @property
    def alive(self) -> bool:
        return termination_result_for_process(
            pid=self.proc.pid,
            pgid=self.verified_pgid,
            reason="pool_termination_hold_probe",
        ).scope_alive is not False

    async def ping(self) -> bool:
        return False

    async def kill(
        self,
        *,
        reap_timeout_s: float = DEFAULT_ACP_PROCESS_REAP_TIMEOUT_S,
    ) -> AcpTerminationResult:
        outcome = await _terminate_tracked_process(
            self.proc,
            pgid=self.verified_pgid,
            started_identity=self._started_identity,
            reap_timeout_s=reap_timeout_s,
        )
        if outcome.confirmed and self._registered:
            with contextlib.suppress(Exception):
                _unregister_connection(self)
            self._registered = False
        return outcome


async def _shielded_pool_connection_cleanup(
    conn: GoalflightAcpConnection | AcpTerminationHold,
) -> tuple[AcpTerminationResult, bool]:
    """Let a connection's bounded cleanup finish through pool cancellation."""
    cleanup_task = asyncio.create_task(conn.kill())
    cancellation_seen = False
    while True:
        try:
            return await asyncio.shield(cleanup_task), cancellation_seen
        except asyncio.CancelledError:
            cancellation_seen = True
            current = asyncio.current_task()
            if current is not None and hasattr(current, "uncancel"):
                current.uncancel()


class AcpProcessPool:
    def __init__(
        self,
        agents_config: dict[str, Any],
        max_processes: int = 20,
        max_per_agent: int = 10,
        verbose: bool = False,
        auto_allow_tools: bool = False,
        permission_policy: Callable[[Any, list[Any], str | None], str] | None = None,
        permission_mode: str = PERMISSION_MODE_AUTO,
        permission_dir: str | os.PathLike[str] | None = None,
        permission_inline_timeout_s: float | None = None,
        permission_user_timeout_s: float | None = None,
        context_mode: bool = True,
        os_sandbox: str = OS_SANDBOX_OFF,
    ) -> None:
        self._config = agents_config
        self._max = max_processes
        self._max_per_agent = max_per_agent
        self._verbose = verbose
        self._auto_allow_tools = auto_allow_tools
        self._permission_policy = permission_policy
        self._permission_mode = permission_mode
        self._permission_dir = permission_dir
        self._permission_inline_timeout_s = permission_inline_timeout_s
        self._permission_user_timeout_s = permission_user_timeout_s
        self._context_mode = context_mode
        self._os_sandbox = canonical_os_sandbox(os_sandbox)
        self._connections: dict[
            tuple[str, str], GoalflightAcpConnection | AcpTerminationHold
        ] = {}
        self._reservations: set[tuple[str, str]] = set()
        self._admission_lock = asyncio.Lock()

    def _count_agent(self, agent: str) -> int:
        occupied = set(self._connections) | self._reservations
        return sum(1 for (occupied_agent, _) in occupied if occupied_agent == agent)

    async def get_or_create(
        self,
        agent: str,
        session_id: str,
        cwd: str = "",
        context_mode: bool | None = None,
        os_sandbox: str | None = None,
        pass_fds: tuple[int, ...] | None = None,
    ) -> GoalflightAcpConnection:
        # Per-dispatch context-mode override (defaults to the pool's). A reused
        # connection carries the launch posture it was spawned with, so it can
        # only be returned when the requested posture matches -- otherwise rebuild
        # (a worker spawned with context-mode enabled can't serve a disabled
        # dispatch, and vice versa).
        effective_context_mode = self._context_mode if context_mode is None else context_mode
        effective_os_sandbox = self._os_sandbox if os_sandbox is None else canonical_os_sandbox(os_sandbox)
        key = (agent, session_id)
        agent_cfg = self._config.get(agent)
        if not agent_cfg:
            raise AcpError(f"agent not found: {agent}")
        workdir = cwd or agent_cfg.get("working_dir", "/tmp")
        if pass_fds is None:
            import goalflight_worktree_pool

            try:
                effective_pass_fds = goalflight_worktree_pool.pass_worktree_lock_fds()
            except goalflight_worktree_pool.WorktreeSeatError as exc:
                raise AcpError(f"invalid inherited lock fd: {exc}") from exc
        else:
            effective_pass_fds = _validated_pass_fds(pass_fds)
        os_sandbox_gate = validate_os_sandbox_request(agent, effective_os_sandbox)
        if os_sandbox_gate is not None:
            raise AcpError(f"os sandbox blocked: {json.dumps(os_sandbox_gate, sort_keys=True)}")
        command = agent_cfg["command"]
        acp_args = agent_cfg.get("acp_args", [agent_cfg.get("acp_arg", "acp")])
        async with self._admission_lock:
            if key in self._reservations:
                raise PoolExhaustedError(
                    f"session initialization already in progress for {agent}/{session_id}"
                )
            conn = self._connections.get(key)
            if (
                conn
                and conn.alive
                and conn.reusable
                and conn.context_mode == effective_context_mode
                and conn.os_sandbox == effective_os_sandbox
                and _same_dir(conn.cwd, workdir)
                and tuple(getattr(conn, "pass_fds", ())) == effective_pass_fds
            ):
                return conn
            occupied = set(self._connections) | self._reservations
            if conn is None and len(occupied) >= self._max:
                raise PoolExhaustedError(f"global limit reached ({self._max})")
            if conn is None and self._count_agent(agent) >= self._max_per_agent:
                raise PoolExhaustedError(
                    f"per-agent limit reached for {agent} ({self._max_per_agent})"
                )
            self._reservations.add(key)

        try:
            is_rebuild = conn is not None
            if conn:
                cleanup = await conn.kill()
                if not cleanup.confirmed:
                    raise AcpTerminationUnconfirmed(
                        "pool rebuild cleanup did not confirm worker-group death; "
                        "replacement spawn refused",
                        result=cleanup,
                        proc=conn.proc,
                        started_identity=getattr(conn, "_started_identity", None),
                    )
                async with self._admission_lock:
                    if self._connections.get(key) is conn:
                        self._connections.pop(key, None)

            try:
                new_conn = await spawn_acp_connection(
                    command,
                    acp_args,
                    agent=agent,
                    session_id=session_id,
                    cwd=workdir,
                    auto_allow_tools=self._auto_allow_tools,
                    verbose=self._verbose,
                    permission_policy=self._permission_policy,
                    permission_mode=self._permission_mode,
                    permission_dir=self._permission_dir,
                    permission_inline_timeout_s=self._permission_inline_timeout_s,
                    permission_user_timeout_s=self._permission_user_timeout_s,
                    context_mode=effective_context_mode,
                    os_sandbox=effective_os_sandbox,
                    pass_fds=effective_pass_fds,
                )
            except AcpTerminationUnconfirmed as exc:
                hold = AcpTerminationHold(
                    agent=agent,
                    session_id=session_id,
                    proc=exc.proc,
                    verified_pgid=exc.result.pgid,
                    _started_identity=(
                        exc.started_identity
                        or goalflight_ledger.process_identity(exc.proc.pid)
                    ),
                    pass_fds=effective_pass_fds,
                    lock_holder=getattr(conn, "lock_holder", None) if conn else None,
                    lock_holder_warning=(
                        getattr(conn, "lock_holder_warning", None) if conn else None
                    ),
                )
                async with self._admission_lock:
                    self._connections[key] = hold
                raise

            if is_rebuild:
                new_conn.session_reset = True
            # Test doubles and older connection implementations do not carry
            # launch metadata; set the pool-owned descriptor posture here too.
            setattr(new_conn, "pass_fds", effective_pass_fds)
            # The reservation blocks same-key reuse until handshake completes;
            # the connection supplies process identity for cleanup and stats.
            async with self._admission_lock:
                self._connections[key] = new_conn
            try:
                await new_conn.initialize()
                await new_conn.new_session(workdir)
            except BaseException as exc:
                cleanup, cleanup_cancelled = (
                    await _shielded_pool_connection_cleanup(new_conn)
                )
                if not cleanup.confirmed:
                    new_conn.reusable = False
                    raise AcpTerminationUnconfirmed(
                        "pool handshake cleanup did not confirm worker-group death",
                        result=cleanup,
                        proc=new_conn.proc,
                        started_identity=new_conn._started_identity,
                    ) from exc
                async with self._admission_lock:
                    if self._connections.get(key) is new_conn:
                        self._connections.pop(key, None)
                if cleanup_cancelled and not isinstance(exc, asyncio.CancelledError):
                    raise asyncio.CancelledError() from exc
                raise
            return new_conn
        finally:
            async with self._admission_lock:
                self._reservations.discard(key)

    async def close(self, agent: str, session_id: str) -> None:
        key = (agent, session_id)
        conn = self._connections.get(key)
        if conn:
            cleanup = await conn.kill()
            if cleanup.confirmed:
                self._connections.pop(key, None)

    def remove(self, agent: str, session_id: str) -> bool:
        """Forget only a scope whose full process group is confirmed gone."""
        key = (agent, session_id)
        conn = self._connections.get(key)
        if conn is None:
            return False
        outcome = termination_result_for_process(
            pid=conn.proc.pid,
            pgid=conn.verified_pgid,
            reason="pool_remove_probe",
        )
        if not outcome.confirmed:
            return False
        self._connections.pop(key, None)
        if conn._registered:
            with contextlib.suppress(Exception):
                _unregister_connection(conn)
            conn._registered = False
        return True

    async def cleanup_idle(self, ttl_seconds: float) -> None:
        cutoff = time.time() - ttl_seconds
        stale = [k for k, c in self._connections.items() if c.last_active < cutoff]
        for key in stale:
            conn = self._connections[key]
            cleanup = await conn.kill()
            if cleanup.confirmed:
                self._connections.pop(key, None)

    async def health_check(self) -> None:
        dead: list[tuple[str, str]] = []
        for key, conn in list(self._connections.items()):
            if not conn.alive or not await conn.ping():
                dead.append(key)
        for key in dead:
            conn = self._connections.get(key)
            if conn:
                cleanup = await conn.kill()
                if cleanup.confirmed:
                    self._connections.pop(key, None)

    async def shutdown(self) -> None:
        for key, conn in list(self._connections.items()):
            cleanup = await conn.kill()
            if cleanup.confirmed:
                self._connections.pop(key, None)

    def cleanup_ghosts(self) -> int:
        return cleanup_ghosts({c.proc.pid for c in self._connections.values()})

    @property
    def stats(self) -> dict[str, Any]:
        agents: dict[str, int] = {}
        lock_holders: dict[str, dict[str, str]] = {}
        occupied = set(self._connections) | self._reservations
        for agent, _ in occupied:
            agents[agent] = agents.get(agent, 0) + 1
        for (agent, session_id), conn in self._connections.items():
            holder = getattr(conn, "lock_holder", None)
            warning = getattr(conn, "lock_holder_warning", None)
            if holder is None and warning is None:
                continue
            metadata: dict[str, str] = {}
            if holder is not None:
                metadata["lock_holder"] = str(holder)
            if warning is not None:
                metadata["lock_holder_warning"] = str(warning)
            lock_holders[f"{agent}/{session_id}"] = metadata
        result: dict[str, Any] = {"total": len(occupied), "by_agent": agents}
        if lock_holders:
            result["lock_holders"] = lock_holders
        return result


AcpConnection = GoalflightAcpConnection
