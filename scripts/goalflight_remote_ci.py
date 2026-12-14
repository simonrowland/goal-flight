#!/usr/bin/env python3
"""Project-neutral remote CI runner and gate daemon.

The transport, test command, hosts, paths, and selection policy are supplied by
one project configuration.  This module owns the cross-project contracts:
shared flock-token admission, one FIFO queue runner, matched BASE/CAND verdicts,
receipt validation, timeout cancellation, orphan cleanup, and health census.
"""

from __future__ import annotations

import argparse
import base64
import copy
import shlex
import contextlib
import concurrent.futures
import datetime as _datetime
import errno
import fcntl
import gzip
import getpass
import hashlib
import heapq
import io
import ipaddress
import json
import logging
import math
import marshal
import os
import resource
import posixpath
from pathlib import Path, PurePosixPath
import re
import shutil
import socket
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import zlib
from dataclasses import dataclass, field, replace
from typing import Any, BinaryIO, Callable, Iterator, Mapping, MutableMapping, Sequence

import goalflight_compat
import goalflight_cleanup_progress as cleanup_progress
import goalflight_dispatch_paths
import goalflight_ledger


CONFIG_SCHEMA = "goalflight.remote-ci.config.v2"
# Owner saturation rule (2026-10-19): refuse at 2x physical cores and 95% busy.
SATURATION_LOAD_FACTOR = 2
SATURATION_BUSY_FRACTION = 0.95


def _is_unknown_cpu_probe_error(error: BaseException) -> bool:
    return "unknown node CPU utilization" in str(error)


def _health_is_cordoned(value: Any) -> bool:
    return isinstance(value, Mapping) and (
        value.get("cordoned") is True or value.get("status") == "cordoned"
    )


def _health_peer_address(value: Any) -> str | None:
    if not isinstance(value, Mapping):
        return None
    peer_address = value.get("peer_address")
    if not isinstance(peer_address, str):
        return None
    try:
        return ipaddress.ip_address(peer_address).compressed
    except ValueError:
        return None


PROFILE_ENV_UNAVAILABLE_REASON = "profile-env-unavailable-locally"
REQUEST_SCHEMA = "goalflight.remote-ci.request.v1"
RECEIPT_SCHEMA = "goalflight.remote-ci.receipt.v1"
RESULT_SCHEMA = "goalflight.remote-ci.result.v1"
NODE_PROTOCOL_VERSION = 5
NODE_HELPER_INSTALL_REQUIRED = 73
REMOTE_UNAVAILABLE_EXIT = 69
DEFAULT_RESULT_TAIL_KIB = 16
MAX_RESULT_TAIL_KIB = 64
MAX_RESULT_ARTIFACT_BYTES = 128 * 1024 * 1024
MAX_RESULT_ARTIFACT_RUNS_PER_COMMAND = 5
RESULT_ARTIFACT_LIMIT_ENV = "GOALFLIGHT_REMOTE_CI_MAX_RESULT_ARTIFACT_BYTES"
NO_PROGRESS_TIMEOUT_ENV = "GOALFLIGHT_REMOTE_CI_NO_PROGRESS_TIMEOUT_SECONDS"
SSH_CONTROL_PATH_LIMIT = 104
SSH_MUX_CONTROL_COMMAND_TIMEOUT_SECONDS = 2.0
# Keep a timed-out master bypassed for the configured ControlPersist=5m lifetime.
SSH_MUX_COOLDOWN_SECONDS = 5 * 60.0
# A master declares its peer dead after about 10 seconds without a response.
SSH_MUX_SERVER_ALIVE_INTERVAL_SECONDS = 5
SSH_MUX_SERVER_ALIVE_COUNT_MAX = 2
REMOTE_STATUS_TIMEOUT_SECONDS = 30.0
# Direct SSH measurement was unavailable from this worker seat. Incident traces
# show 7–9s enqueue transport failures with no allowance, so reserve 12s for SSH
# setup and request transfer above the node-side seat wait.
REMOTE_TRANSPORT_ALLOWANCE_SECONDS = 12.0
# Health needs enough transport budget for a reachable Studio under heavy load,
# while still bounding how long an unresponsive route can block placement.
REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS = 30.0
REMOTE_SETUP_TIMEOUT_SECONDS = 300.0
REMOTE_FINALIZATION_TIMEOUT_SECONDS = 300.0
REMOTE_RUN_VISIBILITY_INTERVAL_SECONDS = 60.0
SUBMITTED_TICKET_TTL_SECONDS = 24 * 60 * 60
RESIDENT_COLLECTION_RETRY_MAX_ATTEMPTS = 5
RESIDENT_COLLECTION_RETRY_WINDOW_SECONDS = 10 * 60.0
RESIDENT_COLLECTION_RETRY_BACKOFF_SECONDS = (1.0, 2.0, 4.0, 8.0)
SNAPSHOT_SETUP_TIMEOUT_SECONDS = 120.0
DAEMON_DRAIN_TIMEOUT_SECONDS = 1800.0
DAEMON_METADATA_REFRESH_SECONDS = 10 * 60.0
DRAIN_CLIENT_WAIT_TIMEOUT_SECONDS = 3 * 60 * 60
DRAIN_SUBMIT_POLL_SECONDS = 7.0
DRAIN_CHECK_INTERVAL_SECONDS = 30.0
DRAIN_SUCCESSOR_STABILITY_SECONDS = 3.0
DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS = 30.0
DRAIN_KICKSTART_TIMEOUT_SECONDS = 30.0
DRAIN_LOCK_POLL_SECONDS = 0.05
DRAIN_CLEANUP_LOCK_TIMEOUT_SECONDS = 1.0
BUNDLE_BASIS_TIMEOUT_SECONDS = 30.0
BUNDLE_PREPARATION_TIMEOUT_SECONDS = 300.0
# Leave margin beyond the maximum client drain wait before treating a bundle
# without its request record as abandoned.
ORPHAN_REQUEST_BUNDLE_GRACE_SECONDS = (
    DRAIN_CLIENT_WAIT_TIMEOUT_SECONDS + BUNDLE_PREPARATION_TIMEOUT_SECONDS
)
TERMINAL_REQUEST_BUNDLE_GRACE_SECONDS = 60 * 60
# At 0.5 MiB/s, a 311 MB bundle needs about 594 seconds; the 300 second floor
# yields about 894 seconds (15 minutes). Cap the budget at 30 minutes.
BUNDLE_TRANSFER_FLOOR_SECONDS = 300.0
BUNDLE_MINIMUM_THROUGHPUT_BYTES_PER_SECOND = 512 * 1024
BUNDLE_TRANSFER_TIMEOUT_SECONDS = 30 * 60.0
REMOTE_STREAM_JOIN_TIMEOUT_SECONDS = 5.0
REMOTE_PROCESS_REAP_TIMEOUT_SECONDS = 5.0
REMOTE_HEARTBEAT_STALE_SECONDS = 5.0
MAX_SUBMIT_BUNDLE_BYTES = 512 * 1024 * 1024
_LOG = logging.getLogger(__name__)
REMOTE_ENV_ALLOWLIST = frozenset({
    "CI", "EXERCISE_FAIL", "LANG", "LC_ALL", "NODE_OPTIONS", "PYTHONHASHSEED",
    "PYTHONPATH", "TZ",
})
RECEIPT_METADATA_FIELDS = frozenset({"dispatch_id", "controller_label"})
PAIR_BASE_RESULT_SCAN_LIMIT = 64


def _bundle_transfer_timeout_seconds(bundle_bytes: int) -> float:
    return min(
        BUNDLE_TRANSFER_TIMEOUT_SECONDS,
        BUNDLE_TRANSFER_FLOOR_SECONDS
        + bundle_bytes / BUNDLE_MINIMUM_THROUGHPUT_BYTES_PER_SECOND,
    )


def _source_clock() -> tuple[float, float]:
    # Child usage includes git and rsync. Overlapping daemon arms can make
    # this process-level child usage an upper bound for an individual arm.
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return time.monotonic(), time.thread_time() + usage.ru_utime + usage.ru_stime


def _source_elapsed(started: tuple[float, float]) -> dict[str, float]:
    wall, cpu = _source_clock()
    return {"source_prepare_wall_seconds": wall - started[0],
            "source_prepare_cpu_seconds": cpu - started[1]}


def _bundle_transfer_metrics(
    bytes_sent: int, elapsed_seconds: float, completed: bool, *,
    bundle_bytes: int | None = None,
) -> dict[str, int | float | bool]:
    elapsed = max(0.0, float(elapsed_seconds))
    sent = max(0, int(bytes_sent))
    return {
        # Keep the original receipt field and its declared bundle-size meaning.
        "bytes": max(0, int(bundle_bytes if bundle_bytes is not None else sent)),
        "bytes_sent": sent,
        "elapsed_seconds": elapsed,
        "megabytes_per_second": (
            sent / 1_000_000 / elapsed if elapsed > 0 else 0.0
        ),
        "completed": bool(completed),
    }


def _remote_phase_budgets(config, command_id=None):
    override = config.runner.command_overrides.get(command_id or "")
    return {
        "setup": REMOTE_SETUP_TIMEOUT_SECONDS,
        "execution": (
            override.wall_timeout_seconds
            if override is not None and override.wall_timeout_seconds is not None
            else config.runner.timeout_seconds
        ),
        "finalization": REMOTE_FINALIZATION_TIMEOUT_SECONDS,
    }


def _remote_result_budget_base_seconds(config, command_id=None):
    phase_budgets = _remote_phase_budgets(config, command_id)
    return (
        SNAPSHOT_SETUP_TIMEOUT_SECONDS + BUNDLE_BASIS_TIMEOUT_SECONDS
        + BUNDLE_PREPARATION_TIMEOUT_SECONDS + BUNDLE_TRANSFER_TIMEOUT_SECONDS
        + sum(phase_budgets.values())
        # Requests may wait up to their configured command timeout for a Studio
        # before the command execution timeout starts.
        + config.runner.timeout_seconds
        + 2 * config.admission.max_wait_seconds
        + max(30.0, 2.0 * config.poll_seconds + 10.0)
    )


def _command_queue_wait_seconds(config, command_id=None):
    override = config.runner.command_overrides.get(command_id or "")
    per_command_wait = (
        override.wall_timeout_seconds
        if override is not None and override.wall_timeout_seconds is not None
        else config.runner.timeout_seconds
    )
    if override is None or not (override.whole_suite and override.exclusive_per_box):
        return per_command_wait
    return max(per_command_wait, _remote_result_budget_base_seconds(config, command_id))


def _remote_result_budget_seconds(config, *, executions: int = 1, command_id=None):
    single_request_budget = _remote_result_budget_base_seconds(config, command_id)
    override = config.runner.command_overrides.get(command_id or "")
    if override is not None and override.whole_suite and override.exclusive_per_box:
        single_request_budget += max(
            0.0,
            _command_queue_wait_seconds(config, command_id)
            - config.admission.max_wait_seconds,
        )
    return single_request_budget * executions


def _result_artifact_limit_bytes(runner_env: Mapping[str, str]) -> int:
    raw = runner_env.get(RESULT_ARTIFACT_LIMIT_ENV)
    if raw is None:
        return MAX_RESULT_ARTIFACT_BYTES
    if not re.fullmatch(r"[1-9][0-9]*", raw):
        raise ConfigError(f"runner.env.{RESULT_ARTIFACT_LIMIT_ENV} must be a positive integer")
    return int(raw)


def _remote_heartbeat_stale_seconds(config):
    return max(REMOTE_HEARTBEAT_STALE_SECONDS, 3.0 * config.poll_seconds)

_REMOTE_NODE_LAUNCHER = r'''import base64,hashlib,json,os,stat,sys,tempfile
stream_submit=sys.argv[1:]==["--stream-submit"]
stream_env_check=sys.argv[1:]==["--stream-env-check"]
stream_bundle=stream_submit or stream_env_check
stream_install=len(sys.argv)>2 and sys.argv[2]=="--install-helper-from-stdin"
def read_exact(stream,size):
    chunks=[]
    remaining=size
    while remaining:
        chunk=stream.read(min(65536,remaining))
        if not chunk:
            raise ValueError("remote CI submit stream ended before its frame was complete")
        chunks.append(chunk)
        remaining-=len(chunk)
    return b"".join(chunks)
source_arg=None
if stream_bundle:
    stream=sys.stdin.buffer
    magic=(b"GFRCI-SUBMIT-STREAM/1\n" if stream_submit
           else b"GFRCI-ENV-CHECK-STREAM/1\n")
    if read_exact(stream,len(magic))!=magic:
        raise ValueError("invalid remote CI bundle stream header")
    header_size=int.from_bytes(read_exact(stream,8),"big")
    if header_size<1 or header_size>16*1024*1024:
        raise ValueError("remote CI bundle header size is invalid")
    request_bytes=read_exact(stream,header_size)
    request=json.loads(request_bytes)
    expected_size=request.get("helper_size_bytes")
    source_size=int.from_bytes(read_exact(stream,8),"big")
    if (isinstance(expected_size,bool) or not isinstance(expected_size,int)
            or expected_size<1 or source_size!=expected_size):
        raise ValueError("remote CI bundle helper frame size mismatch")
    source_arg=read_exact(stream,source_size)
    request64=base64.b64encode(request_bytes).decode("ascii")
else:
    request64=sys.argv[1]
    request_bytes=base64.b64decode(request64,validate=True)
    request=json.loads(request_bytes)
expected=request.get("helper_sha256")
expected_size=request.get("helper_size_bytes")
if (not isinstance(expected,str) or len(expected)!=64 or any(c not in "0123456789abcdef" for c in expected)
        or isinstance(expected_size,bool) or not isinstance(expected_size,int) or expected_size<1):
    raise ValueError("invalid remote CI helper hash")
if stream_install:
    source_arg=read_exact(sys.stdin.buffer,expected_size)
    if sys.stdin.buffer.read(1):
        raise ValueError("remote CI helper stream has trailing bytes")
if source_arg is not None and hashlib.sha256(source_arg).hexdigest()!=expected:
    raise ValueError("remote CI helper upload hash mismatch")
if stream_bundle:
    bundle_size=request.get("candidate_bundle_size")
    expected_operation="submit" if stream_submit else "env-check"
    if (request.get("operation")!=expected_operation
            or request.get("candidate_bundle_stream") is not True
            or isinstance(bundle_size,bool) or not isinstance(bundle_size,int) or bundle_size<1):
        raise ValueError("invalid remote CI streamed bundle request")
    if bundle_size>512*1024*1024:
        raise ValueError("remote CI bundle exceeds the 512 MiB limit")
root=__import__("pathlib").Path(request["managed_root"]).expanduser()
directory=root/"helpers"/"remote-ci"
helper=directory/("goalflight_remote_ci_node-"+expected+".py")
def digest(data):
    return hashlib.sha256(data).hexdigest()
def installed_bytes():
    descriptor=-1
    try:
        flags=os.O_RDONLY|getattr(os,"O_NONBLOCK",0)|getattr(os,"O_NOFOLLOW",0)
        descriptor=os.open(str(helper),flags)
        info=os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size!=expected_size:
            return None
        with os.fdopen(descriptor,"rb") as stream:
            descriptor=-1
            data=stream.read(expected_size+1)
        return data if len(data)==expected_size else None
    except OSError:
        return None
    finally:
        if descriptor>=0:
            os.close(descriptor)
program=installed_bytes()
if program is None or digest(program)!=expected:
    if source_arg is None:
        print(json.dumps({"bootstrap":"install-required","expected_sha256":expected,
                          "observed_sha256":digest(program) if program is not None else None}))
        sys.exit(73)
    source=source_arg
    if digest(source)!=expected:
        raise ValueError("remote CI helper upload hash mismatch")
    validation={"__name__":"_goalflight_remote_ci_install_check","__file__":str(helper)}
    exec(compile(source,str(helper),"exec"),validation)
    validation["pin_managed_root"](root)
    directory.mkdir(mode=0o700,parents=True,exist_ok=True)
    os.chmod(directory,0o700)
    fd,temp_name=tempfile.mkstemp(prefix="."+helper.name+".",suffix=".tmp",dir=str(directory))
    try:
        with os.fdopen(fd,"wb") as output:
            output.write(source)
            output.flush()
            os.fchmod(output.fileno(),0o600)
            os.fsync(output.fileno())
        os.replace(temp_name,helper)
        dir_fd=os.open(str(directory),os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
    program=installed_bytes()
    if program is None or digest(program)!=expected:
        raise RuntimeError("remote CI helper install could not be verified")
sys.argv=[str(helper),request64]+(
    ["--stream-submit"] if stream_submit else
    ["--stream-env-check"] if stream_env_check else [])
exec(compile(program,str(helper),"exec"),{"__name__":"__main__","__file__":str(helper)})
'''


class _SubmitBodyStream:
    """Read a small framed prefix followed by a bundle without loading it whole."""

    def __init__(self, prefix: bytes, bundle: BinaryIO) -> None:
        self._prefix = io.BytesIO(prefix)
        self._bundle = bundle

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            raise ValueError("submit stream requires bounded reads")
        prefix = self._prefix.read(size)
        if len(prefix) == size:
            return prefix
        return prefix + self._bundle.read(size - len(prefix))

_SHA_RE = re.compile(r"^[0-9a-fA-F]{7,64}$")
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PROFILE_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_JSON_LINE_RE = re.compile(r"^\s*(\{.*\})\s*$")


class RemoteCIError(RuntimeError):
    """A configuration, admission, transport, or receipt contract failure."""

    def __init__(
        self, message: str, *, bundle_transfer=None, input_bytes_sent: int = 0,
    ) -> None:
        super().__init__(message)
        self.bundle_transfer = bundle_transfer
        self.input_bytes_sent = input_bytes_sent


class RemoteCIBundleTooLargeError(RemoteCIError):
    """A candidate bundle exceeded the streamed submit size limit."""


class RemoteTransportTimeoutError(RemoteCIError):
    """A remote operation did not return before its transport deadline."""


def _gc_box_report(nodes: Mapping[str, Any], *, apply: bool) -> list[dict[str, Any]]:
    report = []
    for name, node in nodes.items():
        try:
            rows = node.call("gc", apply=apply)
            item = {"box": name, "rows": rows}
            if isinstance(rows, list) and any(
                    isinstance(row, Mapping) and row.get("gc_class")
                    for row in rows):
                totals = {}
                for row in rows:
                    if (not isinstance(row, Mapping)
                            or row.get("class") not in {"ELIGIBLE", "SCRATCH"}):
                        continue
                    gc_class = row.get("gc_class")
                    if not isinstance(gc_class, str):
                        continue
                    try:
                        amount = max(0, int(row.get("bytes", 0)))
                    except (TypeError, ValueError, OverflowError):
                        continue
                    totals[gc_class] = totals.get(gc_class, 0) + amount
                key = "freed_bytes_by_class" if apply else "would_free_bytes_by_class"
                item[key] = dict(sorted(totals.items()))
            report.append(item)
        except (RemoteCIError, OSError, subprocess.SubprocessError) as exc:
            report.append({"box": name, "error": str(exc)})
        cleanup_progress.advance()
    return report


class RemoteTransportError(RemoteCIError):
    """The remote transport refused a command before returning a result."""


_TRANSIENT_HEALTH_PROBE_SIGNATURES = (
    "connection reset by peer",
    "read from remote host",
    "connection closed by remote host",
    "closed by remote host",
    "connection timed out",
    "port 22 timed out",
    "operation timed out",
    "connection refused",
    "session open refused by peer",
    "broken pipe",
    "pinned route is unreachable",
)


def _is_transient_health_probe_error(error: BaseException) -> bool:
    message = str(error).lower()
    return isinstance(error, RemoteTransportError) and any(
        signature in message for signature in _TRANSIENT_HEALTH_PROBE_SIGNATURES
    )


class RemoteSubmitRejectedError(RemoteCIError):
    """The node helper rejected submit before publishing a resident ticket."""


class AmbiguousRemoteError(RemoteCIError):
    """A remote command has no clean, verified exit status."""


class NoHealthyBox(RemoteCIError):
    """No configured Studio is eligible for remote placement."""


class NoCapacityAvailable(NoHealthyBox):
    """Reached Studios are temporarily unavailable for placement."""


class DrainWaitExpired(RemoteCIError):
    """The deadline expired while fencing work against a project drain."""


class HealthProbeUnknown(RemoteCIError):
    """Placement could not be measured because one or more health probes failed."""


class ConfigError(RemoteCIError):
    """The project configuration is invalid."""


class ReceiptError(RemoteCIError):
    """A remote result does not contain a trustworthy receipt."""


class ResultArtifactUnavailableError(RemoteCIError):
    """A result artifact could not be fetched because transport or availability failed."""


class AdmissionError(RemoteCIError):
    """A box cannot be admitted safely."""


class ProjectIsolationError(RemoteCIError):
    """A spool request belongs to a different project daemon."""

    def __init__(self, message: str, *, fallback_reason: str = "project-mismatch") -> None:
        super().__init__(message)
        self.fallback_reason = fallback_reason


class ProfileIneligible(RemoteCIError):
    """A request cannot be applied with the configured project profile."""

    def __init__(self, message: str, *, fallback_reason: str = "profile-ineligible") -> None:
        super().__init__(message)
        self.fallback_reason = fallback_reason


def _mapping(value: Any, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigError(f"{label} must be an object")
    return value


def _string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{label} must be a non-empty string")
    if "\x00" in value or "\n" in value or "\r" in value:
        raise ConfigError(f"{label} must be a single-line string")
    return value


def _strings(value: Any, label: str, *, nonempty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ConfigError(f"{label} must be a list of strings")
    result = tuple(value)
    if nonempty and not result:
        raise ConfigError(f"{label} must not be empty")
    for index, item in enumerate(result):
        if not item or "\x00" in item or "\n" in item or "\r" in item:
            raise ConfigError(f"{label}[{index}] must be a non-empty single-line string")
    return result


def _string_map(value: Any, label: str) -> dict[str, str]:
    raw = _mapping(value, label)
    result: dict[str, str] = {}
    for key, child in raw.items():
        if not isinstance(key, str) or not isinstance(child, str):
            raise ConfigError(f"{label} must contain only string keys and values")
        if "\x00" in child or "\n" in child or "\r" in child:
            raise ConfigError(f"{label}.{key} must be a single-line string")
        result[key] = child
    return result


def _local_env_map(value: Any) -> dict[str, str | None]:
    raw = _mapping(value, "local_env")
    inherited: dict[str, None] = {}
    values: dict[str, Any] = {}
    for key, child in raw.items():
        if child is None:
            if not isinstance(key, str):
                raise ConfigError("local_env must contain only string keys")
            inherited[key] = None
        else:
            values[key] = child
    return {**_string_map(values, "local_env"), **inherited}


def _positive_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ConfigError(f"{label} must be a positive integer")
    return value


def _nonnegative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ConfigError(f"{label} must be a non-negative integer")
    return value


def _positive_number(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        raise ConfigError(f"{label} must be positive")
    result = float(value)
    if not math.isfinite(result):
        raise ConfigError(f"{label} must be finite")
    return result


def _absolute_path(value: Any, label: str) -> Path:
    raw = _string(value, label)
    path = Path(raw).expanduser()
    if not path.is_absolute():
        raise ConfigError(f"{label} must be absolute")
    return path.resolve()


def _managed_path(value: Any, label: str) -> Path:
    raw = _string(value, label)
    path = Path(os.path.normpath(raw))
    if not path.is_absolute():
        raise ConfigError(f"{label} must be absolute")
    # A managed root is durable node state, not a per-invocation scratch path.
    # Reject both spellings used by macOS so a project cannot silently bypass
    # the node's lease namespace with an ad-hoc temporary directory.
    temporary_roots = (Path("/tmp"), Path("/private/tmp"))
    if any(path == root or root in path.parents for root in temporary_roots):
        raise ConfigError(f"{label} must not be under /tmp")
    return path


def _safe_id(value: Any, label: str) -> str:
    result = _string(value, label)
    if not _ID_RE.fullmatch(result) or ".." in result:
        raise ConfigError(f"{label} must be a safe identifier")
    return result


def _command(value: Any, label: str) -> tuple[str, ...]:
    return _strings(value, label, nonempty=True)


def _is_fully_pinned_requirement(value: str) -> bool:
    return re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]*(?:\[[A-Za-z0-9._,-]+\])?=="
        r"[A-Za-z0-9][A-Za-z0-9.!+_-]*",
        value,
    ) is not None


def _validate_profile_requirement_file(config_path: Path, relative: str) -> None:
    root = config_path.parent.parent if config_path.parent.name == ".goal-flight" else config_path.parent
    try:
        root = root.resolve(strict=True)
    except OSError as exc:
        raise ConfigError("profile repository root is unavailable") from exc
    pending = [Path(relative)]
    seen: set[Path] = set()
    include_pattern = re.compile(
        r"^(?:-r|--requirement|-c|--constraint)(?:\s*=\s*|\s+)?(\S+)$"
    )
    while pending:
        selected = pending.pop()
        try:
            resolved = (root / selected).resolve(strict=True)
            if root not in resolved.parents or not resolved.is_file():
                raise ConfigError("profile requirements file must stay inside the repository")
            if resolved in seen:
                continue
            seen.add(resolved)
            lines = resolved.read_text(encoding="utf-8-sig").splitlines()
        except OSError as exc:
            raise ConfigError(f"profile requirements file is unavailable: {selected}") from exc
        for raw in lines:
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            include = include_pattern.fullmatch(line)
            if include:
                included = (resolved.parent / include.group(1)).resolve(strict=False)
                try:
                    pending.append(included.relative_to(root))
                except ValueError as exc:
                    raise ConfigError(
                        "profile requirements include must stay inside the repository"
                    ) from exc
            elif not _is_fully_pinned_requirement(line):
                raise ConfigError(
                    f"profile requirements must use exact == pins: {line!r}"
                )


def _expand_profile_value(value: str, env: Mapping[str, str], label: str) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in env:
            raise ConfigError(f"{label} references missing box environment variable {name}")
        return env[name]

    return _PROFILE_ENV_RE.sub(replace, value)


def _utc_now() -> str:
    return _datetime.datetime.now(_datetime.timezone.utc).isoformat(timespec="seconds")


def _owner_identity() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


@dataclass(frozen=True)
class BoxConfig:
    name: str
    host: str
    expected_hostname: str
    python_interpreter: str
    p_cores: int
    token_pool_size: int
    max_concurrent_seats: int
    remote_exec: tuple[str, ...]
    env: dict[str, str]
    # Every run/export path is minted below this node-local canonical root.
    managed_run_directory: Path = Path("~/.goal-flight/remote-ci-managed")
    required_paths: tuple[str, ...] = ()
    seat_sibling_links: dict[str, str] = field(default_factory=dict)
    min_free_gib: float | None = None


@dataclass(frozen=True)
class BoxPlacement:
    box_name: str
    measured_hostname: str
    peer_address: str


@dataclass(frozen=True)
class AdmissionConfig:
    queue_wait_seconds: float
    max_wait_seconds: float


@dataclass(frozen=True)
class RunnerConfig:
    command: tuple[str, ...]
    test_command: tuple[str, ...]
    env: dict[str, str]
    timeout_seconds: float
    self_cap: int
    pytest_workers_cap: int | None
    self_cap_env: str
    base_collection_option: str
    heavy_command_ids: frozenset[str]
    command_overrides: dict[str, "CommandOverride"]
    command_profiles: dict[str, tuple[str, ...]] = field(default_factory=dict)


@dataclass(frozen=True)
class CommandOverride:
    env_set: dict[str, str]
    env_unset: tuple[str, ...]
    whole_suite: bool = False
    pytest_args: tuple[str, ...] = ()
    wall_timeout_seconds: float | None = None
    exclusive_per_box: bool = False
    command: tuple[str, ...] | None = None

    @property
    def exit_only(self) -> bool:
        return self.command is not None


@dataclass(frozen=True)
class SelectionRules:
    path_prefixes: tuple[str, ...]
    allowed_options: frozenset[str]
    value_options: frozenset[str]
    allowed_option_prefixes: tuple[str, ...]
    require_selector: bool
    max_targeted_files: int


@dataclass(frozen=True)
class ConfigIdentity:
    sha256: str
    mtime_ns: int
    size_bytes: int


@dataclass(frozen=True)
class DaemonConfig:
    path: Path
    queue_dir: Path
    state_dir: Path
    result_dir: Path
    lock_file: Path
    pid_file: Path | None
    poll_seconds: float
    result_tail_kib: int
    boxes: dict[str, BoxConfig]
    admission: AdmissionConfig
    admission_mode: str
    runner: RunnerConfig
    selection: SelectionRules
    # Stable repository id. Slots and result lines are per repo; omitted means
    # "default" so an existing config keeps its current directory.
    repo: str = "default"
    fallback: str = "queue"
    repo_url: str | None = None
    git_push_transport: bool = False
    rsync_source: bool = False
    environment: dict[str, Any] = field(default_factory=lambda: {
        "requirements_file": "requirements-test.txt",
    })
    checkout_basename: str = ""
    receipt_probes: dict[str, dict[str, Any]] = field(default_factory=dict)
    base_overlays: tuple[dict[str, str], ...] = ()
    never_route: tuple[str, ...] = ()
    profile_enabled: bool = False
    local_env: dict[str, str | None] = field(default_factory=dict)
    config_identity: ConfigIdentity | None = None
    config_without_rsync: str | None = field(default=None, repr=False, compare=False)
    deny_boxes: frozenset[str] = field(default_factory=frozenset)

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, path: Path) -> "DaemonConfig":
        pending = [raw]
        while pending:
            value = pending.pop()
            if isinstance(value, Mapping):
                for key, child in value.items():
                    normalized = "".join(
                        character for character in str(key).casefold()
                        if character.isalnum()
                    )
                    if "retention" in normalized or "retainedoutput" in normalized:
                        raise ConfigError(
                            "output retention is unsupported; use the hand-run store regen and score_store lanes"
                        )
                    pending.append(child)
            elif isinstance(value, list):
                pending.extend(value)

        if raw.get("schema") != CONFIG_SCHEMA:
            raise ConfigError(f"config schema must be {CONFIG_SCHEMA}")

        def required(name: str) -> Any:
            if name not in raw:
                raise ConfigError(f"config missing {name}")
            return raw[name]

        paths = _mapping(required("paths"), "paths")
        queue_dir = _absolute_path(paths.get("queue_dir"), "paths.queue_dir")
        state_dir = _absolute_path(paths.get("state_dir"), "paths.state_dir")
        result_dir = _absolute_path(paths.get("result_dir"), "paths.result_dir")

        daemon = _mapping(required("daemon"), "daemon")
        lock_file = _absolute_path(daemon.get("lock_file"), "daemon.lock_file")
        raw_pid = daemon.get("pid_file")
        pid_file = None if raw_pid is None else _absolute_path(raw_pid, "daemon.pid_file")
        poll_seconds = _positive_number(daemon.get("poll_seconds", 5), "daemon.poll_seconds")
        if poll_seconds > 60:
            raise ConfigError("daemon.poll_seconds must be at most 60 seconds")
        result_tail_kib = _positive_int(
            daemon.get("result_tail_kib", DEFAULT_RESULT_TAIL_KIB),
            "daemon.result_tail_kib",
        )
        if result_tail_kib > MAX_RESULT_TAIL_KIB:
            raise ConfigError(
                f"daemon.result_tail_kib must be at most {MAX_RESULT_TAIL_KIB} KiB"
            )

        raw_boxes = _mapping(required("boxes"), "boxes")
        if not raw_boxes:
            raise ConfigError("boxes must not be empty")
        boxes: dict[str, BoxConfig] = {}
        for raw_name, raw_box in raw_boxes.items():
            name = _safe_id(raw_name, "box name")
            box = _mapping(raw_box, f"boxes.{name}")
            if "seat_sibling_link" in box:
                raise ConfigError(
                    f"boxes.{name}.seat_sibling_link is unknown; "
                    "use seat_sibling_links"
                )
            removed = {"token_key", "load_command"} & set(box)
            if removed:
                raise ConfigError(
                    f"obsolete v2 box fields: {', '.join(sorted(removed))}"
                )
            host = _string(box.get("host"), f"boxes.{name}.host")
            python_interpreter = _string(
                box.get("python_interpreter", "/opt/homebrew/bin/python3"),
                f"boxes.{name}.python_interpreter",
            )
            if not Path(python_interpreter).is_absolute():
                raise ConfigError(f"boxes.{name}.python_interpreter must be absolute")
            expected_hostname = _string(
                box.get("expected_hostname"), f"boxes.{name}.expected_hostname"
            )
            remote_exec = _command(box.get("remote_exec"), f"boxes.{name}.remote_exec")
            if "{script}" not in remote_exec:
                raise ConfigError("remote_exec must include a separate {script} argument")
            box_env = _string_map(box.get("env", {}), f"boxes.{name}.env")
            raw_sibling_links = _mapping(
                box.get("seat_sibling_links", {}),
                f"boxes.{name}.seat_sibling_links",
            )
            seat_sibling_links: dict[str, str] = {}
            for link_name, raw_target in raw_sibling_links.items():
                if (not isinstance(link_name, str) or not link_name
                        or link_name in {".", "..", "retained"}
                        or "/" in link_name or "\\" in link_name):
                    raise ConfigError(
                        f"boxes.{name}.seat_sibling_links names must be one safe path component"
                    )
                target = _string(
                    raw_target, f"boxes.{name}.seat_sibling_links.{link_name}",
                )
                seat_sibling_links[link_name] = target
            required_paths = _strings(
                box.get("required_paths", []), f"boxes.{name}.required_paths",
            )
            for required_path in required_paths:
                expanded = _expand_profile_value(
                    required_path, box_env, f"boxes.{name}.required_paths",
                )
                if not Path(expanded).is_absolute():
                    raise ConfigError(
                        f"boxes.{name}.required_paths entries must resolve to absolute paths"
                    )
            token_pool_size = _positive_int(
                box.get("token_pool_size"), f"boxes.{name}.token_pool_size"
            )
            max_concurrent_seats = _nonnegative_int(
                box.get("max_concurrent_seats", token_pool_size),
                f"boxes.{name}.max_concurrent_seats",
            )
            if max_concurrent_seats > token_pool_size:
                raise ConfigError(
                    f"boxes.{name}.max_concurrent_seats cannot exceed token_pool_size"
                )
            for link_name, target in tuple(seat_sibling_links.items()):
                expanded = _expand_profile_value(
                    target, box_env,
                    f"boxes.{name}.seat_sibling_links.{link_name}",
                )
                if not Path(expanded).is_absolute():
                    raise ConfigError(
                        f"boxes.{name}.seat_sibling_links.{link_name} must resolve to an absolute path"
                    )
                seat_sibling_links[link_name] = expanded
            boxes[name] = BoxConfig(
                name=name,
                host=host,
                expected_hostname=expected_hostname,
                python_interpreter=python_interpreter,
                p_cores=_positive_int(box.get("p_cores"), f"boxes.{name}.p_cores"),
                token_pool_size=token_pool_size,
                max_concurrent_seats=max_concurrent_seats,
                remote_exec=remote_exec,
                env=box_env,
                managed_run_directory=(
                    _managed_path(
                        box["managed_run_directory"],
                        f"boxes.{name}.managed_run_directory",
                    ) if "managed_run_directory" in box else
                    Path("~/.goal-flight/remote-ci-managed")
                ),
                required_paths=required_paths,
                seat_sibling_links=seat_sibling_links,
                min_free_gib=(
                    _positive_number(box["min_free_gib"], f"boxes.{name}.min_free_gib")
                    if box.get("min_free_gib") is not None else None
                ),
            )

        deny_boxes = frozenset(
            _safe_id(name, f"deny_boxes[{index}]")
            for index, name in enumerate(
                _strings(raw.get("deny_boxes", []), "deny_boxes")
            )
        )

        raw_admission = required("admission")
        if isinstance(raw_admission, str):
            if raw_admission != "box":
                raise ConfigError('admission string must be "box"')
            admission_mode = "box"
            admission = {}
        else:
            admission_mode = "blocking"
            admission = _mapping(raw_admission, "admission")
        if any(key in admission for key in ("token_directory", "live_cap_file")):
            raise ConfigError("v2 admission state and caps belong under the node managed root")
        admission_config = AdmissionConfig(
            queue_wait_seconds=_positive_number(
                admission.get("queue_wait_seconds", 300),
                "admission.queue_wait_seconds",
            ),
            max_wait_seconds=_positive_number(
                admission.get("max_wait_seconds", 30),
                "admission.max_wait_seconds",
            ),
        )

        runner = _mapping(required("runner"), "runner")
        obsolete = {"watch_command", "collect_command", "cancel_command", "chunk_size", "verbose_option"} & runner.keys()
        if obsolete:
            raise ConfigError(f"obsolete v2 runner fields: {', '.join(sorted(obsolete))}")
        self_cap_env = _string(runner.get("self_cap_env", "GOALFLIGHT_REMOTE_CI_SELF_CAP"), "runner.self_cap_env")
        if not _ENV_RE.fullmatch(self_cap_env):
            raise ConfigError("runner.self_cap_env must be an environment variable name")
        base_collection_option = _string(
            runner.get("base_collection_option", "--continue-on-collection-errors"),
            "runner.base_collection_option",
        )
        command_overrides: dict[str, CommandOverride] = {}
        raw_overrides = _mapping(
            runner.get("command_overrides", {}), "runner.command_overrides",
        )
        for command_id, raw_override in raw_overrides.items():
            try:
                _safe_id(command_id, "runner.command_overrides command id")
            except RemoteCIError as exc:
                raise ConfigError(str(exc)) from exc
            label = f"runner.command_overrides.{command_id}"
            override = _mapping(raw_override, label)
            unknown = override.keys() - {
                "command", "env_set", "env_unset", "whole_suite", "pytest_args",
                "wall_timeout_seconds", "exclusive_per_box",
            }
            if unknown:
                raise ConfigError(f"{label} has unknown keys: {', '.join(sorted(unknown))}")
            env_set = _string_map(override.get("env_set", {}), f"{label}.env_set")
            invalid_env_names = sorted(name for name in env_set if not _ENV_RE.fullmatch(name))
            env_unset = _strings(override.get("env_unset", []), f"{label}.env_unset")
            for name in (*env_set, *env_unset):
                if name.startswith("GOALFLIGHT_REMOTE_CI_"):
                    raise ConfigError(f"{label} cannot override {name}")
            invalid_env_names.extend(name for name in env_unset if not _ENV_RE.fullmatch(name))
            if invalid_env_names:
                raise ConfigError(f"{label} environment names must be valid variable names")
            if len(set(env_unset)) != len(env_unset):
                raise ConfigError(f"{label}.env_unset must not contain duplicates")
            whole_suite = override.get("whole_suite", False)
            exclusive_per_box = override.get("exclusive_per_box", False)
            if not isinstance(whole_suite, bool):
                raise ConfigError(f"{label}.whole_suite must be a boolean")
            if not isinstance(exclusive_per_box, bool):
                raise ConfigError(f"{label}.exclusive_per_box must be a boolean")
            pytest_args = _strings(override.get("pytest_args", []), f"{label}.pytest_args")
            wall_timeout_seconds = (
                _positive_number(
                    override["wall_timeout_seconds"],
                    f"{label}.wall_timeout_seconds",
                ) if "wall_timeout_seconds" in override else None
            )
            if whole_suite and wall_timeout_seconds is None:
                raise ConfigError(
                    f"{label}.wall_timeout_seconds is required for whole_suite commands"
                )
            command = (
                _command(override["command"], f"{label}.command")
                if "command" in override else None
            )
            if command is not None and (
                "pytest" in posixpath.basename(command[0]).lower()
                or _pytest_argument_index(command) is not None
            ):
                raise ConfigError(
                    f"{label}.command cannot run pytest; use the normal pytest runner"
                )
            if command is not None and (whole_suite or pytest_args):
                raise ConfigError(
                    f"{label}.command cannot be combined with whole_suite or pytest_args"
                )
            if command is not None and {
                "GOALFLIGHT_RUN_SHA", "GOALFLIGHT_CANDIDATE_SHA",
                "GOALFLIGHT_BASE_SHA", "GOALFLIGHT_DEFAULT_BRANCH_SHA",
            }.intersection((*env_set, *env_unset)):
                raise ConfigError(
                    f"{label} cannot override command revision environment variables"
                )
            command_overrides[command_id] = CommandOverride(
                env_set, env_unset, whole_suite, pytest_args,
                wall_timeout_seconds, exclusive_per_box, command,
            )

        command_profiles: dict[str, tuple[str, ...]] = {}
        raw_profiles = _mapping(
            runner.get("command_profiles", {}), "runner.command_profiles",
        )
        for command_id, raw_prefix in raw_profiles.items():
            label = f"runner.command_profiles.{command_id}"
            try:
                _safe_id(command_id, "runner.command_profiles command id")
            except RemoteCIError as exc:
                raise ConfigError(str(exc)) from exc
            prefix = _strings(raw_prefix, label, nonempty=True)
            if len(prefix) != 2 or not _is_python_interpreter(prefix[0]):
                raise ConfigError(
                    f"{label} must be a Python interpreter and one checkout-relative script path"
                )
            if prefix[1].startswith("-"):
                raise ConfigError(f"{label} script path must be checkout-relative")
            _profile_file_token(prefix[1], label=f"{label} script path", config=True)
            command_profiles[command_id] = tuple(prefix)
            override = command_overrides.get(command_id)
            if override and (override.whole_suite or override.pytest_args):
                raise ConfigError(
                    f"{label} cannot also use whole_suite or pytest_args overrides"
                )

        runner_env = _string_map(runner.get("env", {}), "runner.env")
        _result_artifact_limit_bytes(runner_env)
        if NO_PROGRESS_TIMEOUT_ENV in runner_env:
            label = f"runner.env.{NO_PROGRESS_TIMEOUT_ENV}"
            try:
                no_progress_timeout = float(runner_env[NO_PROGRESS_TIMEOUT_ENV])
            except ValueError as exc:
                raise ConfigError(f"{label} must be positive and finite") from exc
            _positive_number(no_progress_timeout, label)
        runner_config = RunnerConfig(
            command=_command(runner.get("command"), "runner.command"),
            test_command=_command(runner.get("test_command"), "runner.test_command"),
            env=runner_env,
            timeout_seconds=_positive_number(
                runner.get("timeout_seconds", 7200), "runner.timeout_seconds"
            ),
            self_cap=_positive_int(runner.get("self_cap"), "runner.self_cap"),
            pytest_workers_cap=(
                _positive_int(runner["pytest_workers_cap"], "runner.pytest_workers_cap")
                if "pytest_workers_cap" in runner else None
            ),
            self_cap_env=self_cap_env,
            base_collection_option=base_collection_option,
            heavy_command_ids=frozenset(
                _strings(runner.get("heavy_command_ids", []), "runner.heavy_command_ids")
            ),
            command_overrides=command_overrides,
            command_profiles=command_profiles,
        )

        selection = _mapping(required("selection"), "selection")
        path_prefixes = _strings(
            selection.get("path_prefixes"), "selection.path_prefixes", nonempty=True
        )
        if any(not prefix or prefix.startswith("/") for prefix in path_prefixes):
            raise ConfigError("selection.path_prefixes must be relative non-empty prefixes")
        raw_require_selector = selection.get("require_selector", True)
        if not isinstance(raw_require_selector, bool):
            raise ConfigError("selection.require_selector must be a boolean")
        selection_rules = SelectionRules(
            path_prefixes=path_prefixes,
            allowed_options=frozenset(_strings(selection.get("allowed_options", []), "selection.allowed_options")),
            value_options=frozenset(_strings(selection.get("value_options", []), "selection.value_options")),
            allowed_option_prefixes=_strings(
                selection.get("allowed_option_prefixes", []),
                "selection.allowed_option_prefixes",
            ),
            require_selector=raw_require_selector,
            max_targeted_files=_positive_int(
                selection.get("max_targeted_files", 20),
                "selection.max_targeted_files",
            ),
        )
        if "repo" in raw and raw.get("repo") not in (None, ""):
            repo = _safe_id(raw.get("repo"), "repo")
            if len(repo) > 64:
                raise ConfigError("repo must be at most 64 characters")
        else:
            repo = "default"
        fallback = _string(raw.get("fallback", "queue"), "fallback")
        if fallback not in {"local", "queue", "fail"}:
            raise ConfigError("fallback must be local, queue, or fail")
        local_env = _local_env_map(raw.get("local_env", {}))
        git_push_transport = raw.get("git_push_transport", False)
        if not isinstance(git_push_transport, bool):
            raise ConfigError("git_push_transport must be a boolean")
        rsync_source = raw.get("rsync_source", False)
        if not isinstance(rsync_source, bool):
            raise ConfigError("rsync_source must be a boolean")
        if "environment" in raw and "test_requirements" in raw:
            raise ConfigError("use environment or legacy test_requirements, not both")
        raw_environment = raw.get("environment")
        if raw_environment is None:
            requirements_file = _string(
                raw.get("test_requirements", "requirements-test.txt"),
                "test_requirements",
            )
            environment: dict[str, Any] = {"requirements_file": requirements_file}
        else:
            recipe = _mapping(raw_environment, "environment")
            if set(recipe) == {"requirements_file"}:
                environment = {
                    "requirements_file": _string(
                        recipe["requirements_file"], "environment.requirements_file",
                    ),
                }
            elif set(recipe) == {"requirements"}:
                requirements = _strings(
                    recipe["requirements"], "environment.requirements", nonempty=True,
                )
                if any(item.startswith("-") for item in requirements):
                    raise ConfigError("environment.requirements entries must be package requirements")
                environment = {"requirements": list(requirements)}
            elif ("project_file" in recipe
                  and set(recipe) <= {
                      "project_file", "extras", "base_site_packages", "interpreter",
                  }):
                project_file = _string(recipe["project_file"], "environment.project_file")
                extras = _strings(recipe.get("extras", []), "environment.extras")
                if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", item)
                       for item in extras):
                    raise ConfigError("environment.extras must contain valid package extras")
                environment = {"project_file": project_file, "extras": list(extras)}
                if "interpreter" in recipe:
                    environment["interpreter"] = _string(
                        recipe["interpreter"], "environment.interpreter",
                    )
                if "base_site_packages" in recipe:
                    if "interpreter" not in recipe:
                        raise ConfigError(
                            "environment.interpreter is required when "
                            "environment.base_site_packages is set; add the absolute "
                            "per-box path to the base environment's Python interpreter"
                        )
                    environment["base_site_packages"] = _string(
                        recipe["base_site_packages"], "environment.base_site_packages",
                    )
            elif set(recipe) == {"interpreter", "version_probe"}:
                environment = {
                    "interpreter": _string(
                        recipe["interpreter"], "environment.interpreter",
                    ),
                    "version_probe": list(_command(
                        recipe["version_probe"], "environment.version_probe",
                    )),
                }
            else:
                raise ConfigError(
                    "environment must declare one requirements_file, requirements list, "
                    "project_file with optional extras, base_site_packages, and interpreter, or "
                    "interpreter with version_probe"
                )
        if "requirements_file" in environment:
            requirements_file = environment["requirements_file"]
            if (Path(requirements_file).is_absolute()
                    or ".." in Path(requirements_file).parts):
                raise ConfigError("environment.requirements_file must be repository-relative")
        if "project_file" in environment:
            project_file = Path(environment["project_file"])
            if project_file.is_absolute() or ".." in project_file.parts:
                raise ConfigError("environment.project_file must be repository-relative")
        for box in boxes.values():
            if box.max_concurrent_seats == 0:
                continue
            if "base_site_packages" in environment:
                base_site_packages = _expand_profile_value(
                    environment["base_site_packages"], box.env,
                    "environment.base_site_packages",
                )
                if not Path(base_site_packages).is_absolute():
                    raise ConfigError(
                        "environment.base_site_packages must resolve to an absolute path"
                    )
            if "interpreter" in environment:
                interpreter = _expand_profile_value(
                    environment["interpreter"], box.env, "environment.interpreter",
                )
                if not Path(interpreter).is_absolute():
                    raise ConfigError(
                        "environment.interpreter must resolve to an absolute path"
                    )
            for value in environment.get("version_probe", []):
                _expand_profile_value(value, box.env, "environment.version_probe")

        raw_probes = _mapping(raw.get("receipt_probes", {}), "receipt_probes")
        receipt_probes: dict[str, dict[str, Any]] = {}
        for raw_name, raw_probe in raw_probes.items():
            name = _safe_id(raw_name, "receipt probe name")
            probe = _mapping(raw_probe, f"receipt_probes.{name}")
            if set(probe) - {"command", "expected"}:
                raise ConfigError(f"receipt_probes.{name} accepts only command and expected")
            command = list(_command(probe.get("command"), f"receipt_probes.{name}.command"))
            normalized: dict[str, Any] = {"command": command}
            if "expected" in probe:
                normalized["expected"] = _string(
                    probe["expected"], f"receipt_probes.{name}.expected",
                )
            receipt_probes[name] = normalized
            for box in boxes.values():
                if box.max_concurrent_seats == 0:
                    continue
                for value in command:
                    _expand_profile_value(value, box.env, f"receipt_probes.{name}.command")
                if "expected" in normalized:
                    _expand_profile_value(
                        normalized["expected"], box.env,
                        f"receipt_probes.{name}.expected",
                    )

        raw_overlays = raw.get("base_overlays", [])
        if not isinstance(raw_overlays, list):
            raise ConfigError("base_overlays must be an array")
        base_overlays: list[dict[str, str]] = []
        for index, raw_overlay in enumerate(raw_overlays):
            label = f"base_overlays[{index}]"
            overlay = _mapping(raw_overlay, label)
            if set(overlay) != {"kind", "source", "destination"}:
                raise ConfigError(
                    f"{label} accepts only kind, source, and destination"
                )
            kind = _string(overlay.get("kind"), f"{label}.kind")
            if kind not in {"copy", "symlink"}:
                raise ConfigError(f"{label}.kind must be copy or symlink")
            source = _string(overlay.get("source"), f"{label}.source")
            destination = _string(
                overlay.get("destination"), f"{label}.destination",
            )
            relative = PurePosixPath(destination)
            if (not destination or relative.is_absolute() or "\\" in destination
                    or not relative.parts
                    or any(part in {"", ".", ".."} for part in relative.parts)
                    or relative.parts[0] == ".git"):
                raise ConfigError(
                    f"{label}.destination must be a safe checkout-relative path"
                )
            normalized_overlay = {
                "kind": kind,
                "source": source,
                "destination": relative.as_posix(),
            }
            for box in boxes.values():
                if box.max_concurrent_seats == 0:
                    continue
                expanded = _expand_profile_value(
                    source, box.env, f"{label}.source",
                )
                if not Path(expanded).is_absolute():
                    raise ConfigError(f"{label}.source must resolve to an absolute path")
            base_overlays.append(normalized_overlay)

        checkout_basename = raw.get("checkout_basename", "")
        if (not isinstance(checkout_basename, str)
                or (checkout_basename and not checkout_basename.strip())):
            raise ConfigError("checkout_basename must be a string")
        if checkout_basename and (
            checkout_basename in {".", ".."}
            or "/" in checkout_basename
            or "\\" in checkout_basename
        ):
            raise ConfigError("checkout_basename must be one directory name")
        if checkout_basename == "retained":
            raise ConfigError(
                "checkout_basename 'retained' conflicts with preserved legacy seat data"
            )
        for box in boxes.values():
            if box.seat_sibling_links and not checkout_basename:
                raise ConfigError(
                    f"boxes.{box.name}.seat_sibling_links requires checkout_basename"
                )
            if checkout_basename in box.seat_sibling_links:
                raise ConfigError(
                    f"boxes.{box.name}.seat_sibling_links cannot use checkout_basename"
                )
        never_route = _strings(raw.get("never_route", []), "never_route")
        profile_root = path.parent.parent if path.parent.name == ".goal-flight" else path.parent
        _validate_never_route_entries(never_route, profile_root)
        repo_url_raw = raw.get("repo_url")
        repo_url = None if repo_url_raw is None else _string(repo_url_raw, "repo_url")
        profile_enabled = (
            raw_environment is not None
            or environment != {"requirements_file": "requirements-test.txt"}
            or bool(checkout_basename)
            or bool(receipt_probes)
            or bool(base_overlays)
            or bool(never_route)
            or any(box.required_paths for box in boxes.values())
            or runner_config.pytest_workers_cap is not None
        )
        if profile_enabled:
            if runner_config.pytest_workers_cap is not None:
                runner_config = replace(
                    runner_config,
                    command=_cap_profile_pytest_workers(
                        runner_config.command, runner_config.pytest_workers_cap,
                        label="runner.command", config=True,
                    ),
                    test_command=_cap_profile_pytest_workers(
                        runner_config.test_command, runner_config.pytest_workers_cap,
                        label="runner.test_command", config=True,
                    ),
                )
            _validate_profile_runner_template(
                runner_config.command, label="runner.command",
            )
            _validate_profile_runner_template(
                runner_config.test_command, label="runner.test_command",
            )
            if runner_config.base_collection_option not in _PROFILE_VALUELESS_FLAGS:
                raise ConfigError(
                    "profile runner.base_collection_option must be an allowlisted value-less flag"
                )
            if "requirements" in environment:
                for requirement in environment["requirements"]:
                    if not _is_fully_pinned_requirement(requirement):
                        raise ConfigError(
                            "profile environment.requirements entries must use exact == pins"
                        )
            elif "requirements_file" in environment:
                _validate_profile_requirement_file(path, environment["requirements_file"])
            if (any(box.required_paths for box in boxes.values())
                    and not receipt_probes):
                raise ConfigError(
                    "profile required_paths need expected receipt_probes for identity checks"
                )
            if any("expected" not in probe for probe in receipt_probes.values()):
                raise ConfigError(
                    "profile receipt_probes must declare expected output for admission pins"
                )
        return cls(
            path=path,
            queue_dir=queue_dir,
            state_dir=state_dir,
            result_dir=result_dir,
            lock_file=lock_file,
            pid_file=pid_file,
            poll_seconds=poll_seconds,
            result_tail_kib=result_tail_kib,
            boxes=boxes,
            admission=admission_config,
            admission_mode=admission_mode,
            runner=runner_config,
            selection=selection_rules,
            repo=repo,
            fallback=fallback,
            repo_url=repo_url,
            git_push_transport=git_push_transport,
            rsync_source=rsync_source,
            environment=environment,
            checkout_basename=checkout_basename,
            receipt_probes=receipt_probes,
            base_overlays=tuple(base_overlays),
            never_route=never_route,
            profile_enabled=profile_enabled,
            local_env=local_env,
            deny_boxes=deny_boxes,
        )


def _read_config_snapshot(path: Path) -> tuple[bytes, ConfigIdentity]:
    try:
        with path.open("rb") as source:
            before = os.fstat(source.fileno())
            contents = source.read()
            after = os.fstat(source.fileno())
        # Atomic replacement can leave the descriptor stable after the path moves.
        current_path = path.stat()
    except OSError as exc:
        raise ConfigError(f"cannot read config {path}: {exc}") from exc
    before_state = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
    after_state = (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)
    path_state = (current_path.st_dev, current_path.st_ino)
    if (before_state != after_state or len(contents) != after.st_size
            or path_state != (after.st_dev, after.st_ino)):
        raise ConfigError(f"config {path} changed while it was being read")
    return contents, ConfigIdentity(
        sha256=hashlib.sha256(contents).hexdigest(),
        mtime_ns=after.st_mtime_ns,
        size_bytes=after.st_size,
    )


def _read_config_identity(path: Path) -> ConfigIdentity:
    return _read_config_snapshot(path)[1]


def _decode_config(contents: bytes, path: Path) -> dict[str, Any]:
    try:
        raw = json.loads(contents.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ConfigError(f"cannot read config {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("config root must be an object")
    return raw


def _config_without_rsync(raw: Mapping[str, Any]) -> str:
    return json.dumps({key: value for key, value in raw.items() if key != "rsync_source"},
                      sort_keys=True)


def load_config(path: str | os.PathLike[str]) -> DaemonConfig:
    config_path = Path(path).expanduser().resolve()
    contents, identity = _read_config_snapshot(config_path)
    raw = _decode_config(contents, config_path)
    return replace(
        DaemonConfig.from_mapping(raw, path=config_path),
        config_identity=identity,
        config_without_rsync=_config_without_rsync(raw),
    )


def admission_poll_interval(queue_wait_seconds: float, poll_seconds: float) -> float:
    """How often to retry a free token.

    queue_wait_seconds is the caller's patience, not the sleep. Sleeping that
    long (and the same interval on the node) left a freed token idle for minutes.
    Poll at least once a second, sooner when either configured interval is shorter.
    """
    return min(queue_wait_seconds, poll_seconds, 1.0)


def _ssh_control_path(box_name: str, remote_exec: Sequence[str],
                      control_dir: Path, pinned_host: str | None = None, *,
                      transport_box: BoxConfig | None = None) -> Path | None:
    transport_digest = None
    if transport_box is not None:
        transport = {
            "host": transport_box.host,
            "remote_exec": transport_box.remote_exec,
            "env": transport_box.env,
            "expected_hostname": transport_box.expected_hostname,
        }
        transport_digest = hashlib.sha256(json.dumps(
            transport, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ).encode("ascii")).hexdigest()
    identity = json.dumps(
        (box_name, tuple(remote_exec), pinned_host, transport_digest),
        separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")
    name = hashlib.sha256(identity).hexdigest()[:16]
    path = control_dir / name
    return path if len(os.fsencode(path)) < SSH_CONTROL_PATH_LIMIT else None


def _ssh_option(name: str, value: str) -> str:
    """Build an ssh -o value without treating its percent signs as tokens."""
    return f"-o{name}={value.replace('%', '%%')}"


def _ssh_control_directory_problem(info: Any, expected_uid: int) -> str | None:
    if stat.S_ISLNK(info.st_mode):
        return "directory is a symlink"
    if not stat.S_ISDIR(info.st_mode):
        return "path is not a directory"
    if info.st_uid != expected_uid:
        return f"directory owner uid {info.st_uid} is not {expected_uid}"
    permissions = stat.S_IMODE(info.st_mode)
    if permissions != 0o700:
        return f"directory permissions {permissions:04o} are not private mode 0700"
    return None


class RemoteNode:
    """One transport primitive; all admission operations execute on the node."""

    def __init__(self, box: BoxConfig, admission: AdmissionConfig, executor: Any,
                 *, poll_seconds: float, result_tail_bytes: int,
                 control_dir: Path, helper_source: bytes,
                 pinned_host: str | None = None,
                 config_path: Path | None = None) -> None:
        self.box, self.admission, self.executor = box, admission, executor
        self.poll_seconds = poll_seconds
        self.result_tail_bytes = result_tail_bytes
        self.control_dir = control_dir
        self.helper_source = helper_source
        self.pinned_host = pinned_host
        self.config_path = config_path
        self.pinned_host_key_alias: str | None = None
        self._mux_cooldown_until: dict[str, float] = {}
        self._mux_state_lock = threading.Lock()

    def _ssh_effective_config(
        self, *, pinned_host: str | None = None,
    ) -> dict[str, tuple[str, ...]]:
        command = self.box.remote_exec
        try:
            host_index = command.index("{host}")
        except ValueError as exc:
            raise RemoteCIError(
                "configured SSH command cannot identify the destination"
            ) from exc
        values = {"box": self.box.name, "host": self.box.host}
        options_before_host = expand_command(command[1:host_index], values)
        options_after_host = []
        for token in command[host_index + 1:]:
            if "{script}" in token:
                break
            options_after_host.extend(expand_command((token,), values))
        probe = [
            command[0],
            *((_ssh_option("HostName", pinned_host),) if pinned_host is not None else ()),
            *options_before_host,
            "-G", self.box.host,
            *options_after_host,
        ]
        try:
            result = subprocess.run(
                probe, capture_output=True, text=True,
                env={**os.environ, **self.box.env}, timeout=10,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise RemoteCIError(
                f"cannot resolve SSH host-key identity for {self.box.name}: {exc}"
            ) from exc
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "ssh -G failed").strip()
            raise RemoteCIError(
                f"cannot resolve SSH host-key identity config for {self.box.name}: "
                f"{detail}"
            )
        options: dict[str, list[str]] = {}
        for line in result.stdout.splitlines():
            parts = line.split(None, 1)
            if len(parts) == 2:
                options.setdefault(parts[0].lower(), []).append(parts[1].strip())
        return {key: tuple(values) for key, values in options.items()}

    def _configured_ssh_host_key_name(
        self, unpinned: Mapping[str, tuple[str, ...]],
    ) -> str:
        lookup_name = next(iter(unpinned.get("hostkeyalias", ())), None)
        if not lookup_name or lookup_name.lower() == "none":
            hostname = next(iter(unpinned.get("hostname", ())), None)
            port = next(iter(unpinned.get("port", ())), None)
            if not hostname or hostname.lower() == "none":
                lookup_name = None
            elif not port or not port.isdecimal() or not 1 <= int(port) <= 65535:
                lookup_name = None
            elif int(port) == 22:
                lookup_name = hostname
            else:
                lookup_name = f"[{hostname}]:{port}"
        if (not lookup_name or lookup_name.lower() == "none"
                or any(character.isspace() or ord(character) < 32
                       for character in lookup_name)):
            raise RemoteCIError(
                f"ssh -G returned no usable host-key identity for {self.box.name}"
            )
        return lookup_name

    def with_pinned_host(self, host: str) -> "RemoteNode":
        try:
            address = ipaddress.ip_address(host).compressed
        except (TypeError, ValueError) as exc:
            raise RemoteCIError("measured peer address is not an IP address") from exc
        host_key_alias = None
        if Path(self.box.remote_exec[0]).name == "ssh":
            if self.pinned_host == address and self.pinned_host_key_alias:
                host_key_alias = self.pinned_host_key_alias
            else:
                unpinned = self._ssh_effective_config()
                pinned = self._ssh_effective_config(pinned_host=address)
                overridden_options = {
                    "hostname", "hostkeyalias", "controlpath", "controlmaster",
                    "controlpersist",
                }
                for key in sorted((set(unpinned) | set(pinned)) - overridden_options):
                    if unpinned.get(key) != pinned.get(key):
                        raise RemoteCIError(
                            f"pinning SSH destination changes effective option {key} "
                            f"for {self.box.name}; refusing to pin"
                        )
                host_key_alias = self._configured_ssh_host_key_name(unpinned)
        node = copy.copy(self)
        node.pinned_host = address
        node.pinned_host_key_alias = host_key_alias
        return node

    def _host_template_value(self) -> str:
        command = self.box.remote_exec
        if Path(command[0]).name == "ssh":
            return self.box.host
        if self.pinned_host is not None:
            if "{host}" not in command:
                raise RemoteCIError(
                    "configured remote command cannot honor the measured host pin"
                )
            return self.pinned_host
        return self.box.host

    def _command_template(
        self, *, disable_multiplexing: bool = False,
        require_pinned_host: bool = False,
    ) -> tuple[str, ...]:
        command = self.box.remote_exec
        is_ssh = Path(command[0]).name == "ssh"
        if require_pinned_host and is_ssh and not disable_multiplexing:
            raise RemoteCIError("bulk SSH transport must disable multiplexing")
        if require_pinned_host and is_ssh and self.pinned_host is None:
            raise RemoteCIError("bulk SSH transport requires a measured host pin")
        if not is_ssh:
            return command
        if self.pinned_host:
            if not self.pinned_host_key_alias:
                raise RemoteCIError("pinned SSH transport has no host-key identity")
            pin = (
                _ssh_option("HostName", self.pinned_host),
                f"-oHostKeyAlias={self.pinned_host_key_alias}",
            )
        else:
            pin = ()
        no_multiplexing = (
            command[0],
            *pin,
            "-oControlMaster=no",
            "-oControlPersist=no",
            "-oControlPath=none",
            *command[1:],
        )
        if disable_multiplexing:
            return no_multiplexing
        control_path = _ssh_control_path(
            self.box.name, command, self.control_dir, self.pinned_host,
            transport_box=self.box,
        )
        if control_path is None:
            _LOG.warning(
                "SSH ControlPath exceeds %s bytes; disabling SSH multiplexing",
                SSH_CONTROL_PATH_LIMIT - 1,
            )
            return no_multiplexing
        control_path_option = _ssh_option("ControlPath", str(control_path))
        with self._mux_state_lock:
            cooldown_until = self._mux_cooldown_until.get(control_path_option)
            if cooldown_until is not None:
                if time.monotonic() < cooldown_until:
                    return no_multiplexing
                del self._mux_cooldown_until[control_path_option]
        try:
            try:
                self.control_dir.mkdir(mode=0o700)
            except FileExistsError:
                pass
            info = os.lstat(self.control_dir)
            problem = _ssh_control_directory_problem(info, os.geteuid())
            if problem:
                raise ValueError(problem)
        except OSError as exc:
            _LOG.warning(
                "cannot prepare SSH control directory %s (%s); disabling SSH multiplexing",
                self.control_dir, exc,
            )
            return no_multiplexing
        except ValueError as exc:
            _LOG.warning(
                "SSH control directory %s is unsafe (%s); disabling SSH multiplexing",
                self.control_dir, exc,
            )
            return no_multiplexing
        options = (
            "-oControlMaster=auto",
            "-oControlPersist=5m",
            control_path_option,
            # Five-second keepalives with two missed replies expire a dead peer
            # in about 10 seconds instead of leaving the master idle indefinitely.
            f"-oServerAliveInterval={SSH_MUX_SERVER_ALIVE_INTERVAL_SECONDS}",
            f"-oServerAliveCountMax={SSH_MUX_SERVER_ALIVE_COUNT_MAX}",
        )
        return (command[0], *pin, *options, *command[1:])

    @staticmethod
    def _has_node_response_frame(stdout: str) -> bool:
        if not stdout.strip():
            return False
        try:
            response = json.loads(stdout)
        except (ValueError, TypeError):
            return False
        return (
            isinstance(response, dict)
            and "protocol_version" in response
            and "result" in response
        )

    def _mux_refusal_payload_did_not_run(self, result: CommandResult) -> bool:
        if result.timed_out:
            return False
        message = result.stderr.casefold()
        if "session open refused by peer" not in message:
            return False
        if self._has_node_response_frame(result.stdout):
            return False
        if (
            "traceback (most recent call last):" in message
            or "node rejected request:" in message
        ):
            return False
        # The shell emits this after treating the configured interpreter path
        # as $0; a started Python process cannot emit this line-number form.
        shell_error = re.search(
            rf"(?m)^{re.escape(self.box.python_interpreter)}: line [0-9]+: "
            r"Command:: command not found\r?$",
            result.stderr,
        )
        return result.returncode == 255 or shell_error is not None

    def _mux_transport_failed(
        self, template: Sequence[str], result: CommandResult,
    ) -> bool:
        if "-oControlMaster=auto" not in template:
            return False
        if result.timed_out:
            return True
        message = result.stderr.casefold()
        if "session open refused by peer" in message:
            return self._mux_refusal_payload_did_not_run(result)
        if result.returncode != 255:
            return False
        return any(signature in message for signature in (
            "mm_send_fd",
            "sendmsg(2): message too long",
            "mux_client_request_session",
            "send fds failed",
            "control socket connect(",
        ))

    def _ssh_mux_control_argv(
        self, template: Sequence[str], operation: str,
    ) -> list[str]:
        """Build an SSH control command with the session's exact socket/options."""
        values = {"box": self.box.name, "host": self._host_template_value()}
        command = self.box.remote_exec
        host_index = command.index("{host}")
        mux_index = template.index("-oControlMaster=auto")
        pin = template[1:mux_index]
        control_options = [
            value for value in template[mux_index:]
            if value.startswith((
                "-oControlMaster=", "-oControlPersist=", "-oControlPath=",
                "-oServerAliveInterval=", "-oServerAliveCountMax=",
            ))
        ]
        user_options = list(command[1:host_index])
        for value in command[host_index + 1:]:
            if "{script}" in value:
                break
            user_options.append(value)
        return [
            template[0], *pin, *control_options,
            *expand_command(user_options, values), "-O", operation, values["host"],
        ]

    def _mux_retry_allowed(
        self, template: Sequence[str], result: CommandResult, *, idempotent: bool,
    ) -> bool:
        if not self._mux_transport_failed(template, result):
            return False
        if result.timed_out:
            # A timeout may mean a non-idempotent operation reached the node.
            return idempotent
        if idempotent:
            return True
        if result.returncode != 255:
            return False
        message = result.stderr.casefold()
        return any(signature in message for signature in (
            "mm_send_fd",
            "send fds failed",
            "message too long",
            "mux_client_request_session: write packet",
            "session request failed: session open refused by peer",
        ))

    @staticmethod
    def _mux_retry_timeout(
        timeout: float, deadline: float | None,
    ) -> float | None:
        if deadline is None:
            return timeout
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        return min(timeout, remaining)

    def _run_transport_command(
        self, script: str, *, timeout: float, deadline: float | None = None,
        input_data: bytes | None = None, input_stream: BinaryIO | None = None,
        idempotent: bool,
        disable_multiplexing: bool = False,
        require_pinned_host: bool = False,
    ) -> CommandResult:
        values = {"box": self.box.name, "host": self._host_template_value()}
        env = {**os.environ, **self.box.env}
        template = self._command_template(
            disable_multiplexing=disable_multiplexing,
            require_pinned_host=require_pinned_host,
        )
        argv = expand_command(template, values, script=[script])
        if input_data is not None and input_stream is not None:
            raise ValueError("input_data and input_stream are mutually exclusive")
        executor_kwargs = {}
        if input_data is not None:
            executor_kwargs["input_data"] = input_data
        if input_stream is not None:
            executor_kwargs["input_stream"] = input_stream
        try:
            input_stream_position = input_stream.tell() if input_stream else None
        except (OSError, ValueError):
            input_stream_position = None
        if deadline is None:
            deadline = time.monotonic() + timeout

        control_path_option = next((
            value for value in template
            if value.startswith("-oControlPath=")
        ), None)
        control_path = (
            Path(control_path_option.partition("=")[2].replace("%%", "%"))
            if control_path_option is not None else None
        )
        checked_existing_master = False
        try:
            master_socket_exists = (
                "-oControlMaster=auto" in template
                and control_path is not None
                and stat.S_ISSOCK(control_path.lstat().st_mode)
            )
        except OSError:
            master_socket_exists = False
        if master_socket_exists:
            # Probe the control socket itself, not command duration: this detects
            # a stuck master without cutting short a healthy but slow remote RPC.
            check_timeout = self._mux_retry_timeout(
                min(SSH_MUX_CONTROL_COMMAND_TIMEOUT_SECONDS, timeout), deadline,
            )
            if check_timeout is None:
                return CommandResult(
                    124, "", "transport deadline expired before SSH master check", True,
                )
            try:
                check_result = self.executor(
                    self._ssh_mux_control_argv(template, "check"),
                    env, check_timeout,
                )
            except (OSError, RemoteCIError, subprocess.SubprocessError) as exc:
                check_result = CommandResult(255, "", str(exc))
            if check_result.timed_out or check_result.returncode != 0:
                if control_path_option is not None:
                    with self._mux_state_lock:
                        self._mux_cooldown_until[control_path_option] = (
                            time.monotonic() + SSH_MUX_COOLDOWN_SECONDS
                        )
                _LOG.warning(
                    "SSH mux master check failed for %s; stopping it and using a fresh connection",
                    self.box.name,
                )
                stop_timeout = self._mux_retry_timeout(
                    min(SSH_MUX_CONTROL_COMMAND_TIMEOUT_SECONDS, timeout), deadline,
                )
                if stop_timeout is not None:
                    try:
                        # OpenSSH mux.c's stop handler unlinks ControlPath, so
                        # auto can create a fresh master there after cooldown.
                        self.executor(
                            # OpenSSH ssh(1): "Request the master to stop accepting further multiplexing requests."
                            self._ssh_mux_control_argv(template, "stop"),
                            env, stop_timeout,
                        )
                    except (OSError, RemoteCIError, subprocess.SubprocessError) as exc:
                        _LOG.debug(
                            "SSH mux master stop failed for %s: %s", self.box.name, exc,
                        )
                retry_timeout = self._mux_retry_timeout(timeout, deadline)
                if retry_timeout is None:
                    return check_result
                fallback_argv = expand_command(
                    self._command_template(disable_multiplexing=True), values,
                    script=[script],
                )
                return self.executor(
                    fallback_argv, env, retry_timeout, **executor_kwargs,
                )
            checked_existing_master = True

        attempt_timeout = (
            self._mux_retry_timeout(timeout, deadline)
            if checked_existing_master else timeout
        )
        if attempt_timeout is None:
            return CommandResult(124, "", "transport deadline expired before SSH command", True)
        result = self.executor(argv, env, attempt_timeout, **executor_kwargs)
        if (
            result.timed_out
            and checked_existing_master
            and "-oControlMaster=auto" in template
        ):
            if control_path_option is not None:
                cooldown_until = time.monotonic() + SSH_MUX_COOLDOWN_SECONDS
                with self._mux_state_lock:
                    self._mux_cooldown_until[control_path_option] = cooldown_until
                _LOG.warning(
                    "SSH mux timed out for %s; bypassing this control path for 5 minutes",
                    self.box.name,
                )
        if not self._mux_retry_allowed(template, result, idempotent=idempotent):
            if (
                not idempotent
                and "-oControlMaster=auto" in template
                and self._mux_refusal_payload_did_not_run(result)
            ):
                raise RemoteTransportError(
                    "SSH transport failed: Session open refused by peer "
                    "before the node command ran"
                )
            return result
        retry_timeout = self._mux_retry_timeout(timeout, deadline)
        if retry_timeout is None:
            return result
        _LOG.warning(
            "SSH mux transport failed for %s; retrying without multiplexing",
            self.box.name,
        )
        fallback_argv = expand_command(
            self._command_template(disable_multiplexing=True), values,
            script=[script],
        )
        if input_stream is not None:
            if input_stream_position is None:
                return result
            try:
                input_stream.seek(input_stream_position)
            except (OSError, ValueError):
                return result
        return self.executor(
            fallback_argv, env, retry_timeout, **executor_kwargs,
        )

    def _invoke(
        self, payload: Mapping[str, Any], source: bytes | None = None, *,
        timeout: float = 30, deadline: float | None = None,
        idempotent: bool, disable_multiplexing: bool = False,
        require_pinned_host: bool = False,
    ) -> CommandResult:
        encoded = base64.b64encode(
            json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
        ).decode("ascii")
        script = (
            shlex.quote(self.box.python_interpreter) + " -c "
            + shlex.quote(_REMOTE_NODE_LAUNCHER) + " " + shlex.quote(encoded)
        )
        if source is not None:
            script += " --install-helper-from-stdin"
        return self._run_transport_command(
            script, timeout=timeout, deadline=deadline, input_data=source,
            idempotent=idempotent, disable_multiplexing=disable_multiplexing,
            require_pinned_host=require_pinned_host,
        )

    def _invoke_streamed_bundle(
        self, payload: Mapping[str, Any], bundle_path: Path, *, operation: str,
        timeout: float,
    ) -> tuple[CommandResult, int]:
        header = json.dumps(
            payload, separators=(",", ":"), sort_keys=True,
        ).encode()
        source = self.helper_source
        magic = f"GFRCI-{operation.upper()}-STREAM/1\n".encode()
        prefix = (
            magic
            + len(header).to_bytes(8, "big") + header
            + len(source).to_bytes(8, "big") + source
        )
        script = (
            shlex.quote(self.box.python_interpreter) + " -c "
            + shlex.quote(_REMOTE_NODE_LAUNCHER) + f" --stream-{operation}"
        )
        argv = expand_command(
            self._command_template(
                disable_multiplexing=True, require_pinned_host=True,
            ),
            {"box": self.box.name, "host": self._host_template_value()},
            script=[script],
        )
        env = {**os.environ, **self.box.env}
        try:
            with bundle_path.open("rb") as bundle:
                result = self.executor(
                    argv, env, timeout,
                    input_stream=_SubmitBodyStream(prefix, bundle),
                )
            return result, len(prefix)
        except OSError as exc:
            raise RemoteCIError(f"could not stream candidate bundle: {exc}") from exc

    def _invoke_streamed_submit(
        self, payload: Mapping[str, Any], bundle_path: Path, *, timeout: float,
    ) -> tuple[CommandResult, int]:
        return self._invoke_streamed_bundle(
            payload, bundle_path, operation="submit", timeout=timeout,
        )

    def _invoke_streamed_env_check(
        self, payload: Mapping[str, Any], bundle_path: Path, *, timeout: float,
    ) -> tuple[CommandResult, int]:
        return self._invoke_streamed_bundle(
            payload, bundle_path, operation="env-check", timeout=timeout,
        )

    def rsync_source(
        self, upload: Path, paths: Sequence[Path], *, timeout: float, manifest: Path | None = None,
    ) -> int:
        template = self._command_template(disable_multiplexing=True, require_pinned_host=True)
        if (Path(template[0]).name != "ssh" or template[-2:] != ("{host}", "{script}")
                or re.fullmatch(r"/[a-zA-Z0-9/._-]+", str(upload)) is None):
            raise RemoteCIError("configured route cannot carry rsync")
        host = self._host_template_value()
        shell = shlex.join(expand_command(template[:-2], {"host": host, "box": self.box.name}))
        target = upload / "checkout" if manifest is not None else upload
        options = []
        if manifest is not None:
            options = ["--ignore-times", f"--files-from={manifest}", "--from0"]
        result = self.executor(
            ["rsync", "-a", "--stats", "-e", shell, f"--rsync-path={upload / 'receive'}",
             *options, *(f"{path}/" if manifest is not None else str(path) for path in paths),
             f"{host}:{target}/"],
            {**os.environ, **self.box.env, "LC_ALL": "C"}, timeout,
        )
        if result.returncode or result.timed_out:
            raise RemoteCIError(f"rsync transfer failed: {result.stderr.strip()}")
        count = re.search(r"(?:Total sent|Total bytes sent):[ \t]*([\d,]+)", result.stdout, re.IGNORECASE)
        if count is None:
            raise RemoteCIError("rsync did not report bytes sent")
        return int(count[1].replace(",", ""))

    def call(self, operation: str, *, _transport_timeout: float | None = None,
             _disable_multiplexing: bool = False, **values: Any) -> Any:
        bundle_path = None
        bundle_size = None
        bundle_transfer_budget = None
        if operation in {"env-check", "submit"} and "rsync_source_id" not in values:
            raw_bundle_path = values.pop("candidate_bundle_path", None)
            if raw_bundle_path is None:
                raise RemoteCIError(
                    f"{operation} requires a local candidate_bundle_path"
                )
            try:
                bundle_path = Path(raw_bundle_path)
                bundle_info = bundle_path.stat()
            except (OSError, TypeError, ValueError) as exc:
                raise RemoteCIError(f"cannot read candidate bundle: {exc}") from exc
            if not stat.S_ISREG(bundle_info.st_mode):
                raise RemoteCIError("candidate bundle must be a regular file")
            if bundle_info.st_size > MAX_SUBMIT_BUNDLE_BYTES:
                raise RemoteCIBundleTooLargeError(
                    f"candidate bundle exceeds the {MAX_SUBMIT_BUNDLE_BYTES // (1024 * 1024)} MiB limit"
                )
            if bundle_info.st_size < 1:
                raise RemoteCIError("candidate bundle is empty")
            bundle_size = bundle_info.st_size
            bundle_transfer_budget = _bundle_transfer_timeout_seconds(bundle_size)
            values["candidate_bundle_stream"] = True
            values["candidate_bundle_size"] = bundle_size
            digest = hashlib.sha256()
            try:
                with bundle_path.open("rb") as bundle:
                    while chunk := bundle.read(64 * 1024):
                        digest.update(chunk)
            except OSError as exc:
                raise RemoteCIError(f"cannot hash candidate bundle: {exc}") from exc
            values["candidate_bundle_sha256"] = digest.hexdigest()
        if _transport_timeout is None:
            if operation == "env-check":
                setup_timeout = values.get("timeout", 30)
                if (isinstance(setup_timeout, bool)
                        or not isinstance(setup_timeout, (int, float))
                        or not math.isfinite(setup_timeout) or setup_timeout <= 0):
                    raise RemoteCIError("env-check timeout must be positive and finite")
                _transport_timeout = (
                    (bundle_transfer_budget or 0) + setup_timeout
                    + REMOTE_TRANSPORT_ALLOWANCE_SECONDS
                )
            elif operation == "submit" and bundle_path is not None:
                _transport_timeout = (
                    bundle_transfer_budget + REMOTE_TRANSPORT_ALLOWANCE_SECONDS
                )
            elif operation == "gc":
                # Allow the node's 120s repo pass and 45s run-body pass to finish.
                _transport_timeout = 180
            else:
                _transport_timeout = 30
        transport_timeout = _transport_timeout
        transport_deadline = time.monotonic() + max(0.0, _transport_timeout)

        def remaining_timeout() -> float:
            remaining = transport_deadline - time.monotonic()
            if remaining <= 0:
                raise RemoteTransportTimeoutError(
                    f"remote {operation} exceeded its transport deadline"
                )
            return remaining

        source = self.helper_source
        idempotent = operation in {
            "health", "list", "status", "watch", "fetch", "cordon-status",
            "cordon", "uncordon",
        }
        disable_multiplexing = _disable_multiplexing or operation in {
            "fetch", "submit", "env-check",
        }
        require_pinned_host = operation in {"fetch", "submit", "env-check"}
        bundle_transfer_started = time.monotonic() if bundle_path is not None else None
        bundle_stream_prefix_size = 0
        payload = {
            "operation": operation, "box": self.box.name,
            "managed_root": str(self.box.managed_run_directory),
            "p_cores": self.box.p_cores, "token_pool_size": self.box.token_pool_size,
            "poll_seconds": admission_poll_interval(
                self.admission.queue_wait_seconds, self.poll_seconds
            ),
            "controller_poll_seconds": self.poll_seconds,
            "queue_wait_seconds": self.admission.max_wait_seconds,
            "result_tail_bytes": self.result_tail_bytes,
            "python_interpreter": self.box.python_interpreter,
            "node_path": self.box.env.get("PATH"),
            **values,
        }
        payload["protocol_version"] = NODE_PROTOCOL_VERSION
        payload["helper_sha256"] = hashlib.sha256(source).hexdigest()
        payload["helper_size_bytes"] = len(source)
        if bundle_path is not None:
            invoke_stream = (
                self._invoke_streamed_submit if operation == "submit"
                else self._invoke_streamed_env_check
            )
            result, bundle_stream_prefix_size = invoke_stream(
                payload, bundle_path, timeout=remaining_timeout(),
            )
        else:
            result = self._invoke(
                payload, timeout=remaining_timeout(), deadline=transport_deadline,
                idempotent=idempotent,
                disable_multiplexing=disable_multiplexing,
                require_pinned_host=require_pinned_host,
            )
        bundle_transfer = None
        bundle_transfer_elapsed = None
        if bundle_path is not None:
            bundle_transfer_elapsed = time.monotonic() - bundle_transfer_started
            bytes_sent = max(
                0, result.input_bytes_sent - bundle_stream_prefix_size,
            )
            bundle_transfer = _bundle_transfer_metrics(
                bytes_sent, bundle_transfer_elapsed,
                not result.timed_out and result.returncode == 0
                and bytes_sent == bundle_size,
                bundle_bytes=bundle_size,
            )
        parsed: Any = None
        if not result.timed_out and result.stdout.strip():
            try:
                parsed = json.loads(result.stdout)
            except (ValueError, TypeError):
                parsed = None
        if (result.returncode == NODE_HELPER_INSTALL_REQUIRED
                and isinstance(parsed, dict)
                and parsed.get("bootstrap") == "install-required"):
            if operation == "env-check" and bundle_path is not None:
                result, bundle_stream_prefix_size = self._invoke_streamed_env_check(
                    payload, bundle_path, timeout=remaining_timeout(),
                )
            else:
                result = self._invoke(
                    payload, source, timeout=remaining_timeout(),
                    deadline=transport_deadline, idempotent=idempotent,
                    disable_multiplexing=disable_multiplexing,
                    require_pinned_host=require_pinned_host,
                )
            parsed = None
            if not result.timed_out and result.stdout.strip():
                try:
                    parsed = json.loads(result.stdout)
                except (ValueError, TypeError):
                    parsed = None
            if (result.returncode == NODE_HELPER_INSTALL_REQUIRED
                    and isinstance(parsed, dict)
                    and parsed.get("bootstrap") == "install-required"):
                observed = parsed.get("observed_sha256")
                raise RemoteCIError(
                    "remote CI helper install could not be verified "
                    f"(expected {payload['helper_sha256']}, observed {observed!r})"
                )
        if isinstance(parsed, dict) and "protocol_version" in parsed:
            version = parsed["protocol_version"]
            if version != NODE_PROTOCOL_VERSION:
                raise RemoteCIError(
                    f"remote CI protocol mismatch: expected {NODE_PROTOCOL_VERSION}, "
                    f"received {version!r}; refusing legacy response"
                )
            value = parsed.get("result")
            if isinstance(value, (dict, list)):
                if operation == "submit" and isinstance(value, dict):
                    value = dict(value)
                    value["_bundle_transfer_metrics"] = bundle_transfer
                return value
            raise RemoteCIError("remote CI protocol v5 response has no object or list result")
        if isinstance(parsed, (dict, list)):
            raise RemoteCIError(
                f"remote CI protocol mismatch: expected {NODE_PROTOCOL_VERSION}, "
                "received an unversioned legacy response; refusing legacy full-body behavior"
            )
        if result.timed_out:
            if operation == "submit" and bundle_path is not None:
                raise RemoteTransportTimeoutError(
                    "bundle transfer deadline exceeded "
                    f"(bundle={bundle_size} bytes, elapsed={bundle_transfer_elapsed:.3f}s, "
                    f"budget={bundle_transfer_budget:g}s; "
                    f"transport timeout={transport_timeout:g}s): {result.stderr.strip()}"
                )
            raise RemoteTransportTimeoutError(
                f"node {operation} failed: {result.stderr.strip()}"
            )
        if result.returncode != 0:
            stderr = result.stderr.strip()
            if "shared box policy differs" in stderr:
                stderr += (
                    f"; config={self.config_path or '<unknown>'}, box={self.box.name}; "
                    "token_pool_size and p_cores must match the box's shared policy; "
                    "max_concurrent_seats is the per-project limit"
                )
            if operation == "submit" and result.returncode == 2:
                raise RemoteSubmitRejectedError(
                    f"node submit was rejected: {stderr}"
                )
            if result.returncode == 255:
                raise RemoteTransportError(
                    f"node {operation} failed: {stderr}"
                )
            raise RemoteCIError(f"node {operation} failed: {stderr}")
        raise RemoteCIError(f"node {operation} returned invalid JSON")

    def transfer_bundle(self, bundle_path: Path, run_dir: str) -> str:
        """Stream a local git bundle through the configured SSH transport."""
        remote_path = str(Path(run_dir) / "source.bundle")
        script = "cat > " + shlex.quote(remote_path)
        transfer_started = time.monotonic()
        bundle_size = 0
        bytes_sent = 0
        try:
            bundle_size = bundle_path.stat().st_size
            timeout = _bundle_transfer_timeout_seconds(bundle_size)
            deadline = time.monotonic() + timeout
            with bundle_path.open("rb") as bundle:
                result = self._run_transport_command(
                    script, timeout=timeout, deadline=deadline,
                    input_stream=bundle, idempotent=False,
                    disable_multiplexing=True,
                    require_pinned_host=True,
                )
        except (OSError, TypeError, RemoteCIError) as exc:
            bytes_sent = getattr(exc, "input_bytes_sent", bytes_sent)
            transfer = getattr(exc, "bundle_transfer", None)
            if not isinstance(transfer, dict):
                transfer = _bundle_transfer_metrics(
                    bytes_sent, time.monotonic() - transfer_started, False,
                    bundle_bytes=bundle_size,
                )
            if str(exc).startswith("could not ship source bundle:"):
                message = str(exc)
            else:
                message = f"could not ship source bundle: {exc}"
            raise RemoteCIError(message, bundle_transfer=transfer) from exc
        bytes_sent = result.input_bytes_sent
        completed = (
            not result.timed_out and result.returncode == 0
            and bytes_sent == bundle_size
        )
        transfer = _bundle_transfer_metrics(
            bytes_sent, time.monotonic() - transfer_started, completed,
            bundle_bytes=bundle_size,
        )
        if not completed:
            if result.timed_out:
                error = (
                    f"could not ship source bundle: bundle transfer deadline exceeded "
                    f"after {timeout:g}s ({bundle_size} bytes): {result.stderr.strip()}"
                )
            elif result.returncode != 0:
                error = f"could not ship source bundle: {result.stderr.strip()}"
            else:
                error = (
                    "could not ship source bundle: transport closed after "
                    f"{bytes_sent} of {bundle_size} bytes"
                )
            raise RemoteCIError(error, bundle_transfer=transfer)
        return remote_path

    def _git_ssh_command(self) -> str:
        if Path(self.box.remote_exec[0]).name != "ssh":
            raise RemoteCIError("Git source transport requires the configured SSH route")
        template = self._command_template(
            disable_multiplexing=True, require_pinned_host=True,
        )
        values = {"box": self.box.name, "host": self._host_template_value()}
        argv: list[str] = []
        has_host = has_script = False
        for token in template:
            if token == "{host}":
                has_host = True
                continue
            if token == "{script}":
                has_script = True
                continue
            if "{host}" in token or "{script}" in token:
                raise RemoteCIError(
                    "Git source transport requires separate SSH host and script arguments"
                )
            argv.extend(expand_command((token,), values))
        if not has_host or not has_script:
            raise RemoteCIError("Git source transport requires the configured SSH route")
        return shlex.join(argv)

    def push_job_commits(
        self, root: Path, repo: str, commits: Sequence[tuple[str, str]],
    ) -> None:
        if not commits:
            raise RemoteCIError("empty Git source push")
        ssh_command = self._git_ssh_command()
        remote_path = self.box.managed_run_directory / "repos" / _safe_id(repo, "repo") / "mirror.git"
        remote = f"{self.box.host}:{remote_path}"
        git_args = ["-c", "pack.threads=1", "push", "--no-verify", remote]
        git_args.extend(f"{sha}:{ref}" for sha, ref in commits)
        env = _snapshot_git_environment()
        env["GIT_SSH_COMMAND"] = ssh_command
        try:
            result = _run_git_process(
                root, git_args, env=env, timeout=300,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise RemoteCIError(f"Git source push failed: {exc}") from exc
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "git push refused").strip()
            raise RemoteCIError(f"Git source push failed: {detail}")

def list_remote_leases(config: DaemonConfig, *, executor: Any = None) -> list[dict[str, Any]]:
    runner = RemoteRunner(config, executor=executor)
    # Persist the box name so later lease operations use its configured route.
    return [dict(record, box=name)
            for name, node in runner.nodes.items()
            for record in node.call("list")]


def _remote_lease_census(
    config: DaemonConfig,
) -> tuple[list[dict[str, Any]], list[tuple[str, str, bool]]]:
    runner = RemoteRunner(config)
    leases: list[dict[str, Any]] = []
    failed: list[tuple[str, str, bool]] = []
    for name, node in runner.nodes.items():
        health_check = True
        try:
            # Pin list to health's measured peer address. HostKeyAlias then binds
            # retries, including non-multiplexed SSH, to that same machine.
            health = node.call("health")
            if not isinstance(health, Mapping):
                raise RemoteCIError("malformed health response")
            measured = health.get("load")
            hostname = measured.get("hostname") if isinstance(measured, Mapping) else None
            if not isinstance(hostname, str) or not hostname.strip():
                raise RemoteCIError("health response omitted measured hostname")
            expected = node.box.expected_hostname
            if runner._normalize_hostname(hostname) != runner._normalize_hostname(expected):
                raise RemoteCIError(
                    f"hostname mismatch (expected={expected}, measured={hostname})"
                )
            peer_address = _health_peer_address(health)
            if peer_address is None:
                reason = health.get("reason")
                if health.get("status") == "unknown":
                    detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                    raise RemoteCIError(f"health unknown ({detail})")
                raise RemoteCIError("health response omitted a valid measured peer address")
            pinned_node = node.with_pinned_host(peer_address)
            health_check = False
            for record in pinned_node.call(
                    "list", repo=config.repo, active_only=True):
                lease = dict(record, box=name)
                state = lease.get("state")
                heartbeat_at = lease.get("heartbeat_at")
                heartbeat_stale = (
                    isinstance(state, str)
                    and state in {"admitted", "running"}
                    and (
                        isinstance(heartbeat_at, bool)
                        or not isinstance(heartbeat_at, (int, float))
                        or time.time() - heartbeat_at
                        > _remote_heartbeat_stale_seconds(config)
                    )
                )
                finalization_bound = (
                    lease.get("release_reason") == "finalization-bound-exceeded"
                    or lease.get("finalization_bound_exceeded") is True
                )
                if state == "draining" or heartbeat_stale or finalization_bound:
                    run_dir = lease.get("run_directory")
                    lease_token = lease.get("lease_token")
                    if isinstance(run_dir, str) and isinstance(lease_token, str):
                        try:
                            status = pinned_node.call(
                                "status", run_dir=run_dir, lease_token=lease_token,
                            )
                        except Exception:
                            status = None
                        if isinstance(status, Mapping):
                            if isinstance(status.get("state"), str):
                                lease["state"] = status["state"]
                            lease["holder_alive"] = status.get("holder_alive")
                            lease["result"] = status.get("result")
                leases.append(lease)
        except Exception as exc:
            message = str(exc)
            folded_message = message.casefold()
            sandbox_denied = isinstance(exc, PermissionError) or any(
                marker in folded_message
                for marker in (
                    "operation not permitted", "sandbox denies", "denied by sandbox",
                    "sandbox blocked",
                )
            )
            if health_check and sandbox_denied:
                failed.append((
                    name,
                    "cannot probe from this environment (sandbox): "
                    f"{message}; queued SUBMITTED requests still wait (never-refuse)",
                    False,
                ))
                continue
            unreachable = health_check and isinstance(
                exc, (RemoteTransportTimeoutError, RemoteTransportError),
            )
            failed.append((name, f"lease census failed ({message})", unreachable))
    return leases, failed


def _local_box_work(config: DaemonConfig, box: str) -> tuple[bool, str | None]:
    """Check durable local request records before treating an unreachable box as idle."""
    try:
        paths = sorted(
            path for path in config.queue_dir.iterdir()
            if path.is_file() and path.name.endswith(".json")
            and not path.name.endswith(".local.json") and not path.name.startswith(".")
        )
        for path in paths:
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                return True, f"local request records unreadable ({path.name}: {exc})"
            if not isinstance(request, Mapping):
                return True, f"local request record malformed ({path.name})"
            abandonment = _request_abandonment(config, path, request)
            if abandonment is not None:
                risk = abandonment.get("operator_risk_acceptance")
                accepted_boxes = (
                    {item for item in risk["boxes"] if isinstance(item, str)}
                    if isinstance(risk, Mapping)
                    and isinstance(risk.get("who"), str)
                    and isinstance(risk.get("boxes"), list)
                    else set()
                )
                unconfirmed_boxes = _request_unconfirmed_abandoned_boxes(
                    request, abandonment,
                )
                if (_request_has_unconfirmed_resident_ticket(request)
                        and not _request_unconfirmed_resident_boxes(request)):
                    return True, f"abandoned resident request {path.stem} has no box identity"
                if (box in unconfirmed_boxes
                        and box not in accepted_boxes):
                    return True, f"abandoned request {path.stem} names box {box}"
                continue
            if request.get("box") == box:
                return True, f"local request record names box {box} ({path.name})"
            resident = request.get("_resident")
            arms = resident.get("arms") if isinstance(resident, Mapping) else None
            if isinstance(arms, Mapping) and any(
                isinstance(arm, Mapping) and arm.get("box") == box
                for arm in arms.values()
            ):
                return True, f"local resident ticket names box {box} ({path.name})"
    except OSError as exc:
        return True, f"local request records unreadable ({exc})"
    try:
        if not config.result_dir.exists():
            return False, None
        result_paths = sorted(
            path for path in config.result_dir.iterdir()
            if path.is_file() and path.suffix == ".json"
        )
        for path in result_paths:
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                return True, f"local lease records unreadable ({path.name}: {exc})"
            if not isinstance(record, Mapping):
                return True, f"local lease record malformed ({path.name})"
            status = record.get("status")
            if status != "SUBMITTED":
                if not isinstance(status, str) or status not in _FINAL_REQUEST_RESULT_STATUSES:
                    return True, f"local lease record status unknown ({path.name})"
                continue

            request_path = config.queue_dir / f"{path.stem}.json"
            if request_path.is_file():
                try:
                    request = json.loads(request_path.read_text(encoding="utf-8"))
                except (OSError, UnicodeError, json.JSONDecodeError):
                    return True, f"local request records unreadable ({request_path.name})"
                if isinstance(request, Mapping):
                    if not _request_result_matches(config, request_path, request, record):
                        continue
                    abandonment = _request_abandonment(config, request_path, request)
                    risk = abandonment.get("operator_risk_acceptance") if abandonment else None
                    if isinstance(risk, Mapping) and isinstance(risk.get("who"), str):
                        continue

            def named_boxes(value: Any) -> set[str]:
                if isinstance(value, Mapping):
                    names = {
                        name for name in (value.get("box"),)
                        if isinstance(name, str) and name
                    }
                    for child in value.values():
                        names.update(named_boxes(child))
                    return names
                if isinstance(value, list):
                    names: set[str] = set()
                    for child in value:
                        names.update(named_boxes(child))
                    return names
                return set()

            boxes = named_boxes(record)
            if box in boxes:
                return True, f"local lease record names box {box} ({path.name})"
            if not boxes:
                return True, f"in-progress local lease record has unknown box ({path.name})"
    except OSError as exc:
        return True, f"local lease records unreadable ({exc})"
    return False, None


def validate_selection(selection: Sequence[str], rules: SelectionRules) -> None:
    if not isinstance(selection, (list, tuple)) or not selection:
        raise RemoteCIError("selection must be a non-empty argv list")
    found_selector = False
    waiting_for_value = False
    for value in selection:
        if not isinstance(value, str) or not value or "\x00" in value or "\n" in value or "\r" in value:
            raise RemoteCIError("selection entries must be non-empty single-line strings")
        if waiting_for_value:
            waiting_for_value = False
            continue
        if value in rules.value_options:
            if value in {"-k", "-m", "--keyword", "--mark"}:
                found_selector = True
            waiting_for_value = True
            continue
        if value.startswith("-"):
            if value not in rules.allowed_options and not any(
                value.startswith(prefix) for prefix in rules.allowed_option_prefixes
            ):
                raise RemoteCIError(f"selection option is not allowed: {value!r}")
            if value in {"-k", "-m", "--keyword", "--mark"}:
                found_selector = True
            continue
        path = value.split("::", 1)[0].replace("\\", "/")
        if path.startswith("/") or path == ".." or path.startswith("../") or "/../" in f"/{path}/":
            raise RemoteCIError(f"selection path escapes configured roots: {value!r}")
        if not any(path.startswith(prefix) for prefix in rules.path_prefixes):
            raise RemoteCIError(f"selection path is outside configured roots: {value!r}")
        found_selector = True
    if waiting_for_value:
        raise RemoteCIError("selection option is missing its value")
    if rules.require_selector and not found_selector:
        raise RemoteCIError("selection must contain a configured path or selector")


def selection_test_files(selection: Sequence[str], rules: SelectionRules) -> tuple[str, ...]:
    files: list[str] = []
    waiting_for_value = False
    for value in selection:
        if waiting_for_value:
            waiting_for_value = False
            continue
        if value in rules.value_options:
            waiting_for_value = True
            continue
        if value.startswith("-"):
            continue
        path = value.split("::", 1)[0]
        if path not in files:
            files.append(path)
    return tuple(files)


def _command_test_file_args(
    command: Sequence[str], rules: SelectionRules, *, repo_root: str, cwd_relative: str,
) -> tuple[str, ...]:
    files: list[str] = []
    waiting_for_value = False
    for raw in command:
        if waiting_for_value:
            waiting_for_value = False
            continue
        if raw.startswith("-"):
            if raw in rules.value_options:
                waiting_for_value = True
            continue
        path = raw.split("::", 1)[0].replace("\\", "/")
        if posixpath.isabs(path):
            path = posixpath.relpath(path, repo_root)
        else:
            path = posixpath.normpath(posixpath.join(cwd_relative, path))
        if path == ".." or path.startswith("../"):
            continue
        if any(path == prefix.rstrip("/") or path.startswith(prefix)
               for prefix in rules.path_prefixes):
            files.append(path)
    return tuple(dict.fromkeys(files))


def _pytest_argument_index(command: Sequence[str]) -> int | None:
    if not command:
        return None
    if posixpath.basename(command[0]) in {"pytest", "py.test"}:
        return 1
    if (_is_python_interpreter(command[0]) and len(command) >= 3
            and tuple(command[1:3]) == ("-m", "pytest")):
        return 3
    return None


def _command_with_override(
    command: Sequence[str], override: CommandOverride | None, *,
    cwd_relative: str, profile_enabled: bool, pytest_workers_cap: int | None,
    targeted: bool = False,
) -> tuple[str, ...]:
    if override is None or not (override.whole_suite or override.pytest_args):
        return tuple(command)
    start = _pytest_argument_index(command)
    if start is None:
        if override.whole_suite:
            raise RemoteCIError(
                "whole-suite commands must use a direct pytest invocation "
                "(pytest ... or python -m pytest ...); shell wrappers such as sh -c are unsupported"
            )
        raise RemoteCIError("pytest command configuration requires a pytest command")
    additions = list(override.pytest_args)
    if override.whole_suite and not targeted:
        additions.append(posixpath.relpath("tests", cwd_relative or "."))
    configured = (*command[:start], *additions, *command[start:])
    if profile_enabled and pytest_workers_cap is not None:
        configured = _cap_profile_pytest_workers(
            configured, pytest_workers_cap,
            label="configured command", config=False,
        )
    return tuple(configured)


def _command_pytest_selection(
    command: Sequence[str], rules: SelectionRules, *, repo_root: str,
    cwd_relative: str,
) -> tuple[str, ...] | None:
    start = _pytest_argument_index(command)
    if start is None:
        return None
    values = command[start:]
    normalized: list[str] = []
    waiting_for_value = False
    for value in values:
        if waiting_for_value:
            normalized.append(value)
            waiting_for_value = False
            continue
        if value in rules.value_options:
            normalized.append(value)
            waiting_for_value = True
            continue
        if value.startswith("-"):
            normalized.append(value)
            continue
        path = value.split("::", 1)[0].replace("\\", "/")
        if posixpath.isabs(path):
            path = posixpath.relpath(path, repo_root)
        else:
            path = posixpath.normpath(posixpath.join(cwd_relative, path))
        normalized.append(path)
    return tuple(normalized)


def _is_python_interpreter(value: str) -> bool:
    return re.fullmatch(r"python(?:3(?:\.\d+)?)?", posixpath.basename(value)) is not None


def _profile_root(config: DaemonConfig) -> Path:
    return config.path.parent.parent if config.path.parent.name == ".goal-flight" else config.path.parent


_PROFILE_VALUELESS_FLAGS = frozenset({
    "-q", "-v", "-x", "-rs", "-rfE", "--continue-on-collection-errors",
})
_PROFILE_COMMAND_GRAMMAR = (
    "Use `python`, `python3`, or `python3.N` followed by `-m pytest`, then any of "
    "`-q`, `-v`, `-x`, `-rs`, `-rfE`, `--continue-on-collection-errors`, "
    "`-p no:cacheprovider`, or `-n <non-negative integer>` before one or more "
    "explicit repository-relative test files (`-n` at most once). No node IDs "
    "(`::...`), directories, globs, or unlisted options are accepted."
)
_PROFILE_GLOB_CHARS = frozenset("*?[]")


def _profile_grammar_error(label: str, message: str, *, config: bool) -> None:
    detail = f"{label} {message}"
    if config:
        raise ConfigError(detail)
    raise ProfileIneligible(
        detail, fallback_reason="command-outside-profile-grammar",
    )


def _profile_file_token(value: str, *, label: str, config: bool) -> None:
    if (not value or "\x00" in value or value in {".", ".."} or Path(value).is_absolute()
            or posixpath.isabs(value) or "\\" in value or "::" in value
            or any(char in _PROFILE_GLOB_CHARS for char in value)
            or any(part == ".." for part in PurePosixPath(value).parts)
            or not PurePosixPath(value).parts):
        _profile_grammar_error(
            label, f"contains a file outside the profile grammar: {value!r}",
            config=config,
        )


def _profile_parse_arguments(
    arguments: Sequence[str], *, label: str, allow_files: bool,
    require_files: bool, config: bool = False,
) -> tuple[str, ...]:
    files: list[str] = []
    worker_option_seen = False
    index = 0
    while index < len(arguments):
        value = arguments[index]
        if value.startswith("@"):
            _profile_grammar_error(
                label, f"contains an argument-file token: {value!r}", config=config,
            )
        if not files and value in _PROFILE_VALUELESS_FLAGS:
            index += 1
            continue
        if not files and value == "-p":
            if index + 1 >= len(arguments) or arguments[index + 1] != "no:cacheprovider":
                rejected_token = arguments[index + 1] if index + 1 < len(arguments) else "<missing>"
                _profile_grammar_error(
                    label,
                    f"has an unsupported -p option; rejected token {rejected_token!r}",
                    config=config,
                )
            index += 2
            continue
        if not files and value == "-n":
            if worker_option_seen:
                _profile_grammar_error(
                    label, "may specify -n only once; rejected token '-n'", config=config,
                )
            if (index + 1 >= len(arguments)
                    or re.fullmatch(r"[+-]?\d+", arguments[index + 1]) is None):
                rejected_token = arguments[index + 1] if index + 1 < len(arguments) else "<missing>"
                _profile_grammar_error(
                    label,
                    f"requires -n followed by an integer; rejected token {rejected_token!r}",
                    config=config,
                )
            if int(arguments[index + 1]) < 0:
                _profile_grammar_error(
                    label,
                    f"requires -n to be non-negative; rejected token {arguments[index + 1]!r}",
                    config=config,
                )
            worker_option_seen = True
            index += 2
            continue
        if value.startswith("-"):
            _profile_grammar_error(
                label, f"contains an unsupported flag or attached value: {value!r}",
                config=config,
            )
        if not allow_files:
            _profile_grammar_error(
                label, f"must not contain test paths: {value!r}", config=config,
            )
        _profile_file_token(value, label=label, config=config)
        files.append(value)
        index += 1
    if require_files and not files:
        _profile_grammar_error(
            label, "must name an explicit test file; rejected token '<missing>'",
            config=config,
        )
    return tuple(dict.fromkeys(files))


def _profile_python_prefix(command: Sequence[str]) -> bool:
    return (len(command) >= 3 and _is_python_interpreter(command[0])
            and tuple(command[1:3]) == ("-m", "pytest"))


def _validate_profiled_command_prefix(
    command: Sequence[str], prefix: Sequence[str], *, command_id: str,
) -> None:
    if tuple(command[:len(prefix)]) != tuple(prefix):
        raise RemoteCIError(
            f"profiled command for {command_id!r} must begin with its configured argv prefix"
        )


def _cap_profile_worker_arguments(
    arguments: Sequence[str], cap: int, *, label: str, config: bool,
) -> tuple[str, ...]:
    normalized = list(arguments)
    found = False
    index = 0
    while index < len(normalized):
        value = normalized[index]
        if value == "-n":
            if found:
                _profile_grammar_error(
                    label, "may specify -n only once; rejected token '-n'", config=config,
                )
            if index + 1 >= len(normalized):
                _profile_grammar_error(
                    label, "requires -n followed by an integer; rejected token '<missing>'",
                    config=config,
                )
            requested = normalized[index + 1]
            if requested == "auto":
                normalized[index + 1] = str(cap)
            elif re.fullmatch(r"[+-]?\d+", requested):
                workers = int(requested)
                if workers < 0:
                    _profile_grammar_error(
                        label,
                        f"requires -n to be non-negative; rejected token {requested!r}",
                        config=config,
                    )
                normalized[index + 1] = "0" if workers == 0 else str(min(workers, cap))
            else:
                _profile_grammar_error(
                    label,
                    f"requires -n followed by an integer or auto; rejected token {requested!r}",
                    config=config,
                )
            found = True
            index += 2
        elif value == "-p":
            index += 2
        elif value in _PROFILE_VALUELESS_FLAGS:
            index += 1
        elif value.startswith("-"):
            index += 1
        else:
            break
    if not found:
        normalized[index:index] = ["-n", str(cap)]
    return tuple(normalized)


def _cap_profile_pytest_workers(
    command: Sequence[str], cap: int, *, label: str, config: bool,
) -> tuple[str, ...]:
    if not _profile_python_prefix(command):
        return tuple(command)
    return (
        *command[:3],
        *_cap_profile_worker_arguments(command[3:], cap, label=label, config=config),
    )


def _validate_profile_runner_template(command: Sequence[str], *, label: str) -> None:
    if not _profile_python_prefix(command):
        raise ConfigError(
            f"{label} must be a Python interpreter followed by -m pytest"
        )
    _profile_parse_arguments(
        command[3:], label=label, allow_files=False,
        require_files=False, config=True,
    )


def _profile_command_files(
    command: Sequence[str], *, label: str, generated_node_id: str | None = None,
    command_profile: Sequence[str] | None = None, command_id: str | None = None,
) -> tuple[str, ...]:
    if command_profile is not None:
        _validate_profiled_command_prefix(
            command, command_profile, command_id=command_id or label,
        )
        return ()
    if not _profile_python_prefix(command):
        if not command or not _is_python_interpreter(command[0]):
            rejected_token = command[0] if command else "<missing>"
        elif len(command) < 2 or command[1] != "-m":
            rejected_token = command[1] if len(command) > 1 else "<missing>"
        else:
            rejected_token = command[2] if len(command) > 2 else "<missing>"
        _profile_grammar_error(
            label,
            "must be a Python interpreter followed by -m pytest; "
            f"rejected token {rejected_token!r}",
            config=False,
        )
    arguments = list(command[3:])
    if generated_node_id is not None:
        if generated_node_id not in arguments:
            rejected_token = arguments[-1] if arguments else "<missing>"
            _profile_grammar_error(
                label,
                "does not end with its generated node selector; "
                f"rejected token {rejected_token!r}",
                config=False,
            )
        for index in range(arguments.index(generated_node_id), len(arguments)):
            node_id = arguments[index]
            file_path, separator, test_selector = node_id.partition("::")
            if not separator or not test_selector:
                _profile_grammar_error(
                    label,
                    f"has an invalid generated node selector; rejected token {node_id!r}",
                    config=False,
                )
            _profile_file_token(file_path, label=label, config=False)
            arguments[index] = file_path
    return _profile_parse_arguments(
        arguments, label=label, allow_files=True,
        require_files=True,
    )


def _repo_relative_path(path: Path, root: Path, *, label: str, config: bool) -> str:
    try:
        selected = path.resolve(strict=True)
        resolved_root = root.resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        _profile_grammar_error(label, "is missing or cannot be resolved", config=config)
        raise AssertionError from exc
    relative_parts: list[str] = []
    cursor = selected
    while True:
        try:
            if os.path.samefile(cursor, resolved_root):
                break
        except OSError as exc:
            _profile_grammar_error(label, "is missing or cannot be resolved", config=config)
            raise AssertionError from exc
        parent = cursor.parent
        if parent == cursor:
            _profile_grammar_error(
                label, "must resolve inside the repository", config=config,
            )
        relative_parts.append(cursor.name)
        cursor = parent
    if not relative_parts:
        _profile_grammar_error(label, "must identify a path inside the repository", config=config)
    return PurePosixPath(*reversed(relative_parts)).as_posix()


def _validate_never_route_entries(entries: Sequence[str], root: Path) -> None:
    for entry in entries:
        if (not entry or Path(entry).is_absolute() or posixpath.isabs(entry)
                or "\\" in entry or "::" in entry
                or any(char in _PROFILE_GLOB_CHARS for char in entry)
                or any(part == ".." for part in PurePosixPath(entry).parts)
                or not PurePosixPath(entry).parts):
            raise ConfigError("never_route entries must be explicit repository-relative paths")
        resolved = (root / entry).resolve(strict=False)
        _repo_relative_path(resolved, root, label="never_route entry", config=True)
        if not resolved.is_file() and not resolved.is_dir():
            raise ConfigError("never_route entries must be files or directories")


def _profile_file_identity(
    value: str, *, repo_root: Path, cwd_relative: str, label: str,
    snapshot_files: frozenset[str] | None = None,
) -> str:
    _profile_file_token(value, label=label, config=False)
    if snapshot_files is not None:
        relative_path = PurePosixPath(cwd_relative, value).as_posix()
        if relative_path not in snapshot_files:
            _profile_grammar_error(
                label, f"is missing or cannot be resolved: {value!r}", config=False,
            )
        return relative_path
    candidate = repo_root / cwd_relative / value
    try:
        resolved_file = candidate.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        _profile_grammar_error(label, f"is missing or cannot be resolved: {value!r}", config=False)
        raise AssertionError from exc
    if not resolved_file.is_file():
        _profile_grammar_error(
            label, f"must be an existing regular file: {value!r}", config=False,
        )
    return _repo_relative_path(resolved_file, repo_root, label=label, config=False)


def _profile_request_files(
    request: Mapping[str, Any], config: DaemonConfig, *,
    snapshot_files: frozenset[str] | None = None,
) -> tuple[str, ...]:
    if request.get("command") is not None:
        return _profile_command_files(request["command"], label="profiled command")
    selected = _profile_parse_arguments(
        request.get("selection", ()), label="profile selection",
        allow_files=True, require_files=True,
    )
    root = _profile_root(config)
    checked = [
        _profile_file_identity(
            path, repo_root=root,
            cwd_relative=str(request.get("cwd_relative", "")),
            label="profile test selector",
            snapshot_files=snapshot_files,
        )
        for path in selected
    ]
    for path in request.get("test_files", ()):
        checked.append(_profile_file_identity(
            path, repo_root=root,
            cwd_relative=str(request.get("cwd_relative", "")),
            label="profile test_files entry",
            snapshot_files=snapshot_files,
        ))
    return tuple(dict.fromkeys(checked))


def _never_route_entry(
    path: str, entries: Sequence[str], *, repo_root: str,
) -> str | None:
    root = Path(repo_root).resolve(strict=True)
    selected = (root / path).resolve(strict=True)
    for entry in entries:
        blocked = (root / entry).resolve(strict=True)
        try:
            if os.path.samefile(selected, blocked):
                return entry
        except OSError as exc:
            raise ProfileIneligible(
                f"could not verify never_route entry {entry!r}",
                fallback_reason="never-route-check-failed",
            ) from exc
        if blocked.is_dir():
            for parent in selected.parents:
                try:
                    if os.path.samefile(parent, blocked):
                        return entry
                except OSError as exc:
                    raise ProfileIneligible(
                        f"could not verify never_route entry {entry!r}",
                        fallback_reason="never-route-check-failed",
                    ) from exc
    return None


def validate_request(payload: Mapping[str, Any], config: DaemonConfig) -> dict[str, Any]:
    if not isinstance(payload, Mapping):
        raise RemoteCIError("request must be an object")
    if payload.get("schema") != REQUEST_SCHEMA:
        raise RemoteCIError(f"request schema must be {REQUEST_SCHEMA}")
    request = dict(payload)
    has_command_tree_identity = (
        request.get("command") is not None
        and all(name in request for name in ("head_sha", "snapshot_sha", "dirty"))
    )
    request_id = _safe_id(request.get("request_id"), "request_id")
    if request.get("attempt_id") is not None:
        request["attempt_id"] = _safe_id(request.get("attempt_id"), "attempt_id")
    if "project_id" not in request:
        raise ProjectIsolationError(
            "request must identify its project", fallback_reason="missing-project-id",
        )
    project_id = request["project_id"]
    if not isinstance(project_id, str) or not _ID_RE.fullmatch(project_id):
        raise ProjectIsolationError(
            "request must identify its project", fallback_reason="invalid-project-id",
        )
    if project_id != config.repo:
        raise ProjectIsolationError(
            f"request project {project_id!r} does not match daemon project {config.repo!r}"
        )
    request["project_id"] = project_id
    kind = _string(request.get("kind"), "kind")
    if kind not in {"targeted", "gate"}:
        raise RemoteCIError("kind must be targeted or gate")
    command = request.get("command")
    test_file_args: tuple[str, ...] = ()
    if command is None:
        for field in ("tip_sha", "candidate_sha"):
            value = request.get(field)
            if not isinstance(value, str) or not _SHA_RE.fullmatch(value):
                raise RemoteCIError(f"{field} must be a hexadecimal commit SHA")
    if request.get("base_sha") is not None:
        value = _validated_base_sha(request.get("base_sha"))
        if command is not None and kind != "gate":
            raise RemoteCIError("base_sha command requests must use kind gate")
        request["base_sha"] = value.lower()
        if command is not None:
            recheck = request.get("recheck", 0)
            if not isinstance(recheck, int) or isinstance(recheck, bool) or recheck < 0:
                raise RemoteCIError("recheck must be a non-negative integer")
            if recheck > 5:
                raise RemoteCIError("recheck must be at most 5")
    if "fresh_base" in request and (
        not isinstance(request["fresh_base"], bool) or request.get("base_sha") is None
    ):
        raise RemoteCIError("fresh_base must be a boolean on a paired request")
    for field in ("head_sha", "snapshot_sha"):
        value = request.get(field, request.get("candidate_sha"))
        if value is None and command is not None:
            continue
        if not isinstance(value, str) or not _SHA_RE.fullmatch(value):
            raise RemoteCIError(f"{field} must be a hexadecimal commit SHA")
        request[field] = value.lower()
    dirty = request.get("dirty", False)
    if not isinstance(dirty, bool):
        raise RemoteCIError("dirty must be a boolean")
    request["dirty"] = dirty
    cwd_relative = request.get("cwd_relative", "")
    if (not isinstance(cwd_relative, str) or Path(cwd_relative).is_absolute()
            or ".." in Path(cwd_relative).parts):
        raise RemoteCIError("cwd_relative must stay inside the repository")
    request["cwd_relative"] = cwd_relative
    caller_env = request.get("caller_env", {})
    if not isinstance(caller_env, Mapping):
        raise RemoteCIError("caller_env must be an object")
    request["caller_env"] = _string_map(caller_env, "caller_env")
    if set(request["caller_env"]) - REMOTE_ENV_ALLOWLIST:
        raise RemoteCIError("caller_env contains a variable outside the remote allowlist")
    receipt_metadata = request.get("receipt_metadata", {})
    if not isinstance(receipt_metadata, Mapping):
        raise RemoteCIError("receipt_metadata must be an object")
    if set(receipt_metadata) - RECEIPT_METADATA_FIELDS:
        raise RemoteCIError("receipt_metadata contains an unsupported field")
    request["receipt_metadata"] = {
        key: value for key, value in _string_map(receipt_metadata, "receipt_metadata").items()
        if value
    }
    bundle_path = request.get("bundle_path")
    if bundle_path is not None:
        expected_bundle = config.queue_dir / f"{request_id}.bundle"
        if Path(str(bundle_path)).resolve(strict=False) != expected_bundle.resolve(strict=False):
            raise RemoteCIError("bundle_path must be this request's spool bundle")
    if command is not None:
        if kind != "gate":
            raise RemoteCIError("command requests must use kind gate")
        repo_root = _string(request.get("repo_root"), "repo_root")
        if not Path(repo_root).is_absolute():
            raise RemoteCIError("repo_root must be absolute")
        request["repo_root"] = str(Path(repo_root).resolve(strict=False))
        if (not isinstance(command, list) or not command
                or any(not isinstance(item, str) or not item for item in command)):
            raise RemoteCIError("command must be a non-empty argv list")
        request["command_id"] = _safe_id(request.get("command_id"), "command_id")
        command_override = config.runner.command_overrides.get(request["command_id"])
        command_profile = config.runner.command_profiles.get(request["command_id"])
        test_file_args: tuple[str, ...] = ()
        configured_command = (
            command_override.command if command_override is not None else None
        )
        whole_suite = bool(command_override and command_override.whole_suite)
        validation_command = command
        if configured_command is not None:
            if request.get("test_files", []) != [] or request.get("selection", []) != []:
                raise RemoteCIError(
                    "configured commands cannot include caller test selection fields"
                )
            if request.get("base_sha") is not None:
                # Fixed commands receive candidate and default-branch revisions
                # that are absent from the recorded base fingerprint.
                request["fresh_base"] = True
            request["cwd_relative"] = ""
            if tuple(command) != configured_command:
                raise RemoteCIError("configured command must match exactly without caller selectors")
        elif command_profile is not None:
            _profile_command_files(
                command, label="profiled command",
                command_profile=command_profile,
                command_id=request["command_id"],
            )
        elif whole_suite:
            pytest_start = _pytest_argument_index(command)
            if pytest_start is None:
                raise RemoteCIError(
                    f"whole-suite command {request['command_id']!r} must use a direct "
                    "pytest invocation (pytest ... or python -m pytest ...); "
                    "shell wrappers such as sh -c are unsupported"
                )
            if command[pytest_start:]:
                raise RemoteCIError(
                    "whole-suite commands must leave pytest arguments and test paths "
                    "to runner.command_overrides"
                )
        else:
            validation_command = _command_with_override(
                command, command_override, cwd_relative=cwd_relative,
                profile_enabled=config.profile_enabled,
                pytest_workers_cap=config.runner.pytest_workers_cap,
            )
        if (configured_command is not None or whole_suite) and config.never_route:
            raise ProfileIneligible(
                "whole-suite commands cannot run while never_route is configured",
                fallback_reason="never-route",
            )
        if configured_command is None and not whole_suite and config.profile_enabled:
            if command_profile is None and config.runner.pytest_workers_cap is not None:
                command = list(_cap_profile_pytest_workers(
                    command, config.runner.pytest_workers_cap,
                    label="profiled command", config=False,
                ))
                request["command"] = command
                validation_command = _cap_profile_pytest_workers(
                    validation_command, config.runner.pytest_workers_cap,
                    label="profiled command", config=False,
                )
            if command_profile is None:
                selected = _profile_command_files(
                    validation_command, label="profiled command",
                )
                test_file_args = tuple(
                    _profile_file_identity(
                        path, repo_root=Path(request["repo_root"]),
                        cwd_relative=cwd_relative, label="profile test selector",
                    )
                    for path in selected
                )
        elif configured_command is None and not whole_suite and command_profile is None:
            pytest_selection = _command_pytest_selection(
                validation_command, config.selection, repo_root=request["repo_root"],
                cwd_relative=cwd_relative,
            )
            if pytest_selection is not None:
                validate_selection(pytest_selection, config.selection)
                if (len(selection_test_files(pytest_selection, config.selection))
                        > config.selection.max_targeted_files):
                    raise RemoteCIError(
                        f"selection has more than {config.selection.max_targeted_files} test files"
                    )
            test_file_args = _command_test_file_args(
                validation_command, config.selection, repo_root=request["repo_root"],
                cwd_relative=cwd_relative,
            )
            if config.never_route and not test_file_args:
                raise RemoteCIError(
                    "custom command must select test paths when never_route is configured"
                )
        if len(test_file_args) > config.selection.max_targeted_files:
            raise RemoteCIError(
                f"selection has more than {config.selection.max_targeted_files} test files"
            )
        test_files = request.get("test_files", [])
        selection = request.get("selection", [])
        if test_files != [] or selection != []:
            raise RemoteCIError("command requests cannot include test selection fields")
        if request.get("base_sha") is not None:
            request["test_files"] = list(test_file_args)
            request["derived_test_files"] = list(test_file_args)
            request["selection"] = []
        else:
            request.pop("derived_test_files", None)
        if request.get("base_sha") is not None:
            request["tip_sha"] = request["base_sha"]
        else:
            request.pop("tip_sha", None)
        if has_command_tree_identity:
            request["candidate_sha"] = request["snapshot_sha"]
        else:
            request.pop("candidate_sha", None)
            request.pop("head_sha", None)
            request.pop("snapshot_sha", None)
            request.pop("dirty", None)
    else:
        override = config.runner.command_overrides.get(str(request.get("command_id")))
        if override and override.command is not None:
            raise RemoteCIError("configured commands cannot include caller test selection fields")
        test_files = request.get("test_files")
        if config.profile_enabled:
            if (not isinstance(test_files, list) or not test_files
                    or any(not isinstance(item, str) or not item for item in test_files)):
                _profile_grammar_error(
                    "profile test_files", "must name explicit test files", config=False,
                )
        else:
            if (not isinstance(test_files, list) or not test_files
                    or any(not isinstance(item, str) for item in test_files)):
                raise RemoteCIError("test_files must be a non-empty list of strings")
            for path in test_files:
                normalized = path.replace("\\", "/")
                if normalized.startswith("/") or normalized == ".." or normalized.startswith("../") or "/../" in f"/{normalized}/":
                    raise RemoteCIError(f"test file escapes configured roots: {path!r}")
                if not any(normalized.startswith(prefix) for prefix in config.selection.path_prefixes):
                    raise RemoteCIError(f"test file is outside configured roots: {path!r}")
        test_file_args = tuple(test_files)
        selection = request.get("selection")
        if config.profile_enabled:
            if (not isinstance(selection, list)
                    or any(not isinstance(item, str) or not item for item in selection)):
                _profile_grammar_error(
                    "profile selection", "contains an invalid token list", config=False,
                )
            if config.runner.pytest_workers_cap is not None:
                selection = list(_cap_profile_worker_arguments(
                    selection, config.runner.pytest_workers_cap,
                    label="profile selection", config=False,
                ))
                request["selection"] = selection
            selector_files = _profile_request_files(request, config)
            overlay_files = tuple(
                _profile_file_identity(
                    path, repo_root=_profile_root(config),
                    cwd_relative=cwd_relative, label="profile test_files entry",
                )
                for path in test_files
            )
            test_file_args = tuple(dict.fromkeys((*selector_files, *overlay_files)))
        else:
            if not isinstance(selection, list):
                raise RemoteCIError("selection must be a list")
            validate_selection(selection, config.selection)
    for path in test_file_args:
        if config.never_route:
            repository = (
                request["repo_root"] if command is not None
                else str(_profile_root(config))
            )
            entry = _never_route_entry(
                path, config.never_route, repo_root=str(repository),
            )
            if entry is not None:
                raise ProfileIneligible(
                    f"test file {path!r} matches never_route entry {entry!r}",
                    fallback_reason="never-route",
                )
    box_set_value = request.get("box_set")
    denied_hosts = {
        _safe_id(name, f"deny_hosts[{index}]")
        for index, name in enumerate(_strings(request.get("deny_hosts", []), "deny_hosts"))
    }
    if denied_hosts and box_set_value is None:
        box_set_value = sorted(config.boxes)
    box_set: tuple[str, ...] | None = None
    if box_set_value is not None:
        if (not isinstance(box_set_value, list)
                or any(not isinstance(name, str) for name in box_set_value)):
            raise RemoteCIError("box_set must be a list of box names")
        names = dict.fromkeys(
            _safe_id(name, f"box_set[{index}]")
            for index, name in enumerate(box_set_value)
        )
        box_set = tuple(name for name in names if name not in denied_hosts)
        request["box_set"] = list(box_set)
        eligible_boxes = {
            name for name in box_set
            if (name in config.boxes
                and name not in config.deny_boxes
                and config.boxes[name].max_concurrent_seats > 0)
        }
        if not eligible_boxes:
            raise RemoteCIError(
                "requested box set has no eligible boxes in the daemon pool "
                "after deny_boxes and seat limits"
                + (f" and request deny_hosts: {', '.join(sorted(denied_hosts))}"
                   if denied_hosts else "")
            )
    requested_box = request.get("box")
    if requested_box is not None:
        if not isinstance(requested_box, str) or requested_box not in config.boxes:
            raise RemoteCIError(f"unknown box: {requested_box!r}")
        if requested_box in config.deny_boxes:
            raise RemoteCIError(f"box {requested_box!r} is denied by project config")
        if box_set is not None and requested_box not in box_set:
            raise RemoteCIError(f"box {requested_box!r} is outside the request box_set")
        if config.boxes[requested_box].max_concurrent_seats <= 0:
            raise RemoteCIError(f"box {requested_box!r} has no seats configured")
    purpose = _string(request.get("purpose", "remote CI"), "purpose")
    if request.get("route_reason") is not None:
        request["route_reason"] = _safe_id(request.get("route_reason"), "route_reason")
    worker = request.get("worker")
    if worker is not None:
        _mapping(worker, "worker")
    if command is None and kind == "targeted" and len(test_files) > config.selection.max_targeted_files:
        raise RemoteCIError(
            f"targeted request has {len(test_files)} files; maximum is "
            f"{config.selection.max_targeted_files}"
        )
    request["request_id"] = request_id
    if command is None:
        request["tip_sha"] = str(request["tip_sha"]).lower()
        request["candidate_sha"] = str(request["candidate_sha"]).lower()
        request["test_files"] = list(dict.fromkeys(test_files))
        request["selection"] = list(selection)
    else:
        request["test_files"] = (
            list(dict.fromkeys(test_file_args)) if request.get("base_sha") is not None else []
        )
        request["selection"] = []
    request["purpose"] = purpose
    return request


def _validated_base_sha(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", value):
        raise RemoteCIError("base_sha must be a full 40- or 64-character hexadecimal commit SHA")
    return value.lower()


def expand_command(template: Sequence[str], values: Mapping[str, str], **lists: Sequence[str]) -> list[str]:
    """Expand argv placeholders without invoking a shell."""
    expanded: list[str] = []
    for token in template:
        list_key = token[1:-1] if token.startswith("{") and token.endswith("}") else ""
        if list_key in lists:
            expanded.extend(str(item) for item in lists[list_key])
            continue
        result = token
        for key, value in values.items():
            result = result.replace("{" + key + "}", str(value))
        if "{" in result or "}" in result:
            raise RemoteCIError(f"unknown command placeholder in {token!r}")
        expanded.append(result)
    return expanded


_RESIDENT_RUNTIME_PLACEHOLDERS = frozenset({
    "run_id", "lease_id", "lease_token", "owner_identity", "run_dir",
    "managed_run_directory", "token_index", "slot_dir", "checkout_dir",
})


def _resident_template_argv(
    template: Sequence[str], values: Mapping[str, str], **lists: Sequence[str],
) -> list[str]:
    expanded: list[str] = []
    for token in template:
        list_key = token[1:-1] if token.startswith("{") and token.endswith("}") else ""
        if list_key in lists:
            expanded.extend(str(item) for item in lists[list_key])
            continue
        result = token
        for key, value in values.items():
            result = result.replace("{" + key + "}", str(value))
        unresolved = set(re.findall(r"\{([^{}]+)\}", result))
        if unresolved - _RESIDENT_RUNTIME_PLACEHOLDERS:
            raise RemoteCIError(f"unknown command placeholder in {token!r}")
        # The placeholder set above handles valid runtime fields; this catches
        # malformed braces without rewriting those fields.
        scrubbed = result
        for name in _RESIDENT_RUNTIME_PLACEHOLDERS:
            scrubbed = scrubbed.replace("{" + name + "}", "")
        if "{" in scrubbed or "}" in scrubbed:
            raise RemoteCIError(f"unknown command placeholder in {token!r}")
        expanded.append(result)
    return expanded


def _expanded_environment_recipe(config: DaemonConfig, box: BoxConfig) -> dict[str, Any]:
    environment = dict(config.environment)
    if "interpreter" in environment:
        environment["interpreter"] = _expand_profile_value(
            environment["interpreter"], box.env, "environment.interpreter",
        )
        if "project_file" not in environment:
            environment["version_probe"] = [
                _expand_profile_value(value, box.env, "environment.version_probe")
                for value in environment["version_probe"]
            ]
    if "base_site_packages" in environment:
        environment["base_site_packages"] = _expand_profile_value(
            environment["base_site_packages"], box.env,
            "environment.base_site_packages",
        )
    return environment


def _expanded_base_overlays(config: DaemonConfig, box: BoxConfig) -> list[dict[str, Any]]:
    return [
        {
            **overlay,
            "source": _expand_profile_value(
                overlay["source"], box.env,
                f"base_overlays[{index}].source",
            ),
        }
        for index, overlay in enumerate(config.base_overlays)
    ]


def _expanded_seat_sibling_links(
    config: DaemonConfig, box: BoxConfig,
) -> dict[str, str]:
    return {
        name: _expand_profile_value(
            source, box.env,
            f"boxes.{box.name}.seat_sibling_links.{name}",
        )
        for name, source in box.seat_sibling_links.items()
    }


def _build_command_environment(
    caller_env: Mapping[str, str], runner_env: Mapping[str, str],
    box_env: Mapping[str, str], *, profile_enabled: bool,
    profile_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    if profile_enabled:
        return {**caller_env, **runner_env, **box_env, **(profile_env or {})}
    return {**runner_env, **box_env, **caller_env}


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False
    unknown: bool = False
    input_bytes_sent: int = 0


def _signal_process_group(
    process: subprocess.Popen[Any], pgid: int | None,
    leader_identity: Mapping[str, Any] | None, sig: signal.Signals
) -> bool:
    """Signal a process group only while its recorded leader still matches."""
    if process.poll() is not None:
        return False
    if (not isinstance(pgid, int) or isinstance(pgid, bool) or pgid <= 0
            or not isinstance(leader_identity, Mapping)):
        return False
    try:
        leader_pid = int(leader_identity["pid"])
        leader_start = str(leader_identity["start_token"])
    except (KeyError, TypeError, ValueError):
        return False
    if leader_pid != process.pid or not leader_start:
        return False
    if (goalflight_compat.process_identity_matches(leader_pid, leader_start)
            is not True):
        return False
    try:
        if os.getpgid(process.pid) != pgid:
            return False
    except OSError:
        return False
    try:
        os.killpg(pgid, sig)
    except OSError:
        return False
    return True


def run_command(
    argv: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float | None = None,
    cwd: Path | None = None,
    input_data: bytes | None = None,
    input_stream: BinaryIO | None = None,
) -> CommandResult:
    if input_data is not None and input_stream is not None:
        raise ValueError("input_data and input_stream are mutually exclusive")

    def decode(value: str | bytes | None) -> str:
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        return value or ""

    if input_stream is not None:
        return _run_command_stream(
            argv, env=env, timeout=timeout, cwd=cwd,
            input_stream=input_stream, decode=decode,
        )

    try:
        # A watcher/driver gets its own session so queue-runner exit cannot kill it.
        process = subprocess.Popen(
            list(argv),
            cwd=str(cwd) if cwd else None,
            env=dict(env) if env is not None else None,
            stdin=subprocess.PIPE if input_data is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except OSError as exc:
        raise RemoteCIError(f"configured command could not start: {argv[0] if argv else '<empty>'}: {exc}") from exc
    leader_identity = goalflight_compat.process_start_identity(process.pid)
    try:
        process_group = os.getpgid(process.pid)
    except OSError:
        process_group = None
    try:
        if input_data is None:
            stdout, stderr = process.communicate(timeout=timeout)
        else:
            stdout, stderr = process.communicate(input=input_data, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        if not _signal_process_group(process, process_group, leader_identity, signal.SIGTERM):
            for stream in (process.stdout, process.stderr):
                if stream is not None:
                    stream.close()
            return CommandResult(
                124,
                decode(exc.stdout),
                decode(exc.stderr) + "\nprocess group identity became unknown",
                True,
                True,
            )
        _start_process_reaper(process, process_group, leader_identity)
        return CommandResult(
            124,
            decode(exc.stdout),
            decode(exc.stderr) + f"\ncommand timed out after {timeout}s",
            True,
        )
    return CommandResult(process.returncode, decode(stdout), decode(stderr), False)


def _run_command_stream(
    argv: Sequence[str], *, env: Mapping[str, str] | None,
    timeout: float | None, cwd: Path | None, input_stream: BinaryIO,
    decode: Callable[[str | bytes | None], str],
) -> CommandResult:
    try:
        process = subprocess.Popen(
            list(argv),
            cwd=str(cwd) if cwd else None,
            env=dict(env) if env is not None else None,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
        )
    except OSError as exc:
        raise RemoteCIError(
            f"configured command could not start: {argv[0] if argv else '<empty>'}: {exc}"
        ) from exc
    if process.stdin is None or process.stdout is None or process.stderr is None:
        raise RemoteCIError("configured command did not expose its streamed pipes")
    leader_identity = goalflight_compat.process_start_identity(process.pid)
    try:
        process_group = os.getpgid(process.pid)
    except OSError:
        process_group = None

    output = {"stdout": [], "stderr": []}
    writer_errors: list[BaseException] = []
    input_bytes_sent = [0]
    stop_readers = threading.Event()

    def pump_input() -> None:
        try:
            while True:
                chunk = input_stream.read(64 * 1024)
                if not chunk:
                    break
                view = memoryview(chunk)
                while view:
                    written = process.stdin.write(view)
                    if not written:
                        raise BrokenPipeError("remote submit stream was not consumed")
                    input_bytes_sent[0] += written
                    view = view[written:]
        except (BrokenPipeError, OSError, ValueError) as exc:
            writer_errors.append(exc)
        finally:
            try:
                process.stdin.close()
            except (OSError, ValueError):
                pass

    def drain(stream, chunks) -> None:
        try:
            descriptor = stream.fileno()
            os.set_blocking(descriptor, False)
            while True:
                if stop_readers.is_set():
                    return
                try:
                    chunk = os.read(descriptor, 64 * 1024)
                except BlockingIOError:
                    stop_readers.wait(0.01)
                    continue
                if not chunk:
                    return
                chunks.append(chunk)
        except (OSError, ValueError):
            return

    writer = threading.Thread(target=pump_input, name="remote-ci-stream-writer", daemon=True)
    readers = [
        threading.Thread(
            target=drain, args=(process.stdout, output["stdout"]),
            name="remote-ci-stdout-reader", daemon=True,
        ),
        threading.Thread(
            target=drain, args=(process.stderr, output["stderr"]),
            name="remote-ci-stderr-reader", daemon=True,
        ),
    ]
    writer.start()
    for reader in readers:
        reader.start()

    def close_process_pipes() -> None:
        for stream in (process.stdin, process.stdout, process.stderr):
            with contextlib.suppress(OSError, ValueError):
                stream.close()
        stop_readers.set()

    timed_out = False
    unknown = False
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        if not _signal_process_group(
                process, process_group, leader_identity, signal.SIGKILL):
            unknown = True
        else:
            close_process_pipes()
            try:
                process.wait(timeout=REMOTE_PROCESS_REAP_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                unknown = True

    if unknown:
        close_process_pipes()

        def reap_stream() -> None:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                if _signal_process_group(
                        process, process_group, leader_identity, signal.SIGKILL):
                    try:
                        process.wait(timeout=REMOTE_PROCESS_REAP_TIMEOUT_SECONDS)
                    except subprocess.TimeoutExpired:
                        pass
            join_deadline = time.monotonic() + REMOTE_STREAM_JOIN_TIMEOUT_SECONDS
            for thread in (writer, *readers):
                thread.join(max(0.0, join_deadline - time.monotonic()))

        threading.Thread(
            target=reap_stream, name="remote-ci-stream-reaper", daemon=True,
        ).start()
        stdout = b"".join(output["stdout"])
        stderr = b"".join(output["stderr"])
        return CommandResult(
            124, decode(stdout), decode(stderr) + "\nprocess group identity became unknown",
            True, True, input_bytes_sent[0],
        )

    if timed_out:
        close_process_pipes()

    stream_deadline = time.monotonic() + REMOTE_STREAM_JOIN_TIMEOUT_SECONDS
    for thread in (writer, *readers):
        thread.join(max(0.0, stream_deadline - time.monotonic()))
    streams_open = any(thread.is_alive() for thread in (writer, *readers))
    stdout = b"".join(output["stdout"])
    stderr = b"".join(output["stderr"])
    if writer_errors and process.returncode == 0:
        remote_stderr = decode(stderr).strip()
        message = f"could not stream submit request: {writer_errors[0]}"
        if remote_stderr:
            message += f"; remote stderr: {remote_stderr}"
        raise RemoteCIError(
            message,
            input_bytes_sent=input_bytes_sent[0],
        )
    if streams_open:
        close_process_pipes()
        stream_deadline = time.monotonic() + REMOTE_STREAM_JOIN_TIMEOUT_SECONDS
        for thread in (writer, *readers):
            thread.join(max(0.0, stream_deadline - time.monotonic()))
        return CommandResult(
            124, decode(stdout),
            decode(stderr) + "\ntransport streams did not close after subprocess exit",
            True, True, input_bytes_sent[0],
        )
    if timed_out:
        return CommandResult(
            124, decode(stdout), decode(stderr) + f"\ncommand timed out after {timeout}s",
            True, input_bytes_sent=input_bytes_sent[0],
        )
    return CommandResult(
        process.returncode, decode(stdout), decode(stderr), False,
        input_bytes_sent=input_bytes_sent[0],
    )


def _start_process_reaper(
    process: subprocess.Popen[Any], process_group: int | None,
    leader_identity: Mapping[str, Any] | None,
) -> None:
    """Finish draining a timed-out transport process off the placement path."""
    def reap() -> None:
        try:
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            if _signal_process_group(
                process, process_group, leader_identity, signal.SIGKILL,
            ):
                with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                    process.communicate(timeout=REMOTE_PROCESS_REAP_TIMEOUT_SECONDS)
        except OSError:
            pass

    threading.Thread(target=reap, name="remote-ci-process-reaper", daemon=True).start()


@dataclass(frozen=True)
class RemoteRunIdentity:
    host: str
    pid: str
    start_token: str
    run_dir: str
    lock_dir: str = ""
    lease_id: str = ""
    lease_token: str = ""
    owner_identity: str = ""

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any], *, default_host: str = "") -> "RemoteRunIdentity":
        try:
            pid = str(value["pid"])
            start_token = str(value["start_token"])
            run_dir = str(value["run_dir"])
        except KeyError as exc:
            raise RemoteCIError(f"remote run identity missing {exc.args[0]}") from exc
        if not pid or not start_token or not run_dir:
            raise RemoteCIError("remote run identity fields must be non-empty")
        return cls(
            host=str(value.get("host", default_host)),
            pid=pid,
            start_token=start_token,
            run_dir=run_dir,
            lock_dir=str(value.get("lock_dir", "")),
            lease_id=str(value.get("lease_id", "")),
            lease_token=str(value.get("lease_token", "")),
            owner_identity=str(value.get("owner_identity", "")),
        )

    def to_dict(self) -> dict[str, str]:
        value = {
            "host": self.host,
            "pid": self.pid,
            "start_token": self.start_token,
            "run_dir": self.run_dir,
            "lock_dir": self.lock_dir,
        }
        if self.lease_id:
            value["lease_id"] = self.lease_id
        if self.lease_token:
            value["lease_token"] = self.lease_token
        if self.owner_identity:
            value["owner_identity"] = self.owner_identity
        return value


@dataclass(frozen=True)
class RemoteReceipt:
    hostname: str
    status: str
    returncode: int
    passed: int
    failed: int
    errors: int
    failing_node_ids: tuple[str, ...]
    collection_import_errors: tuple[str, ...]
    first_error_lines: tuple[str, ...]
    skipped: int = 0
    duration_seconds: float | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    has_test_counts: bool = True
    # Local verdict policy comes from config, never from receipt contents.
    exit_only: bool = False

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "schema": RECEIPT_SCHEMA,
            "hostname": self.hostname,
            "status": self.status,
            "returncode": self.returncode,
        }
        if self.has_test_counts:
            result.update({
                "passed": self.passed,
                "failed": self.failed,
                "skipped": self.skipped,
                "errors": self.errors,
                "failing_node_ids": list(self.failing_node_ids),
                "collection_import_errors": list(self.collection_import_errors),
                "first_error_lines": list(self.first_error_lines),
            })
        if self.duration_seconds is not None:
            result["duration_seconds"] = self.duration_seconds
        result.update(self.metadata)
        return result


def _list_field(value: Any, label: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ReceiptError(f"{label} must be a string list")
    return tuple(value)


def parse_receipt(value: Mapping[str, Any] | str | os.PathLike[str]) -> RemoteReceipt:
    if isinstance(value, Mapping):
        raw = value
    else:
        path_or_text = os.fspath(value)
        try:
            if isinstance(value, os.PathLike) or not str(path_or_text).lstrip().startswith("{"):
                path = Path(path_or_text)
                text = path.read_text(encoding="utf-8")
            else:
                text = str(path_or_text)
            raw = json.loads(text)
        except (OSError, json.JSONDecodeError) as exc:
            raise ReceiptError(f"cannot parse receipt: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise ReceiptError("receipt must be an object")
    if raw.get("schema", RECEIPT_SCHEMA) != RECEIPT_SCHEMA:
        raise ReceiptError(f"receipt schema must be {RECEIPT_SCHEMA}")
    hostname = raw.get("hostname")
    if not isinstance(hostname, str) or not hostname.strip():
        raise ReceiptError("receipt must contain the remote answering hostname")
    status = raw.get("status", "pass")
    if not isinstance(status, str) or not status.strip():
        raise ReceiptError("receipt status must be non-empty")
    def count(name: str) -> int:
        value = raw.get(name, 0)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ReceiptError(f"receipt {name} must be a non-negative integer")
        return value
    returncode = raw.get("returncode", raw.get("exit_code", 0))
    if isinstance(returncode, bool) or not isinstance(returncode, int):
        raise ReceiptError("receipt returncode must be an integer")
    duration = raw.get("duration_seconds")
    if duration is not None:
        try:
            duration = float(duration)
        except (TypeError, ValueError) as exc:
            raise ReceiptError("receipt duration_seconds must be numeric") from exc
        if not math.isfinite(duration) or duration < 0:
            raise ReceiptError("receipt duration_seconds must be finite and non-negative")
    collection_errors = list(_list_field(raw.get("collection_import_errors"), "receipt collection_import_errors"))
    singular = raw.get("collection_import_error")
    if singular is not None:
        collection_errors.extend(_list_field(singular, "receipt collection_import_error"))
    return RemoteReceipt(
        hostname=hostname.strip(),
        status=status.strip(),
        returncode=returncode,
        passed=count("passed"),
        failed=count("failed"),
        skipped=count("skipped"),
        errors=count("errors"),
        failing_node_ids=_list_field(raw.get("failing_node_ids"), "receipt failing_node_ids"),
        collection_import_errors=tuple(dict.fromkeys(collection_errors)),
        first_error_lines=_list_field(raw.get("first_error_lines"), "receipt first_error_lines"),
        duration_seconds=duration,
        has_test_counts=any(
            name in raw for name in ("passed", "failed", "skipped", "errors")
        ),
        metadata={
            key: raw[key]
            for key in (
                "box_id", "expected_hostname", "measured_hostname", "tip_sha",
                "candidate_sha", "command_id", "command_override_id",
                "process_cpu_seconds", "wall_seconds",
                "load_average_start", "load_average_end", "route", "route_reason",
                "fallback_reason", "requirements_sha256", "venv_path",
                "pinned_packages",
                "profile", "project_id", "policy_outcome",
                "head_sha", "snapshot_sha", "dirty",
                "dispatch_id", "controller_label", "command_sha",
                "cwd_relative", "caller_env_sha256", "box_env_sha256",
                "daemon_config_sha256", "daemon_config_mtime_ns",
                "daemon_config_size_bytes",
                "failure_summary", "failure_excerpt", "failure_summary_complete",
                "stdout_path", "stderr_path", "source_transport", "source_fallback_reason",
                "source_rsync_bytes_sent", "source_bundle_bytes_sent",
                "source_prepare_cpu_seconds", "source_prepare_wall_seconds",
                "source_history_shallow",
            )
            if key in raw
        },
    )


def _execution_receipt_metadata(
    argv: Sequence[str], selection: Sequence[str], env: Mapping[str, str],
    receipt_metadata: Mapping[str, str] | None = None,
    *, cwd_relative: str = "",
) -> dict[str, str]:
    normalized_argv = [str(value) for value in argv]
    normalized_selection = [str(value) for value in selection]
    digest_input = json.dumps(
        {"argv": normalized_argv, "selection": normalized_selection},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    metadata = {
        "command_sha": hashlib.sha256(digest_input).hexdigest(),
        "cwd_relative": cwd_relative,
        "caller_env_sha256": _environment_sha256(env),
    }
    for source, target in (
        ("GOALFLIGHT_DISPATCH_ID", "dispatch_id"),
        ("GOALFLIGHT_CONTROLLER_LABEL", "controller_label"),
    ):
        value = env.get(source)
        if isinstance(value, str) and value:
            metadata[target] = value
    for key in RECEIPT_METADATA_FIELDS:
        value = (receipt_metadata or {}).get(key)
        if isinstance(value, str) and value:
            metadata[key] = value
    return metadata


def _environment_sha256(env: Mapping[str, str]) -> str:
    return hashlib.sha256(
        json.dumps(dict(env), sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _daemon_config_receipt_metadata(config: DaemonConfig) -> dict[str, Any]:
    identity = config.config_identity
    if identity is None:
        return {}
    return {
        "daemon_config_sha256": identity.sha256,
        "daemon_config_mtime_ns": identity.mtime_ns,
        "daemon_config_size_bytes": identity.size_bytes,
    }


def receipt_from_output(text: str) -> RemoteReceipt:
    try:
        parsed = json.loads(text.strip())
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, Mapping):
        try:
            return parse_receipt(parsed)
        except ReceiptError:
            pass
    for line in reversed(text.splitlines()):
        match = _JSON_LINE_RE.match(line)
        if not match:
            continue
        try:
            return parse_receipt(match.group(1))
        except ReceiptError:
            continue
    raise ReceiptError("remote output did not contain a valid receipt")


@dataclass(frozen=True)
class ArmSpec:
    arm: str
    sha: str
    tip_sha: str
    candidate_sha: str
    test_files: tuple[str, ...]
    selection: tuple[str, ...]
    request_id: str
    box: str
    overlay: bool
    command: tuple[str, ...] | None = None
    command_id: str | None = None
    route_reason: str | None = None
    head_sha: str | None = None
    snapshot_sha: str | None = None
    dirty: bool = False
    cwd_relative: str = ""
    caller_env: Mapping[str, str] = field(default_factory=dict)
    bundle_path: Path | None = None
    receipt_metadata: Mapping[str, str] = field(default_factory=dict)
    snapshot_root: Path | None = None
    snapshot_ref: str | None = None
    caller_identity: Mapping[str, Any] | None = None
    generated_node_id: str | None = None
    spool_path: Path | None = None
    box_set: tuple[str, ...] | None = None
    rsync_source: bool | None = None
    base_sha: str | None = None
    default_branch_sha: str | None = None


def _default_branch_sha(root: Path) -> str:
    for ref in ("refs/remotes/origin/HEAD", "refs/heads/main", "refs/heads/master"):
        result = _run_git_process(root, ["rev-parse", "--verify", f"{ref}^{{commit}}"], timeout=30)
        if result.returncode == 0:
            return result.stdout.strip()
    raise RemoteCIError("cannot resolve the project's default branch")


def _command_revision_environment(
    spec: ArmSpec, command_override: CommandOverride | None,
) -> dict[str, str]:
    if command_override is None or command_override.command is None:
        return {}
    if not spec.default_branch_sha:
        raise RemoteCIError("configured command requires the default branch SHA")
    environment = {
        "GOALFLIGHT_RUN_SHA": spec.sha,
        "GOALFLIGHT_CANDIDATE_SHA": spec.candidate_sha,
        "GOALFLIGHT_DEFAULT_BRANCH_SHA": spec.default_branch_sha,
        "GOALFLIGHT_REMOTE_CI_EXIT_ONLY": "1",
    }
    if spec.base_sha is not None:
        environment["GOALFLIGHT_BASE_SHA"] = spec.base_sha
    return environment


@dataclass(frozen=True)
class ArmOutcome:
    arm: str
    status: str
    returncode: int
    receipt: RemoteReceipt | None
    identity: RemoteRunIdentity | None = None
    timed_out: bool = False
    cancelled: bool = False
    error: str | None = None
    lease: dict[str, Any] | None = None
    bundle_bytes: int | None = None
    setup_failure_type: str | None = None
    remote_ticket_accepted: bool | None = None
    bundle_transfer: dict[str, int | float | bool] | None = None
    source_metrics: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "arm": self.arm,
            "status": self.status,
            "returncode": self.returncode,
            "timed_out": self.timed_out,
            "cancelled": self.cancelled,
        }
        if self.receipt is not None:
            value["receipt"] = {**self.receipt.to_dict(), **(self.source_metrics or {})}
        if self.identity is not None:
            value["remote_run"] = self.identity.to_dict()
        if self.lease is not None:
            value["lease"] = self.lease
        if self.bundle_bytes is not None:
            value["bundle_bytes"] = self.bundle_bytes
        if self.bundle_transfer is not None:
            value["bundle_transfer"] = self.bundle_transfer
        if self.error:
            value["error"] = self.error
        if self.source_metrics is not None:
            value.update(self.source_metrics)
        if self.setup_failure_type:
            value["setup_failure_type"] = self.setup_failure_type
        if self.remote_ticket_accepted is not None:
            value["remote_ticket_accepted"] = self.remote_ticket_accepted
        if self.status == "setup-failed" and not self.error:
            value["error"] = "remote setup failed"
        return value


def _known_exit_red_outcome(
    spec: ArmSpec, record: Mapping[str, Any], completed: Mapping[str, Any],
    identity: RemoteRunIdentity | None, error: str,
) -> ArmOutcome | None:
    returncode = completed.get("returncode")
    if (completed.get("exit_known") is not True
            or isinstance(returncode, bool)
            or not isinstance(returncode, int)):
        return None
    return ArmOutcome(
        spec.arm, "red", returncode, None, identity,
        error=error, lease=dict(record),
        remote_ticket_accepted=True,
    )


def _known_exit_invalid_receipt_outcome(
    spec: ArmSpec, record: Mapping[str, Any], completed: Mapping[str, Any],
    identity: RemoteRunIdentity | None, error: str,
) -> ArmOutcome | None:
    return _known_exit_red_outcome(
        spec, record, completed, identity, f"receipt invalid: {error}",
    )


def _known_exit_collection_outcome(
    spec: ArmSpec, record: Mapping[str, Any], completed: Mapping[str, Any],
    identity: RemoteRunIdentity | None, error: str,
) -> ArmOutcome | None:
    receipt_prefix = "receipt-invalid-pending: "
    if error.startswith(receipt_prefix):
        return _known_exit_invalid_receipt_outcome(
            spec, record, completed, identity, error[len(receipt_prefix):],
        )
    pending_prefix = "known-exit-pending: "
    if error.startswith(pending_prefix):
        error = f"result collection failed: {error[len(pending_prefix):]}"
    return _known_exit_red_outcome(spec, record, completed, identity, error)


def _memory_limit_arm_outcome(
    spec: ArmSpec, record: Mapping[str, Any], identity: RemoteRunIdentity | None,
    memory_result: Mapping[str, Any],
) -> ArmOutcome:
    lease = dict(record)
    lease["result"] = dict(memory_result)
    return ArmOutcome(
        spec.arm, "red", 137, None, identity,
        error=str(memory_result.get("error") or memory_result.get("status")),
        lease=lease, remote_ticket_accepted=True,
    )


def _outcome_has_memory_limit(outcome: ArmOutcome) -> bool:
    return _find_memory_limit_result(outcome.lease) is not None


def _memory_limit_pair_result(request_id: str, **arms: ArmOutcome) -> dict[str, Any]:
    return {
        "schema": RESULT_SCHEMA, "request_id": request_id, "status": "RED",
        **{name: outcome.to_dict() for name, outcome in arms.items()},
    }


def _candidate_bundle_extra_refs(spec: ArmSpec) -> tuple[str, ...]:
    """Return the paired candidate ref only for commit-pinned pair snapshots."""
    if (spec.arm != "base"
            or spec.snapshot_ref != f"refs/goalflight/remote-ci/{spec.request_id}/base"):
        return ()
    return (f"refs/goalflight/remote-ci/{spec.request_id}/candidate",)


def _setup_failure_detail(outcome: ArmOutcome) -> str | None:
    if outcome.status == "killed-by-deadline":
        return outcome.error
    if outcome.status != "setup-failed":
        return None
    return outcome.error or "remote setup failed"


def _deadline_error(completed: Mapping[str, Any]) -> str:
    detail = completed.get("error")
    label = detail if isinstance(detail, str) else "INCOMPLETE"
    return (
        f"{label}: killed-by-deadline/{completed.get('deadline_kind') or 'unknown'}: "
        f"wall={completed.get('wall_seconds')}s cpu={completed.get('cpu_seconds')}s "
        f"last_progress={completed.get('last_progress')} bytes"
    )


Executor = Callable[..., CommandResult]


class RemoteRunner:
    """Admit, start and observe node-owned runs through one remote primitive."""

    def __init__(self, config: DaemonConfig, *, executor: Executor | None = None,
                 sleeper: Callable[[float], None] = time.sleep) -> None:
        self.config = config
        self.executor = executor or (
            lambda argv, env, timeout, **kwargs:
            run_command(argv, env=env, timeout=timeout, **kwargs)
        )
        self.sleeper = sleeper
        self._inflight: set[tuple[str, str]] = set()
        self._pending_enqueues: set[tuple[str, str]] = set()
        self._request_bundle_cache: dict[
            tuple[str, str, str | None], Path
        ] = {}
        self._request_bundle_cache_lock = threading.Lock()
        self._placement_lock = threading.Lock()
        self._placement_cursor = 0
        try:
            helper_source = Path(__file__).with_name(
                "goalflight_remote_ci_node.py"
            ).read_bytes()
        except OSError as exc:
            raise RemoteCIError(f"cannot read local remote-CI node helper: {exc}") from exc
        self.nodes = {
            name: RemoteNode(
                box, config.admission, self.executor,
                poll_seconds=config.poll_seconds,
                result_tail_bytes=config.result_tail_kib * 1024,
                control_dir=Path("/tmp") / f"gf-ssh-{os.geteuid()}",
                helper_source=helper_source,
                config_path=config.path,
            )
            for name, box in config.boxes.items()
        }

    @staticmethod
    def _owner() -> dict[str, Any]:
        identity = goalflight_compat.process_start_identity(os.getpid())
        start_token = identity.get("start_token") if isinstance(identity, Mapping) else ""
        return {"owner_identity": _owner_identity(), "owner_pid": os.getpid(),
                "owner_start_token": str(start_token or ""),
                "owner_host": socket.gethostname()}

    def _request_bundle_can_serve(
        self, spec: ArmSpec, bundle_path: Path, snapshot_sha: str, basis: str | None,
        extra_refs: Sequence[str], *, deadline: float | None,
    ) -> bool | None:
        """Return thin/full status for a valid cached bundle, or None if unusable."""
        if spec.snapshot_root is None or not spec.snapshot_ref or not bundle_path.is_file():
            return None
        required_refs: dict[str, str] = {}
        for reference in (spec.snapshot_ref, *extra_refs):
            try:
                resolved = _git_output(
                    spec.snapshot_root,
                    ["rev-parse", "--verify", f"{reference}^{{commit}}"],
                    deadline=deadline,
                ).lower()
            except (OSError, RemoteCIError):
                return None
            if reference == spec.snapshot_ref and resolved != snapshot_sha:
                return None
            required_refs[reference] = resolved

        try:
            listed = _run_git_process(
                spec.snapshot_root,
                ["bundle", "list-heads", str(bundle_path)],
                env=_snapshot_git_environment(), text=False,
                timeout=_snapshot_timeout(
                    deadline, BUNDLE_PREPARATION_TIMEOUT_SECONDS,
                ),
            )
            if listed.returncode != 0:
                return None
            advertised: dict[str, str] = {}
            for line in listed.stdout.splitlines():
                object_id, separator, reference = line.partition(b" ")
                if separator:
                    advertised[os.fsdecode(reference)] = object_id.decode("ascii").lower()
            if snapshot_sha not in advertised.values() or any(
                    advertised.get(reference) != object_id
                    for reference, object_id in required_refs.items()
                    if reference != spec.snapshot_ref):
                return None

            verified = _run_git_process(
                spec.snapshot_root,
                ["bundle", "verify", str(bundle_path)],
                env=_snapshot_git_environment(), text=False,
                timeout=_snapshot_timeout(
                    deadline, BUNDLE_PREPARATION_TIMEOUT_SECONDS,
                ),
            )
            if verified.returncode != 0:
                return None
            prerequisites: set[str] = set()
            with bundle_path.open("rb") as stream:
                signature = stream.readline().rstrip(b"\n")
                if signature not in {b"# v2 git bundle", b"# v3 git bundle"}:
                    return None
                for line in stream:
                    if line in {b"\n", b"\r\n"}:
                        break
                    if line.startswith(b"-"):
                        object_id = line[1:].split(None, 1)[0].decode("ascii").lower()
                        if not _SHA_RE.fullmatch(object_id):
                            return None
                        prerequisites.add(object_id)
                    elif not line.strip():
                        break
            if not prerequisites:
                return False
            if not basis:
                return None
            for prerequisite in prerequisites:
                if prerequisite == basis:
                    continue
                ancestry = subprocess.run(
                    ["git", "-C", str(spec.snapshot_root), "merge-base",
                     "--is-ancestor", prerequisite, basis],
                    capture_output=True, env=_snapshot_git_environment(),
                    timeout=_snapshot_timeout(
                        deadline, BUNDLE_PREPARATION_TIMEOUT_SECONDS,
                    ),
                )
                if ancestry.returncode != 0:
                    return None
            return True
        except (OSError, UnicodeDecodeError, subprocess.SubprocessError, RemoteCIError):
            return None

    def _prepare_git_source(
        self, spec: ArmSpec, node: RemoteNode, key: Mapping[str, str],
        lease: Mapping[str, Any],
    ) -> str | None:
        root = spec.snapshot_root
        if root is None or not spec.snapshot_ref or spec.dirty:
            return None
        if self.config.base_overlays or node.box.seat_sibling_links:
            return None
        sha = spec.sha
        lease_id = lease.get("lease_id")
        if not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id):
            return None
        ref = f"refs/goalflight/jobs/{lease_id}"
        commits = [(sha, ref)]
        candidate_sha = spec.candidate_sha.lower()
        candidate_overlay = (
            spec.arm == "base" and spec.overlay and candidate_sha != sha.lower()
        )
        if candidate_overlay:
            commits.append((
                candidate_sha,
                f"refs/goalflight/remote-ci/leases/{lease_id}/candidate",
            ))
        try:
            expected_tree = _git_output(root, ["rev-parse", "--verify", f"{sha}^{{tree}}"])
            if Path(node.box.remote_exec[0]).name == "ssh":
                node = self._fresh_pinned_node(node, lease)
            reserved = node.call(
                "prepare-source", **key, repo=self.config.repo,
                request_id=spec.request_id, arm=spec.arm, sha=sha,
                candidate_sha=candidate_sha, candidate_overlay=candidate_overlay,
                job_ref=ref, reserve=True,
                _transport_timeout=90,
            )
            if not isinstance(reserved, Mapping) or reserved.get("status") != "reserved":
                raise RemoteCIError("node refused Git source reservation")
            node.push_job_commits(root, self.config.repo, commits)
            prepared = node.call(
                "prepare-source", **key, repo=self.config.repo,
                request_id=spec.request_id, arm=spec.arm, sha=sha,
                candidate_sha=candidate_sha, candidate_overlay=candidate_overlay,
                job_ref=ref,
                _transport_timeout=90,
            )
            if not isinstance(prepared, Mapping) or prepared.get("status") != "prepared":
                raise RemoteCIError("node refused Git source preparation")
            checkout = prepared.get("checkout_dir")
            expected_checkout = (
                Path(node.box.managed_run_directory) / "tmp"
                / str(lease.get("lease_id"))
                / (self.config.checkout_basename or "source-checkout")
            )
            if not isinstance(checkout, str) or checkout != str(expected_checkout):
                raise RemoteCIError("node returned an unexpected Git source path")
            verified = node.call(
                "verify-source", **key, repo=self.config.repo,
                request_id=spec.request_id, arm=spec.arm,
                expected_tree=expected_tree,
                _transport_timeout=90,
            )
            if not isinstance(verified, Mapping) or verified.get("status") != "verified":
                raise RemoteCIError("node refused the Git source tree identity gate")
            return checkout
        except (OSError, ValueError, TypeError, subprocess.SubprocessError,
                RemoteCIError) as exc:
            _LOG.info(
                "Git source transport fell back to bundle for %s/%s: %s",
                spec.request_id, spec.arm, type(exc).__name__,
            )
            try:
                node.call(
                    "abandon-source", **key, repo=self.config.repo,
                    request_id=spec.request_id, arm=spec.arm,
                    _transport_timeout=30,
                )
            except Exception:
                pass
            return None

    def _prepare_request_bundle_with_basis(
        self, spec: ArmSpec, node: RemoteNode,
        request_record: dict[str, Any], *,
        transport_timeout: float, admission_deadline: float | None,
        lease_id: str | None = None, lease_token: str | None = None,
    ) -> tuple[Path | None, str | None]:
        basis = None
        diagnostic: dict[str, Any] = {
            "condition": "node-no-confirmed-basis",
            "commit": None,
            "_request_id": spec.request_id,
            "_arm": spec.arm,
        }
        request: dict[str, Any] = {"repo": self.config.repo}
        if lease_id is not None and lease_token is not None:
            request.update(lease_id=lease_id, lease_token=lease_token)
        try:
            response = node.call(
                "bundle-basis", **request,
                _transport_timeout=transport_timeout,
            )
        except RemoteCIError as exc:
            diagnostic.update(
                condition="lookup-error", error_type=type(exc).__name__,
            )
        else:
            candidate = response.get("commit") if isinstance(response, Mapping) else None
            if isinstance(candidate, str):
                if _SHA_RE.fullmatch(candidate.lower()):
                    basis = candidate.lower()
                    diagnostic.update(condition="basis-confirmed", commit=basis)
                else:
                    diagnostic.update(condition="invalid-basis-commit")

        extra_refs = _candidate_bundle_extra_refs(spec)
        bundle_deadline = time.monotonic() + BUNDLE_PREPARATION_TIMEOUT_SECONDS
        if admission_deadline is not None:
            bundle_deadline = min(admission_deadline, bundle_deadline)
        try:
            bundle_path = self._create_request_bundle(
                spec, basis, extra_refs=extra_refs, deadline=bundle_deadline,
                basis_diagnostic=diagnostic,
                expected_snapshot_parent=(
                    spec.head_sha if spec.arm == "candidate" and spec.dirty else None
                ),
            )
        finally:
            request_record["bundle_basis"] = {
                key: value for key, value in diagnostic.items()
                if not key.startswith("_")
            }
            _log_bundle_basis_diagnostic(diagnostic)
        return bundle_path, basis

    def _create_request_bundle(
        self, spec: ArmSpec, basis_commit: str | None, *,
        extra_refs: Sequence[str] = (), deadline: float | None = None,
        basis_diagnostic: dict[str, Any] | None = None,
        expected_snapshot_parent: str | None = None,
    ) -> Path | None:
        if (spec.snapshot_root is None or not spec.snapshot_ref
                or spec.bundle_path is None):
            return None
        snapshot_sha = (spec.snapshot_sha or spec.sha).lower()
        basis = (
            basis_commit.lower()
            if isinstance(basis_commit, str) and _SHA_RE.fullmatch(basis_commit.lower())
            else None
        )
        if basis_commit is not None and basis is None and basis_diagnostic is not None:
            basis_diagnostic["condition"] = "invalid-basis-commit"
        extra_refs = tuple(extra_refs)
        bundle_path = spec.bundle_path
        if (snapshot_sha == spec.candidate_sha.lower()
                and bundle_path.parent.resolve(strict=False)
                == self.config.queue_dir.resolve(strict=False)):
            bundle_path = self.config.queue_dir / f"{spec.request_id}.bundle"
        # In paired queue runs, the base arm is prepared first and may include
        # the candidate ref. That bundle is a safe superset for the candidate
        # arm, so reuse it for the same request, snapshot, and basis.
        cache_key = (spec.request_id, snapshot_sha, basis)
        with self._request_bundle_cache_lock:
            cached_items = tuple(self._request_bundle_cache.items())
        cached_paths = sorted(
            (
                (key, path) for key, path in cached_items
                if key[0] == spec.request_id
            ),
            key=lambda item: item[0] != cache_key,
        )
        for _cached_key, cached_path in cached_paths:
            cached_prerequisites = self._request_bundle_can_serve(
                spec, cached_path, snapshot_sha, basis, extra_refs,
                deadline=deadline,
            )
            if cached_prerequisites is not None:
                if cached_prerequisites:
                    _set_bundle_basis_diagnostic(basis_diagnostic, "basis-used")
                elif basis is not None:
                    _set_bundle_basis_diagnostic(
                        basis_diagnostic, "cached-full-bundle",
                    )
                with self._request_bundle_cache_lock:
                    self._request_bundle_cache[cache_key] = cached_path
                return cached_path
        if spec.snapshot_ref.startswith("refs/"):
            reference_exists = subprocess.run(
                ["git", "-C", str(spec.snapshot_root), "show-ref", "--verify",
                 "--quiet", spec.snapshot_ref],
                capture_output=True, env=_snapshot_git_environment(),
                timeout=_snapshot_timeout(deadline, BUNDLE_PREPARATION_TIMEOUT_SECONDS),
            )
            if reference_exists.returncode != 0:
                raise RemoteCIError("candidate snapshot reference no longer exists")
        else:
            _git_output(
                spec.snapshot_root,
                ["rev-parse", "--verify", f"{spec.snapshot_ref}^{{commit}}"],
                deadline=deadline,
            )
        pinned_ref = (
            "refs/goalflight/remote-ci/bundle-source/" + uuid.uuid4().hex
        )
        _git_output(
            spec.snapshot_root,
            ["update-ref", pinned_ref, snapshot_sha, "0" * len(snapshot_sha)],
            deadline=deadline,
        )
        try:
            bundle = _create_snapshot_bundle(
                spec.snapshot_root, pinned_ref, bundle_path, snapshot_sha,
                basis_commit, extra_refs=extra_refs, deadline=deadline,
                basis_diagnostic=basis_diagnostic,
                expected_snapshot_parent=expected_snapshot_parent,
            )
        finally:
            _git_output(
                spec.snapshot_root,
                ["update-ref", "-d", pinned_ref, snapshot_sha],
                deadline=deadline,
            )
        if bundle is not None:
            with self._request_bundle_cache_lock:
                self._request_bundle_cache[cache_key] = bundle
        return bundle

    def _lease_key(self, record: Mapping[str, Any]) -> tuple[str, str]:
        return (str(record["run_directory"]), str(record["lease_token"]))

    @staticmethod
    def _project_seats_in_use(records: Any, repo: str) -> int | None:
        if not isinstance(records, list):
            return None
        return sum(
            1 for record in records
            if isinstance(record, Mapping)
            and record.get("repo") == repo
            and record.get("state") != "released"
            and isinstance(record.get("token_index"), int)
            and not isinstance(record.get("token_index"), bool)
            and record["token_index"] >= 0
        )

    @staticmethod
    def _disk_floor_skip_cause(box: BoxConfig, health: Mapping[str, Any]) -> str | None:
        floor = box.min_free_gib
        if floor is None:
            return None
        free_gib = health.get("free_disk_gib")
        if (isinstance(free_gib, bool) or not isinstance(free_gib, (int, float))
                or not math.isfinite(free_gib) or free_gib < 0):
            return "disk-space-unknown"
        if free_gib < floor:
            return f"below-disk-floor (free={free_gib:.1f} GiB, floor={floor:g} GiB)"
        return None

    @staticmethod
    def _normalize_hostname(value: str) -> str:
        normalized = value.strip().lower()
        return normalized[:-6] if normalized.endswith(".local") else normalized

    def _eligible_box_names(
        self, box_set: Sequence[str] | None = None,
    ) -> set[str]:
        eligible = set(self.nodes) - set(getattr(self.config, "deny_boxes", ()))
        if box_set is not None:
            eligible.intersection_update(box_set)
        return {
            name for name in eligible
            if self.nodes[name].box.max_concurrent_seats > 0
        }

    def _choose_box_local_r2(
        self, requested: str | None = None, *, excluding: Sequence[str] = (),
        deadline: float | None = None, _with_host: bool = False,
        _require_project_seat: bool = False,
    ) -> str | BoxPlacement:
        ranked: list[tuple[int, float, int, int, str, str, str]] = []
        excluded = set(excluding)
        names = ([requested] if requested is not None else
                 [name for name in sorted(self.nodes) if name not in excluded])
        measured_boxes: list[tuple[str, float, int, bool, str, str | None]] = []
        skip_causes: dict[str, str] = {}
        box_reasons: dict[str, str] = {}
        reached_boxes: set[str] = set()
        saturated_boxes: set[str] = set()
        cpu_unknown_boxes: set[str] = set()
        transient_probe_boxes: set[str] = set()
        disk_unavailable_boxes: set[str] = set()
        resource_floor_boxes: set[str] = set()
        cordoned_boxes: set[str] = set()
        if deadline is None:
            deadline = time.monotonic() + self.config.runner.timeout_seconds
        eligible: list[str] = []
        for name in names:
            node = self.nodes.get(name)
            if node is None:
                skip_causes[name] = "not-configured"
            elif node.box.max_concurrent_seats <= 0:
                skip_causes[name] = "no-seats-configured"
            else:
                eligible.append(name)

        probe_inputs: dict[str, list[str]] = {}
        if time.monotonic() >= deadline:
            for name in eligible:
                skip_causes[name] = "probe-not-started (placement deadline expired)"
        else:
            for name in eligible:
                node = self.nodes[name]
                try:
                    probe_inputs[name] = [
                        _expand_profile_value(
                            path, node.box.env, f"boxes.{name}.required_paths",
                        )
                        for path in node.box.required_paths
                    ]
                except RemoteCIError as exc:
                    box_reasons[name] = "unhealthy"
                    skip_causes[name] = f"probe-error ({exc})"

        def record_health(name: str, health: Any, leases: Any) -> None:
            if not isinstance(health, Mapping):
                reached_boxes.add(name)
                box_reasons[name] = "unhealthy"
                skip_causes[name] = "bad-load (malformed health response)"
                return
            if _health_is_cordoned(health):
                reached_boxes.add(name)
                box_reasons[name] = "cordoned"
                cordoned_boxes.add(name)
                skip_causes[name] = "cordoned"
                return
            if health.get("status") == "unknown":
                reason = health.get("reason")
                detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                if reason == "admission-lock-timeout":
                    reached_boxes.add(name)
                    box_reasons[name] = "busy"
                    saturated_boxes.add(name)
                    skip_causes[name] = f"saturated ({detail})"
                    return
                skip_causes[name] = f"health-unknown ({detail})"
                return
            reached_boxes.add(name)
            box_reasons[name] = "unhealthy"
            if health.get("status") == "unhealthy":
                reason = health.get("reason")
                detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                skip_causes[name] = f"unhealthy ({detail})"
                return
            missing_paths = health.get("missing_required_paths", [])
            if missing_paths:
                skip_causes[name] = (
                    "missing-paths (" + ", ".join(str(path) for path in missing_paths) + ")"
                )
                return
            if health.get("admission_busy") is True:
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = "saturated (admission lock is busy)"
                return
            if (health.get("resource_floor_refuses") is True
                    or health.get("reason") == "resource-floor"):
                box_reasons[name] = "busy"
                resource_floor_boxes.add(name)
                skip_causes[name] = "resource-floor"
                return
            measured = health.get("load", {})
            if not isinstance(measured, Mapping):
                skip_causes[name] = "bad-load (missing load sample)"
                return
            hostname = measured.get("hostname")
            peer_address = health.get("peer_address")
            busy = measured.get("cpu_busy_fraction")
            load = measured.get("load1")
            tokens = health.get("tokens", {})
            if (not isinstance(hostname, str) or not hostname.strip()
                    or any(character.isspace() or ord(character) < 32
                           for character in hostname)):
                skip_causes[name] = "bad-load (missing measured hostname)"
                return
            node = self.nodes[name]
            expected = node.box.expected_hostname
            if self._normalize_hostname(hostname) != self._normalize_hostname(expected):
                skip_causes[name] = (
                    f"hostname-mismatch (expected={expected}, measured={hostname})"
                )
                return
            if (_with_host or Path(node.box.remote_exec[0]).name == "ssh"):
                peer_address = _health_peer_address(health)
                if peer_address is None:
                    skip_causes[name] = "bad-load (missing or invalid SSH peer address)"
                    return
            if busy is None or load is None:
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = "saturated (CPU sample is unknown)"
                return
            if (isinstance(load, bool) or not isinstance(load, (int, float))
                    or isinstance(busy, bool) or not isinstance(busy, (int, float))
                    or not math.isfinite(load) or not math.isfinite(busy)
                    or not 0 <= busy <= 1):
                skip_causes[name] = f"bad-load (load1={load!r}, busy={busy!r})"
                return
            disk_cause = self._disk_floor_skip_cause(node.box, health)
            if disk_cause is not None:
                box_reasons[name] = "busy"
                disk_unavailable_boxes.add(name)
                skip_causes[name] = disk_cause
                return
            if (float(load) >= SATURATION_LOAD_FACTOR * node.box.p_cores
                    and float(busy) >= SATURATION_BUSY_FRACTION):
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = f"saturated (load1={float(load):g}, busy={float(busy):.3f})"
                return
            score = max(
                float(load) / (SATURATION_LOAD_FACTOR * node.box.p_cores),
                float(busy),
            )
            free = tokens.get("free", 0) if isinstance(tokens, Mapping) else 0
            if isinstance(free, bool) or not isinstance(free, int):
                free = 0
            project_seats_in_use = self._project_seats_in_use(leases, self.config.repo)
            measured_boxes.append((
                name, score, free,
                project_seats_in_use is not None
                and project_seats_in_use < node.box.max_concurrent_seats,
                hostname, peer_address,
            ))

        def probe_health(name: str, required_paths: list[str]) -> tuple[Any, Any]:
            def transport_timeout() -> float:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RemoteTransportTimeoutError(
                        "placement deadline expired before Studio health probe",
                    )
                return min(REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS, remaining)

            for attempt in range(3):
                try:
                    node = self.nodes[name]
                    health = node.call(
                        "health",
                        _transport_timeout=transport_timeout(),
                        required_paths=required_paths,
                    )
                    if (isinstance(health, Mapping)
                            and health.get("status") == "unknown"
                            and health.get("reason") == "admission-lock-timeout"):
                        return health, None
                    if (isinstance(health, Mapping)
                            and health.get("admission_busy") is True
                            and Path(node.box.remote_exec[0]).name != "ssh"):
                        return health, None
                    if (isinstance(health, Mapping)
                            and Path(node.box.remote_exec[0]).name == "ssh"):
                        # Placement returns this address for the run transport.
                        # Probe health again through that exact pinned SSH path
                        # so a route that cannot run is never admitted as healthy.
                        peer_address = _health_peer_address(health)
                        if peer_address is None:
                            return health, None
                        node = node.with_pinned_host(peer_address)
                        health = node.call(
                            "health",
                            _transport_timeout=transport_timeout(),
                            required_paths=required_paths,
                        )
                        if (isinstance(health, Mapping)
                                and health.get("status") == "unknown"
                                and health.get("reason") == "admission-lock-timeout"):
                            return health, None
                        if (isinstance(health, Mapping)
                                and health.get("admission_busy") is True):
                            return health, None
                        if _health_peer_address(health) is None:
                            return health, None
                    try:
                        leases = node.call(
                            "list", repo=self.config.repo, active_only=True,
                            _transport_timeout=transport_timeout(),
                        )
                    except Exception:
                        # Unknown project occupancy is not treated as a free seat.
                        leases = None
                    return health, leases
                except RemoteTransportError as exc:
                    if attempt == 2 or not _is_transient_health_probe_error(exc):
                        raise
                    backoff = min(max(self.config.poll_seconds, 0.05), 0.25)
                    if (time.monotonic() + backoff
                            + REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS >= deadline):
                        raise
                    self.sleeper(backoff)

        if probe_inputs:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(probe_inputs), thread_name_prefix="remote-ci-health",
            ) as probes:
                futures = {
                    probes.submit(
                        probe_health, name, required_paths,
                    ): name
                    for name, required_paths in probe_inputs.items()
                }
                for future in concurrent.futures.as_completed(futures):
                    name = futures[future]
                    try:
                        health, leases = future.result()
                    except RemoteTransportTimeoutError as exc:
                        skip_causes[name] = f"timeout ({exc})"
                    except RemoteCIError as exc:
                        if _is_unknown_cpu_probe_error(exc):
                            reached_boxes.add(name)
                            cpu_unknown_boxes.add(name)
                            skip_causes[name] = f"health-unknown (CPU sample: {exc})"
                        elif (_is_transient_health_probe_error(exc)
                              and (requested is not None
                                   or "connection refused" not in str(exc).lower())):
                            reached_boxes.add(name)
                            transient_probe_boxes.add(name)
                            skip_causes[name] = f"health-unknown (transient probe: {exc})"
                        else:
                            box_reasons[name] = "unhealthy"
                            skip_causes[name] = f"probe-error ({exc})"
                    else:
                        record_health(name, health, leases)
        if not measured_boxes:
            details = "; ".join(
                f"{name}: {skip_causes.get(name, 'no eligible health result')}"
                for name in names
            )
            if any(cause.startswith(("timeout", "probe-not-started", "health-unknown"))
                   for cause in skip_causes.values()):
                raise HealthProbeUnknown(
                    "could not probe Studio health; placement is unknown"
                    + (f"; {details}" if details else "; no boxes to probe")
                )
            if reached_boxes:
                unhealthy_boxes = {
                    name for name in reached_boxes
                    if ((requested is not None
                         or getattr(self.config, "admission_mode", None) != "box")
                        and skip_causes.get(name, "").startswith("unhealthy ("))
                }
                temporary_unavailable = (
                    saturated_boxes | cordoned_boxes | disk_unavailable_boxes
                    | resource_floor_boxes | cpu_unknown_boxes | transient_probe_boxes
                    | unhealthy_boxes
                )
                if reached_boxes <= temporary_unavailable:
                    reasons = [reason for present, reason in (
                        (bool(reached_boxes & saturated_boxes), "saturated"),
                        (bool(unhealthy_boxes), "unhealthy"),
                        (bool(reached_boxes & cpu_unknown_boxes), "CPU sample unknown"),
                        (bool(reached_boxes & transient_probe_boxes), "health probe unavailable"),
                        (bool(reached_boxes & cordoned_boxes), "cordoned"),
                        (bool(reached_boxes & disk_unavailable_boxes), "below configured disk floor"),
                        (bool(reached_boxes & resource_floor_boxes), "resource floor"),
                    ) if present]
                    error = NoCapacityAvailable(
                        "studios " + " or ".join(reasons)
                        + (f"; {details}" if details else "")
                    )
                    error.box_reasons = box_reasons.copy()
                    if unhealthy_boxes:
                        error.retryable_unhealthy_boxes = frozenset(unhealthy_boxes)
                    raise error
                raise NoHealthyBox(
                    "no healthy Studio" + (f"; {details}" if details else "; no boxes to probe")
                )
            raise NoHealthyBox(
                "no healthy Studio" + (f"; {details}" if details else "; no boxes to probe")
            )
        with self._placement_lock:
            cursor = self._placement_cursor % max(1, len(names))
            project_seat_candidates = [
                row for row in measured_boxes if row[3]
            ]
            if _require_project_seat and not project_seat_candidates:
                raise NoCapacityAvailable(
                    f"no free project seat on box {requested!r}"
                )
            candidates = project_seat_candidates or measured_boxes
            for name, score, free, _has_project_seat, hostname, peer_address in candidates:
                position = names.index(name)
                rotation = (position - cursor) % max(1, len(names))
                if project_seat_candidates:
                    ranked.append((0, score, 0, rotation, name, hostname, peer_address))
                else:
                    ranked.append((0 if free > 0 else 1, score, -free, rotation,
                                   name, hostname, peer_address))
            selected = min(ranked)
            if requested is None:
                self._placement_cursor = (names.index(selected[4]) + 1) % len(names)
            if _with_host:
                assert selected[6] is not None
                return BoxPlacement(selected[4], selected[5], selected[6])
            return selected[4]
    def choose_box(
        self, requested: str | None = None, *, excluding: Sequence[str] = (),
        deadline: float | None = None, _with_host: bool = False,
        _require_project_seat: bool = False, box_set: Sequence[str] | None = None,
    ) -> str | BoxPlacement:
        if deadline is None:
            deadline = time.monotonic() + self.config.runner.timeout_seconds
        drain_boxes = _drain_unavailable_boxes(self.config)
        denied_boxes = set(getattr(self.config, "deny_boxes", ()))
        configured_boxes = set(self.nodes)
        eligible_boxes = self._eligible_box_names(box_set)
        if not eligible_boxes:
            if box_set is not None:
                reasons = []
                for name in box_set:
                    if name not in configured_boxes:
                        reason = "not configured"
                    elif name in denied_boxes:
                        reason = "denied by project policy"
                    elif self.nodes[name].box.max_concurrent_seats <= 0:
                        reason = "no seats configured"
                    else:
                        reason = "not eligible"
                    reasons.append(f"{name}: {reason}")
                raise NoHealthyBox(
                    "requested box set has no eligible boxes in the daemon pool "
                    "after deny_boxes and seat limits; " + "; ".join(reasons)
                )
            raise NoHealthyBox(
                "no configured Studio is eligible after deny_boxes and seat limits"
            )
        single_box_pin = box_set is not None and len(box_set) == 1
        if requested is not None and requested not in eligible_boxes:
            if box_set is not None and requested in box_set and not single_box_pin:
                raise NoHealthyBox(
                    f"box {requested!r} is not eligible in this multi-box request"
                )
            raise NoCapacityAvailable(
                f"box {requested!r} is outside the request's eligible box set"
            )
        excluded = (
            (set(excluding) - {requested}) | drain_boxes | denied_boxes
            | (configured_boxes - eligible_boxes)
        )
        if requested is not None and requested in drain_boxes:
            raise NoCapacityAvailable(
                f"box {requested} is unavailable while a project drain is held"
            )
        candidate_names = {requested} if requested is not None else eligible_boxes
        remaining_names = candidate_names - excluded
        if not remaining_names:
            details = []
            for name in sorted(candidate_names):
                if name in drain_boxes:
                    reason = "unavailable while a project drain is held"
                elif name in denied_boxes:
                    reason = "denied by project policy"
                elif name in excluding:
                    reason = "excluded after a previous placement attempt"
                elif name not in eligible_boxes:
                    reason = "not eligible in this request"
                else:
                    reason = "excluded from this placement attempt"
                details.append(f"{name}: {reason}")
            if candidate_names & drain_boxes:
                raise NoCapacityAvailable(
                    "no eligible Studio remains; " + "; ".join(details)
                )
            if single_box_pin and candidate_names & set(excluding):
                raise NoCapacityAvailable(
                    "no eligible Studio remains; " + "; ".join(details)
                )
            raise NoHealthyBox(
                "no healthy Studio remains; " + "; ".join(details)
            )
        chooser = (self._choose_box_local_r2
                   if getattr(self.config, "fallback", "local") != "queue"
                   else self._choose_box_queue)
        try:
            return chooser(
                requested, excluding=tuple(sorted(excluded)),
                deadline=deadline, _with_host=_with_host,
                _require_project_seat=_require_project_seat,
            )
        except NoCapacityAvailable as exc:
            if requested is not None:
                raise
            per_box_reasons = getattr(exc, "box_reasons", {})
            blocking_admission = getattr(self.config, "admission_mode", None) != "box"
            retryable_unhealthy = (
                frozenset(getattr(exc, "retryable_unhealthy_boxes", ()))
                if blocking_admission else frozenset()
            )
            if box_set is not None and all(
                (
                    "unconfigured" if name not in configured_boxes
                    else "denied" if name in denied_boxes
                    else "unconfigured" if self.nodes[name].box.max_concurrent_seats <= 0
                    else "unavailable" if name in drain_boxes or name in excluding
                    else per_box_reasons.get(name, "unknown")
                ) in {"cordoned", "denied", "unconfigured", "unhealthy"}
                and name not in retryable_unhealthy
                for name in box_set
            ):
                raise NoHealthyBox(
                    f"requested box set has no uncordoned eligible box: {exc}"
                ) from exc
            raise
        except HealthProbeUnknown as exc:
            if getattr(self.config, "admission_mode", None) == "box":
                raise
            placement_names = (
                {requested} if requested is not None
                else set(box_set) if box_set is not None
                else configured_boxes
            )
            denied_box_names = frozenset(placement_names & denied_boxes)
            if denied_box_names:
                error = HealthProbeUnknown(
                    f"{exc}; " + "; ".join(
                        f"{name}: denied" for name in sorted(denied_box_names)
                    )
                )
                error.denied_box_names = denied_box_names
                raise error from exc
            raise

    def _choose_box_queue(
        self, requested: str | None = None, *, excluding: Sequence[str] = (),
        deadline: float | None = None, _with_host: bool = False,
        _require_project_seat: bool = False,
    ) -> str | BoxPlacement:
        ranked: list[tuple[int, float, int, int, str, str, str]] = []
        excluded = set(excluding)
        names = ([requested] if requested is not None else
                 [name for name in sorted(self.nodes) if name not in excluded])
        measured_boxes: list[tuple[str, float, int, bool, str, str | None]] = []
        skip_causes: dict[str, str] = {}
        box_reasons: dict[str, str] = {}
        reached_boxes: set[str] = set()
        saturated_boxes: set[str] = set()
        capacity_unavailable_boxes: set[str] = set()
        cpu_unknown_boxes: set[str] = set()
        transient_probe_boxes: set[str] = set()
        disk_unavailable_boxes: set[str] = set()
        resource_floor_boxes: set[str] = set()
        cordoned_boxes: set[str] = set()
        # Invariant: a reached box that is only saturated or out of tokens is temporarily
        # unavailable, never excluded or added to tried, and may be re-pinned; only hard
        # failures (unhealthy, hostname mismatch, missing paths, bad load) exclude a box.
        # Wait while any reached box is temporarily unavailable and the admission deadline
        # remains; after any saturation seen, deadline expiry means studios-saturated.
        if deadline is None:
            deadline = time.monotonic() + self.config.runner.timeout_seconds
        eligible: list[str] = []
        for name in names:
            node = self.nodes.get(name)
            if node is None:
                skip_causes[name] = "not-configured"
            elif node.box.max_concurrent_seats <= 0:
                skip_causes[name] = "no-seats-configured"
            else:
                eligible.append(name)

        probe_inputs: dict[str, list[str]] = {}
        if time.monotonic() >= deadline:
            for name in eligible:
                skip_causes[name] = "probe-not-started (placement deadline expired)"
        else:
            for name in eligible:
                node = self.nodes[name]
                try:
                    probe_inputs[name] = [
                        _expand_profile_value(
                            path, node.box.env, f"boxes.{name}.required_paths",
                        )
                        for path in node.box.required_paths
                    ]
                except RemoteCIError as exc:
                    box_reasons[name] = "unhealthy"
                    skip_causes[name] = f"probe-error ({exc})"

        def record_health(name: str, health: Any, leases: Any) -> None:
            if not isinstance(health, Mapping):
                reached_boxes.add(name)
                box_reasons[name] = "unhealthy"
                skip_causes[name] = "bad-load (malformed health response)"
                return
            if _health_is_cordoned(health):
                reached_boxes.add(name)
                box_reasons[name] = "cordoned"
                cordoned_boxes.add(name)
                skip_causes[name] = "cordoned"
                return
            if health.get("status") == "unknown":
                reason = health.get("reason")
                detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                if reason == "admission-lock-timeout":
                    reached_boxes.add(name)
                    box_reasons[name] = "busy"
                    saturated_boxes.add(name)
                    skip_causes[name] = f"saturated ({detail})"
                    return
                skip_causes[name] = f"health-unknown ({detail})"
                return
            reached_boxes.add(name)
            box_reasons[name] = "unhealthy"
            if health.get("status") == "unhealthy":
                reason = health.get("reason")
                detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                skip_causes[name] = f"unhealthy ({detail})"
                return
            missing_paths = health.get("missing_required_paths", [])
            if missing_paths:
                skip_causes[name] = (
                    "missing-paths (" + ", ".join(str(path) for path in missing_paths) + ")"
                )
                return
            if health.get("admission_busy") is True:
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = "saturated (admission lock is busy)"
                return
            if (health.get("resource_floor_refuses") is True
                    or health.get("reason") == "resource-floor"):
                box_reasons[name] = "busy"
                resource_floor_boxes.add(name)
                skip_causes[name] = "resource-floor"
                return
            measured = health.get("load", {})
            if not isinstance(measured, Mapping):
                skip_causes[name] = "bad-load (missing load sample)"
                return
            hostname = measured.get("hostname")
            peer_address = health.get("peer_address")
            busy = measured.get("cpu_busy_fraction")
            load = measured.get("load1")
            tokens = health.get("tokens", {})
            if (not isinstance(hostname, str) or not hostname.strip()
                    or any(character.isspace() or ord(character) < 32
                           for character in hostname)):
                skip_causes[name] = "bad-load (missing measured hostname)"
                return
            node = self.nodes[name]
            expected = node.box.expected_hostname
            if self._normalize_hostname(hostname) != self._normalize_hostname(expected):
                skip_causes[name] = (
                    f"hostname-mismatch (expected={expected}, measured={hostname})"
                )
                return
            if (_with_host or Path(node.box.remote_exec[0]).name == "ssh"):
                peer_address = _health_peer_address(health)
                if peer_address is None:
                    skip_causes[name] = "bad-load (missing or invalid SSH peer address)"
                    return
            if busy is None or load is None:
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = "saturated (CPU sample is unknown)"
                return
            if (isinstance(load, bool) or not isinstance(load, (int, float))
                    or isinstance(busy, bool) or not isinstance(busy, (int, float))
                    or not math.isfinite(load) or not math.isfinite(busy)
                    or not 0 <= busy <= 1):
                skip_causes[name] = f"bad-load (load1={load!r}, busy={busy!r})"
                return
            disk_cause = self._disk_floor_skip_cause(node.box, health)
            if disk_cause is not None:
                box_reasons[name] = "busy"
                disk_unavailable_boxes.add(name)
                skip_causes[name] = disk_cause
                return
            if (float(load) >= SATURATION_LOAD_FACTOR * node.box.p_cores
                    and float(busy) >= SATURATION_BUSY_FRACTION):
                box_reasons[name] = "busy"
                saturated_boxes.add(name)
                skip_causes[name] = f"saturated (load1={float(load):g}, busy={float(busy):.3f})"
                return
            score = max(
                float(load) / (SATURATION_LOAD_FACTOR * node.box.p_cores),
                float(busy),
            )
            free = tokens.get("free", 0) if isinstance(tokens, Mapping) else 0
            if isinstance(free, bool) or not isinstance(free, int):
                free = 0
            if free <= 0 and self.config.fallback == "queue":
                box_reasons[name] = "busy"
                capacity_unavailable_boxes.add(name)
                skip_causes[name] = "no-free-tokens"
                return
            project_seats_in_use = self._project_seats_in_use(leases, self.config.repo)
            measured_boxes.append((
                name, score, free,
                project_seats_in_use is not None
                and project_seats_in_use < node.box.max_concurrent_seats,
                hostname, peer_address,
            ))

        def probe_health(name: str, required_paths: list[str]) -> tuple[Any, Any]:
            def transport_timeout() -> float:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RemoteTransportTimeoutError(
                        "placement deadline expired before Studio health probe",
                    )
                return min(REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS, remaining)

            for attempt in range(3):
                try:
                    node = self.nodes[name]
                    health = node.call(
                        "health",
                        _transport_timeout=transport_timeout(),
                        required_paths=required_paths,
                    )
                    if (isinstance(health, Mapping)
                            and health.get("status") == "unknown"
                            and health.get("reason") == "admission-lock-timeout"):
                        return health, None
                    if (isinstance(health, Mapping)
                            and health.get("admission_busy") is True
                            and Path(node.box.remote_exec[0]).name != "ssh"):
                        return health, None
                    if (isinstance(health, Mapping)
                            and Path(node.box.remote_exec[0]).name == "ssh"):
                        peer_address = _health_peer_address(health)
                        if peer_address is None:
                            return health, None
                        node = node.with_pinned_host(peer_address)
                        health = node.call(
                            "health",
                            _transport_timeout=transport_timeout(),
                            required_paths=required_paths,
                        )
                        if (isinstance(health, Mapping)
                                and health.get("status") == "unknown"
                                and health.get("reason") == "admission-lock-timeout"):
                            return health, None
                        if (isinstance(health, Mapping)
                                and health.get("admission_busy") is True):
                            return health, None
                        if _health_peer_address(health) is None:
                            return health, None
                    try:
                        leases = node.call(
                            "list", repo=self.config.repo, active_only=True,
                            _transport_timeout=transport_timeout(),
                        )
                    except Exception:
                        # Unknown project occupancy is not treated as a free seat.
                        leases = None
                    return health, leases
                except RemoteTransportError as exc:
                    if attempt == 2 or not _is_transient_health_probe_error(exc):
                        raise
                    backoff = min(max(self.config.poll_seconds, 0.05), 0.25)
                    if (time.monotonic() + backoff
                            + REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS >= deadline):
                        raise
                    self.sleeper(backoff)

        if probe_inputs:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(probe_inputs), thread_name_prefix="remote-ci-health",
            ) as probes:
                futures = {
                    probes.submit(
                        probe_health, name, required_paths,
                    ): name
                    for name, required_paths in probe_inputs.items()
                }
                for future in concurrent.futures.as_completed(futures):
                    name = futures[future]
                    try:
                        health, leases = future.result()
                    except RemoteTransportTimeoutError as exc:
                        skip_causes[name] = f"timeout ({exc})"
                    except RemoteCIError as exc:
                        if _is_unknown_cpu_probe_error(exc):
                            reached_boxes.add(name)
                            cpu_unknown_boxes.add(name)
                            skip_causes[name] = f"health-unknown (CPU sample: {exc})"
                        elif (_is_transient_health_probe_error(exc)
                              and (requested is not None
                                   or "connection refused" not in str(exc).lower())):
                            reached_boxes.add(name)
                            transient_probe_boxes.add(name)
                            skip_causes[name] = f"health-unknown (transient probe: {exc})"
                        else:
                            box_reasons[name] = "unhealthy"
                            skip_causes[name] = f"probe-error ({exc})"
                    else:
                        record_health(name, health, leases)
        if not measured_boxes:
            details = "; ".join(
                f"{name}: {skip_causes.get(name, 'no eligible health result')}"
                for name in names
            )
            if any(cause.startswith(("timeout", "probe-not-started", "health-unknown"))
                   for cause in skip_causes.values()):
                raise HealthProbeUnknown(
                    "could not probe Studio health; placement is unknown"
                    + (f"; {details}" if details else "; no boxes to probe")
                )
            if reached_boxes:
                unhealthy_boxes = {
                    name for name in reached_boxes
                    if ((requested is not None
                         or getattr(self.config, "admission_mode", None) != "box")
                        and skip_causes.get(name, "").startswith("unhealthy ("))
                }
                if (self.config.fallback == "queue"
                        and reached_boxes & (saturated_boxes | capacity_unavailable_boxes
                                              | cordoned_boxes | disk_unavailable_boxes
                                              | resource_floor_boxes | cpu_unknown_boxes
                                              | transient_probe_boxes | unhealthy_boxes)):
                    reasons = [reason for present, reason in (
                        (bool(reached_boxes & saturated_boxes), "saturated"),
                        (bool(unhealthy_boxes), "unhealthy"),
                        (bool(reached_boxes & cpu_unknown_boxes), "CPU sample unknown"),
                        (bool(reached_boxes & transient_probe_boxes), "health probe unavailable"),
                        (bool(reached_boxes & cordoned_boxes), "cordoned"),
                        (bool(reached_boxes & capacity_unavailable_boxes), "out of tokens"),
                        (bool(reached_boxes & disk_unavailable_boxes), "below configured disk floor"),
                        (bool(reached_boxes & resource_floor_boxes), "resource floor"),
                    ) if present]
                    if not (saturated_boxes or cordoned_boxes or disk_unavailable_boxes
                            or resource_floor_boxes or cpu_unknown_boxes
                            or transient_probe_boxes or unhealthy_boxes):
                        reasons = ["out of tokens"]
                    error = NoCapacityAvailable(
                        "studios " + " or ".join(reasons)
                        + (f"; {details}" if details else "")
                    )
                    error.box_reasons = box_reasons.copy()
                    if unhealthy_boxes:
                        error.retryable_unhealthy_boxes = frozenset(unhealthy_boxes)
                    raise error
                raise NoHealthyBox(
                    "no healthy Studio" + (f"; {details}" if details else "; no boxes to probe")
                )
            raise NoHealthyBox(
                "no healthy Studio" + (f"; {details}" if details else "; no boxes to probe")
            )
        with self._placement_lock:
            cursor = self._placement_cursor % max(1, len(names))
            project_seat_candidates = [
                row for row in measured_boxes if row[3]
            ]
            if _require_project_seat and not project_seat_candidates:
                raise NoCapacityAvailable(
                    f"no free project seat on box {requested!r}"
                )
            candidates = project_seat_candidates or measured_boxes
            for name, score, free, _has_project_seat, hostname, peer_address in candidates:
                position = names.index(name)
                rotation = (position - cursor) % max(1, len(names))
                if project_seat_candidates:
                    ranked.append((0, score, 0, rotation, name, hostname, peer_address))
                else:
                    ranked.append((0 if free > 0 else 1, score, -free, rotation,
                                   name, hostname, peer_address))
            selected = min(ranked)
            if requested is None:
                self._placement_cursor = (names.index(selected[4]) + 1) % len(names)
            if _with_host:
                assert selected[6] is not None
                return BoxPlacement(selected[4], selected[5], selected[6])
            return selected[4]

    def _node_for_lease(
        self, node: RemoteNode, record: Mapping[str, Any],
    ) -> RemoteNode:
        box_name = record.get("box", node.box.name)
        if not isinstance(box_name, str) or not box_name:
            raise AmbiguousRemoteError("remote lease has no configured box name")
        configured_node = self.nodes.get(box_name)
        if configured_node is None:
            raise AmbiguousRemoteError(
                f"remote lease names unknown configured box {box_name!r}"
            )
        if node.box.name != box_name:
            raise AmbiguousRemoteError(
                f"remote lease box {box_name!r} differs from configured box "
                f"{node.box.name!r}"
            )
        identity = record.get("remote_run")
        if identity is not None and not isinstance(identity, Mapping):
            raise AmbiguousRemoteError("remote lease has an invalid run identity")
        hostname = record.get("measured_hostname")
        if not isinstance(hostname, str) or not hostname.strip():
            raise AmbiguousRemoteError("remote lease has no measured node hostname")
        if self._normalize_hostname(hostname) != self._normalize_hostname(
            configured_node.box.expected_hostname,
        ):
            raise AmbiguousRemoteError(
                f"remote lease host {hostname!r} differs from configured box "
                f"{configured_node.box.expected_hostname!r}"
            )
        address = record.get("destination_address")
        if not isinstance(address, str) or not address:
            raise AmbiguousRemoteError("remote lease has no persisted peer address")
        if isinstance(identity, Mapping):
            host = identity.get("host")
            if (not isinstance(host, str)
                    or self._normalize_hostname(host) != self._normalize_hostname(hostname)):
                raise AmbiguousRemoteError(
                    "remote run hostname differs from its persisted lease hostname"
                )
            if identity.get("address") != address:
                raise AmbiguousRemoteError(
                    "remote run address differs from its persisted lease address"
                )
        try:
            ipaddress.ip_address(address)
        except ValueError as exc:
            raise AmbiguousRemoteError(
                f"remote lease peer address {address!r} is invalid"
            ) from exc
        return configured_node

    def _fresh_pinned_node(
        self, node: RemoteNode, record: Mapping[str, Any],
    ) -> RemoteNode:
        configured_node = self._node_for_lease(node, record)
        if Path(configured_node.box.remote_exec[0]).name != "ssh":
            return configured_node
        return _verified_control_node(configured_node)

    def _owns(self, record: Mapping[str, Any]) -> bool:
        return (
            record.get("owner_host") == socket.gethostname()
            and record.get("owner_pid") == os.getpid()
            and self._owner_alive(record) is True
        )

    @staticmethod
    def _owner_alive(record: Mapping[str, Any]) -> bool | None:
        if record.get("owner_host") != socket.gethostname():
            return None
        pid = record.get("owner_pid")
        token = record.get("owner_start_token")
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
            return None
        if not isinstance(token, str) or not token:
            return None
        return goalflight_compat.process_identity_matches(pid, token)

    def _status(
        self, node: "RemoteNode", key: Mapping[str, str], *, phase: str,
        overall_deadline: float | Callable[[], float] | None = None,
        phase_deadline: float | Callable[[], float | None] | None = None,
        disable_multiplexing: bool = False,
        on_retry: Callable[[], None] | None = None,
        max_attempts: int | None = None,
    ) -> Mapping[str, Any] | None:
        if overall_deadline is not None:
            def deadline_value(value):
                return value() if callable(value) else value

            attempts = 0
            last_error: RemoteCIError | None = None
            started = time.monotonic()
            backoff_cap = REMOTE_STATUS_TIMEOUT_SECONDS / 4
            backoff = min(self.config.poll_seconds, backoff_cap)
            force_no_multiplexing = disable_multiplexing
            while True:
                now = time.monotonic()
                overall_limit = deadline_value(overall_deadline)
                overall_remaining = overall_limit - now
                if overall_remaining <= 0:
                    detail = repr(last_error) if last_error is not None else "no status RPC attempted"
                    elapsed = now - started
                    raise RemoteTransportTimeoutError(
                        f"{phase} failed: overall result deadline expired after "
                        f"{elapsed:.3f}s elapsed; attempts={attempts}; last error={detail}"
                    ) from last_error
                phase_limit = (
                    deadline_value(phase_deadline) if force_no_multiplexing else None
                )
                phase_remaining = (
                    phase_limit - now if phase_limit is not None else overall_remaining
                )
                if phase_limit is not None and phase_remaining <= 0:
                    return None
                remaining = min(overall_remaining, phase_remaining)
                attempts += 1
                try:
                    return node.call(
                        "status", **key,
                        _transport_timeout=min(REMOTE_STATUS_TIMEOUT_SECONDS, remaining),
                        _disable_multiplexing=force_no_multiplexing,
                    )
                except (RemoteTransportTimeoutError, RemoteTransportError) as exc:
                    last_error = exc
                    force_no_multiplexing = True
                    if on_retry is not None:
                        on_retry()
                    if max_attempts is not None and attempts >= max_attempts:
                        raise RemoteTransportTimeoutError(
                            f"{phase} failed after {attempts} attempts "
                            f"(deadline per attempt={REMOTE_STATUS_TIMEOUT_SECONDS:g}s; "
                            f"last error={exc!r})"
                        ) from exc
                    now = time.monotonic()
                    overall_remaining = deadline_value(overall_deadline) - now
                    if overall_remaining <= 0:
                        continue
                    phase_limit = deadline_value(phase_deadline)
                    phase_remaining = (
                        phase_limit - now if phase_limit is not None else overall_remaining
                    )
                    if phase_limit is not None and phase_remaining <= 0:
                        return None
                    remaining = min(overall_remaining, phase_remaining)
                    self.sleeper(min(backoff, remaining))
                    backoff = min(backoff * 2, backoff_cap)
                except RemoteCIError as exc:
                    raise RemoteCIError(f"{phase} failed: {exc}") from exc

        for attempt in range(2):
            try:
                return node.call(
                    "status", **key,
                    _transport_timeout=REMOTE_STATUS_TIMEOUT_SECONDS,
                )
            except RemoteTransportTimeoutError as exc:
                if attempt == 1:
                    raise RemoteTransportTimeoutError(
                        f"{phase} failed after {attempt + 1} attempts (deadline per attempt={REMOTE_STATUS_TIMEOUT_SECONDS:g}s; last error={exc!r})"
                    ) from exc
            except RemoteCIError as exc:
                raise RemoteCIError(f"{phase} failed: {exc}") from exc
        raise AssertionError("status retry loop exhausted")

    def _release_forgotten(
        self, node: "RemoteNode", record: Mapping[str, Any], *,
        transport_timeout: float = 30.0,
    ) -> str:
        """Release a lease this live process admitted and then dropped.

        Reap treats a live owner as busy. That is right for a run this process
        is inside, and wrong for one whose enqueue or release reply was lost:
        the owner pid is still the daemon, so nobody else will cancel it.
        """
        node = self._node_for_lease(node, record)
        key = {"run_dir": record["run_directory"], "lease_token": record["lease_token"]}
        fresh = self._status(node, key, phase="forgotten-run status")
        if fresh.get("state") == "released":
            return "finished"
        if (not self._owns(fresh)
                or (fresh.get("request_id"), fresh.get("arm")) in self._pending_enqueues
                or self._lease_key(fresh) in self._inflight):
            return "owned"
        expected = {name: fresh.get(name) for name in
                    ("owner_host", "owner_pid", "owner_start_token", "owner_identity")}
        if fresh.get("state") == "running" and fresh.get("remote_run"):
            return node.call("cancel", **key, identity=fresh["remote_run"],
                             _transport_timeout=transport_timeout,
                             expected_owner=expected)["status"]
        try:
            return node.call("release", **key, expected_owner=expected,
                             _transport_timeout=transport_timeout)["status"]
        except RemoteCIError:
            if not fresh.get("remote_run"):
                return "unknown"
            return node.call("cancel", **key, identity=fresh["remote_run"],
                             _transport_timeout=transport_timeout,
                             expected_owner=expected)["status"]

    def _recover_other_forgotten(
        self, node: "RemoteNode", *, deadline: float | None = None,
    ) -> None:
        timeout = 30.0
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            timeout = min(timeout, remaining / 2)
            if timeout < REMOTE_TRANSPORT_ALLOWANCE_SECONDS:
                return
        for record in node.call(
                "list", repo=self.config.repo, active_only=True,
                _transport_timeout=timeout):
            if record.get("state") == "released" or not self._owns(record):
                continue
            if ((record.get("request_id"), record.get("arm")) in self._pending_enqueues
                    or self._lease_key(record) in self._inflight):
                continue
            record_timeout = timeout
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return
                record_timeout = max(
                    REMOTE_TRANSPORT_ALLOWANCE_SECONDS,
                    min(record_timeout, remaining / 4),
                )
            try:
                self._release_forgotten(
                    node, record, transport_timeout=record_timeout,
                )
            except AmbiguousRemoteError as exc:
                _LOG.warning(
                    "Skipping forgotten remote lease %s on box %r: %s",
                    record.get("lease_id", "<unknown>"),
                    record.get("box", node.box.name), exc,
                )

    def _cancel_best_effort(
        self, node: "RemoteNode", key: Mapping[str, str] | None,
        expected_owner: Mapping[str, Any], request_id: str | None = None,
        arm: str | None = None, *, transport_timeout: float = 30.0,
    ) -> None:
        records: list[Mapping[str, Any]] = []
        if key is not None:
            try:
                records = [self._status(node, key, phase="cleanup status")]
            except RemoteCIError:
                pass
        elif request_id is not None:
            try:
                records = [value for value in node.call(
                    "list", repo=self.config.repo,
                    request_id=request_id, arm=arm,
                    _transport_timeout=transport_timeout,
                )
                           if value.get("request_id") == request_id
                           and value.get("arm") == arm]
            except RemoteCIError:
                pass
        for record in records:
            run_key = key or {
                "run_dir": str(record.get("run_directory") or ""),
                "lease_token": str(record.get("lease_token") or ""),
            }
            try:
                identity = record.get("remote_run")
                if isinstance(identity, Mapping):
                    node.call("cancel", **run_key, identity=identity,
                              expected_owner=dict(expected_owner),
                              _transport_timeout=transport_timeout)
                elif run_key.get("run_dir") and run_key.get("lease_token"):
                    node.call("release", **run_key,
                              expected_owner=dict(expected_owner),
                              _transport_timeout=transport_timeout)
            except RemoteCIError:
                continue

    def _resident_command_spec(self, spec: ArmSpec, node: RemoteNode) -> dict[str, Any]:
        command_override = self.config.runner.command_overrides.get(spec.command_id or "")
        command_profile = self.config.runner.command_profiles.get(spec.command_id or "")
        known = {
            "box": spec.box, "host": node.box.host, "arm": spec.arm,
            "sha": spec.sha, "tip_sha": spec.tip_sha,
            "candidate_sha": spec.candidate_sha, "request_id": spec.request_id,
            "overlay": "1" if spec.overlay else "0",
            "managed_run_directory": str(node.box.managed_run_directory),
        }
        if command_override is not None and command_override.command is not None:
            argv = _resident_template_argv(
                command_override.command, known,
                selection=(), test_files=(),
                test_command=self.config.runner.test_command,
            )
            expand_template = True
        elif spec.command is not None:
            argv = list(spec.command)
            expand_template = False
        elif self.config.profile_enabled:
            argv = _resident_template_argv(
                [*self.config.runner.command, *spec.selection], known,
                selection=spec.selection, test_files=spec.test_files,
                test_command=self.config.runner.test_command,
            )
            expand_template = True
        else:
            argv = _resident_template_argv(
                self.config.runner.command, known,
                selection=spec.selection, test_files=spec.test_files,
                test_command=self.config.runner.test_command,
            )
            expand_template = True
        argv = list(_command_with_override(
            argv, command_override, cwd_relative=spec.cwd_relative,
            profile_enabled=self.config.profile_enabled,
            pytest_workers_cap=self.config.runner.pytest_workers_cap,
            targeted=spec.generated_node_id is not None,
        ))

        env = _build_command_environment(
            spec.caller_env, self.config.runner.env, node.box.env,
            profile_enabled=self.config.profile_enabled,
        )
        if command_override and command_override.whole_suite:
            env[RESULT_ARTIFACT_LIMIT_ENV] = str(
                _result_artifact_limit_bytes(self.config.runner.env)
            )
        env.update({"GOALFLIGHT_REMOTE_CI_" + name.upper(): str(value)
                    for name, value in known.items()})
        env.update(_command_revision_environment(spec, command_override))
        environment_recipe = _expanded_environment_recipe(self.config, node.box)
        base_overlays = _expanded_base_overlays(self.config, node.box)
        seat_sibling_links = _expanded_seat_sibling_links(self.config, node.box)
        receipt_probes = {}
        for name, probe in self.config.receipt_probes.items():
            receipt_probes[name] = {
                **probe,
                "command": [
                    _expand_profile_value(value, node.box.env,
                                          f"receipt_probes.{name}.command")
                    for value in probe["command"]
                ],
                **({"expected": _expand_profile_value(
                    probe["expected"], node.box.env,
                    f"receipt_probes.{name}.expected",
                )} if "expected" in probe else {}),
            }
        env.update({
            "GOALFLIGHT_REMOTE_CI_RESIDENT_CWD": "1",
            "GOALFLIGHT_REMOTE_CI_CWD_RELATIVE": spec.cwd_relative,
            "GOALFLIGHT_REMOTE_CI_EXPAND_RUNNER_TEMPLATE": (
                "1" if expand_template else "0"
            ),
            "GOALFLIGHT_REMOTE_CI_BOX_PYTHONPATH": node.box.env.get("PYTHONPATH", ""),
            "GOALFLIGHT_REMOTE_CI_TEST_FILES_JSON": json.dumps(list(spec.test_files)),
            "GOALFLIGHT_REMOTE_CI_OVERLAY_PATHS_JSON": json.dumps(
                list(self.config.selection.path_prefixes)),
            "GOALFLIGHT_REMOTE_CI_SELECTION_JSON": json.dumps(list(spec.selection)),
            "GOALFLIGHT_REMOTE_CI_TEST_COMMAND_JSON": json.dumps(
                list(self.config.runner.test_command)),
            "GOALFLIGHT_REMOTE_CI_REPO_URL": self.config.repo_url or "",
            "GOALFLIGHT_REMOTE_CI_ENVIRONMENT_JSON": json.dumps(environment_recipe),
            "GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED": (
                "1" if self.config.profile_enabled else "0"
            ),
            "GOALFLIGHT_REMOTE_CI_RECEIPT_PROBES_JSON": json.dumps(receipt_probes),
            "GOALFLIGHT_REMOTE_CI_BASE_OVERLAYS_JSON": json.dumps(base_overlays),
            "GOALFLIGHT_REMOTE_CI_SEAT_SIBLING_LINKS_JSON": json.dumps(
                seat_sibling_links),
            "GOALFLIGHT_REMOTE_CI_PYTHON_INTERPRETER": node.box.python_interpreter,
            "GOALFLIGHT_REMOTE_CI_CHECKOUT_BASENAME": self.config.checkout_basename,
            "GOALFLIGHT_REMOTE_CI_EXPECTED_HOSTNAME": node.box.expected_hostname or "",
            "GOALFLIGHT_REMOTE_CI_HEAD_SHA": spec.head_sha or spec.sha,
            "GOALFLIGHT_REMOTE_CI_SNAPSHOT_SHA": spec.snapshot_sha or spec.sha,
            "GOALFLIGHT_REMOTE_CI_DIRTY": "true" if spec.dirty else "false",
            "GOALFLIGHT_REMOTE_CI_COMMAND_ID": spec.command_id or "",
            "GOALFLIGHT_REMOTE_CI_ROUTE_REASON": spec.route_reason or "heavy-command",
            "GOALFLIGHT_REMOTE_CI_EMIT_RECEIPT": (
                "1" if spec.command is not None or self.config.profile_enabled
                or command_override else "0"
            ),
            "GOALFLIGHT_REMOTE_CI_EMIT_REPORT_LOG": (
                "1" if command_override and command_override.whole_suite else "0"
            ),
            "GOALFLIGHT_REMOTE_CI_QUEUE_WAIT_SECONDS": str(
                self.config.admission.queue_wait_seconds),
            "GOALFLIGHT_REMOTE_CI_PROJECT_ID": self.config.repo,
            "GOALFLIGHT_REMOTE_CI_SELF_CAP": str(self.config.runner.self_cap),
            "GOALFLIGHT_REMOTE_CI_SELF_CAP_ENV_NAME": self.config.runner.self_cap_env,
        })
        env[self.config.runner.self_cap_env] = str(self.config.runner.self_cap)
        if command_override is not None:
            env["GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID"] = spec.command_id or ""
        command: dict[str, Any] = {
            "argv": argv,
            "env": env,
            **({"command_profile_prefix": list(command_profile)}
               if command_profile is not None else {}),
            "timeout": self.config.runner.timeout_seconds,
            "wall_timeout": (
                command_override.wall_timeout_seconds
                if command_override is not None else None
            ),
            "cwd": "",
            "emit_receipt": (
                spec.command is not None or self.config.profile_enabled
                or command_override is not None
            ),
        }
        if command_override is not None:
            command["env_set"] = command_override.env_set
            command["env_unset"] = list(command_override.env_unset)
        return command

    def _fetch_verified_stream_tail(
        self, node: RemoteNode, key: Mapping[str, str], name: str,
        snapshot: Mapping[str, Any] | None,
    ) -> tuple[str, bool, int]:
        try:
            fetched = node.call(
                "fetch", **key, stream=name, last_kb=256,
                _transport_timeout=REMOTE_STATUS_TIMEOUT_SECONDS,
            )
        except RemoteCIError as exc:
            if "capture changed after completion" in str(exc):
                raise ReceiptError(str(exc)) from exc
            raise
        if (not isinstance(fetched, Mapping) or fetched.get("status") != "ok"
                or fetched.get("compression") != "gzip"):
            raise ReceiptError(f"node could not fetch the {name} stream")
        encoded = fetched.get("body_gzip_base64")
        if not isinstance(encoded, str):
            raise ReceiptError(f"node returned an invalid {name} stream body")
        try:
            body = gzip.decompress(base64.b64decode(encoded))
        except (OSError, EOFError, ValueError, zlib.error) as exc:
            raise ReceiptError(f"node returned an invalid {name} stream body: {exc}") from exc
        if (len(body) != fetched.get("size_bytes")
                or hashlib.sha256(body).hexdigest() != fetched.get("sha256")):
            raise ReceiptError(f"node {name} stream digest did not verify")
        snapshot_size = snapshot.get("size_bytes") if isinstance(snapshot, Mapping) else None
        tail = snapshot.get("tail") if isinstance(snapshot, Mapping) else None
        encoded_tail = tail.get("bytes_base64") if isinstance(tail, Mapping) else None
        try:
            snapshot_tail = (
                base64.b64decode(encoded_tail, validate=True)
                if isinstance(encoded_tail, str) else None
            )
        except ValueError as exc:
            raise ReceiptError(
                f"capture changed after completion: invalid {name} snapshot tail"
            ) from exc
        fetched_stream_size = fetched.get("stream_size_bytes")
        if (isinstance(snapshot_size, bool) or not isinstance(snapshot_size, int)
                or snapshot_size < 0
                or isinstance(fetched_stream_size, bool)
                or not isinstance(fetched_stream_size, int)
                or fetched_stream_size != snapshot_size
                or snapshot_tail is None
                or (snapshot_size > 0 and not snapshot_tail)
                or len(snapshot_tail) > snapshot_size
                or len(body) < len(snapshot_tail)
                or (body[-len(snapshot_tail):] if snapshot_tail else b"") != snapshot_tail):
            raise ReceiptError(f"capture changed after completion: {name} stream differs from status")
        omitted_bytes = fetched.get("omitted_bytes", 0)
        if isinstance(omitted_bytes, bool) or not isinstance(omitted_bytes, int):
            omitted_bytes = 0
        return (
            body.decode("utf-8", errors="replace"),
            fetched.get("truncated") is True,
            omitted_bytes,
        )

    def _resident_terminal_outcome(
        self, spec: ArmSpec, node: RemoteNode, key: Mapping[str, str],
        record: Mapping[str, Any], *,
        collection_retry_started_at: float | None = None,
        box_env_sha256: str | None = None,
    ) -> ArmOutcome | None:
        completed = record.get("result")
        if not isinstance(completed, Mapping):
            return None
        raw_identity = record.get("remote_run")
        identity = (RemoteRunIdentity.from_mapping(raw_identity)
                    if isinstance(raw_identity, Mapping) else None)
        kind = completed.get("status")
        if kind == "MEMORY_LIMIT":
            return _memory_limit_arm_outcome(spec, record, identity, completed)
        setup_failure_type = completed.get("setup_failure_type")
        if not isinstance(setup_failure_type, str) or not setup_failure_type:
            setup_failure_type = None
        if kind == "capacity-refused":
            return ArmOutcome(spec.arm, "capacity", 75, None, identity,
                              lease=dict(record),
                              error=(str(completed.get("reason"))
                                     if isinstance(completed.get("reason"), str) else None),
                              remote_ticket_accepted=True)
        if kind == "artifact-limit":
            error = completed.get("error")
            return ArmOutcome(
                spec.arm, "artifact-limit", 125, None, identity,
                error=error if isinstance(error, str) else "remote result artifact exceeded its size cap",
                lease=dict(record), remote_ticket_accepted=True,
            )
        if kind == "cancelled":
            return ArmOutcome(spec.arm, "cancelled", int(completed.get("returncode", 130)),
                              None, identity, cancelled=True, lease=dict(record),
                              remote_ticket_accepted=True)
        if kind == "killed-by-deadline":
            return ArmOutcome(spec.arm, "killed-by-deadline", 124, None, identity,
                              timed_out=True, cancelled=True, lease=dict(record),
                              error=_deadline_error(completed), remote_ticket_accepted=True)
        if kind == "deadline" or completed.get("timed_out"):
            return ArmOutcome(spec.arm, "timeout", 124, None, identity,
                              timed_out=True, cancelled=True, lease=dict(record),
                              remote_ticket_accepted=(
                                  False if kind == "expired"
                                  and completed.get("command_started") is not True else True
                              ))
        command_started = completed.get("command_started") is True
        exit_known = completed.get("exit_known") is True
        if ((kind == "setup-failed" or not exit_known) and not command_started):
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None, identity,
                error=str(completed.get("error") or "remote setup failed"),
                lease=dict(record), setup_failure_type=setup_failure_type,
                remote_ticket_accepted=True,
            )
        returncode = completed.get("returncode")
        released_exit_known = (
            record.get("state") == "released" and exit_known
            and isinstance(returncode, int) and not isinstance(returncode, bool)
        )
        released_died_exit_unknown = (
            record.get("state") == "released" and kind == "died"
            and command_started and not exit_known
        )
        retry_collection = released_exit_known or released_died_exit_unknown
        retry_started_at = (
            collection_retry_started_at
            if isinstance(collection_retry_started_at, (int, float))
            and not isinstance(collection_retry_started_at, bool)
            else time.time()
        )
        collection_retry_deadline = (
            time.monotonic() + max(
                0.0,
                retry_started_at + RESIDENT_COLLECTION_RETRY_WINDOW_SECONDS - time.time(),
            )
            if retry_collection else None
        )

        def collection_pending(
            reason: str, *, invalid_receipt: bool = False,
        ) -> ArmOutcome:
            prefix = (
                "receipt-invalid-pending"
                if released_exit_known and invalid_receipt else
                "known-exit-pending"
                if released_exit_known else "exit-unknown, output missing"
            )
            collected_returncode = (
                returncode if isinstance(returncode, int)
                and not isinstance(returncode, bool) else 2
            )
            return ArmOutcome(
                spec.arm, "collection-pending", collected_returncode, None, identity,
                error=f"{prefix}: {reason}",
                lease=dict(record), remote_ticket_accepted=True,
            )

        if retry_collection:
            streams = completed.get("streams")
            unavailable = [
                name for name in ("stdout", "stderr")
                if (isinstance(streams, Mapping)
                    and isinstance(streams.get(name), Mapping)
                    and streams[name].get("available") is False)
            ]
            if unavailable:
                return collection_pending(
                    f"remote {' and '.join(unavailable)} stream unavailable",
                    invalid_receipt=True,
                )
        receipt_valid = False
        try:
            output_parts = []
            omitted = []
            fetch_node = node
            if (isinstance(node, RemoteNode)
                    and Path(node.box.remote_exec[0]).name == "ssh"):
                fetch_node = self._fresh_pinned_node(node, record)
            for name in ("stdout", "stderr"):
                try:
                    streams = completed.get("streams")
                    snapshot = streams.get(name) if isinstance(streams, Mapping) else None
                    output, truncated, omitted_bytes = self._fetch_verified_stream_tail(
                        fetch_node, key, name, snapshot,
                    )
                except RemoteCIError as exc:
                    if (isinstance(exc, (RemoteTransportError, RemoteTransportTimeoutError))
                            and retry_collection):
                        return collection_pending(
                            f"{name} stream fetch failed: {exc}",
                            invalid_receipt=True,
                        )
                    invalid_receipt = _known_exit_invalid_receipt_outcome(
                        spec, record, completed, identity,
                        f"{name} stream fetch failed: {exc}",
                    )
                    if invalid_receipt is not None and kind == "workload-lost":
                        return invalid_receipt
                    if kind != "workload-lost":
                        raise
                    detail = str(completed.get("error") or "remote workload was lost")
                    return ArmOutcome(
                        spec.arm, "setup-failed", 2, None, identity,
                        error=f"{detail}; stream fetch failed: {exc}",
                        lease=dict(record), setup_failure_type=setup_failure_type,
                        remote_ticket_accepted=True,
                    )
                output_parts.append(output)
                if truncated:
                    omitted.append(f"{name} omitted {omitted_bytes} bytes")
            receipt = receipt_from_output("\n".join(output_parts))
            execution_argv = spec.command or self.config.runner.command
            sample = record.get("sample")
            sampled_hostname = sample.get("hostname") if isinstance(sample, Mapping) else None
            expected_hostname = self._normalize_hostname(node.box.expected_hostname)
            if (not isinstance(sampled_hostname, str)
                    or self._normalize_hostname(sampled_hostname) != expected_hostname
                    or self._normalize_hostname(receipt.hostname) != expected_hostname):
                raise ReceiptError("receipt hostname differs from the measured node")
            receipt_valid = True
            override = self.config.runner.command_overrides.get(spec.command_id or "")
            artifacts = self._fetch_command_artifacts(
                spec, fetch_node, key, record,
                retry_deadline=collection_retry_deadline,
            )
            receipt = replace(
                receipt,
                exit_only=bool(override and override.exit_only),
                metadata={
                    **receipt.metadata,
                    **({"result_artifacts": artifacts} if artifacts else {}),
                    **_daemon_config_receipt_metadata(self.config),
                    **_execution_receipt_metadata(
                        execution_argv, spec.selection, spec.caller_env,
                        spec.receipt_metadata, cwd_relative=spec.cwd_relative,
                    ),
                    "box_env_sha256": box_env_sha256,
                },
            )
        except ReceiptError as exc:
            detail = str(exc)
            if omitted:
                detail += "; truncated output: " + ", ".join(omitted)
            if not receipt_valid:
                invalid_receipt = _known_exit_invalid_receipt_outcome(
                    spec, record, completed, identity, detail,
                )
                if invalid_receipt is not None:
                    return invalid_receipt
            else:
                known_exit = _known_exit_red_outcome(
                    spec, record, completed, identity, detail,
                )
                if known_exit is not None:
                    return known_exit
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None, identity, error=detail,
                lease=dict(record), setup_failure_type=setup_failure_type,
                remote_ticket_accepted=True,
            )
        except ResultArtifactUnavailableError as exc:
            if retry_collection:
                return collection_pending(str(exc))
            known_exit = _known_exit_red_outcome(
                spec, record, completed, identity,
                f"result artifact unavailable: {exc}",
            )
            if known_exit is not None:
                return known_exit
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None, identity, error=str(exc),
                lease=dict(record), setup_failure_type=setup_failure_type,
                remote_ticket_accepted=True,
            )
        except (RemoteCIError, KeyError, ValueError, OSError) as exc:
            if retry_collection:
                detail = str(exc)
                if omitted:
                    detail += "; truncated output: " + ", ".join(omitted)
                return collection_pending(detail, invalid_receipt=not receipt_valid)
            detail = str(exc)
            if omitted:
                detail += "; truncated output: " + ", ".join(omitted)
            if not receipt_valid:
                invalid_receipt = _known_exit_invalid_receipt_outcome(
                    spec, record, completed, identity, detail,
                )
                if invalid_receipt is not None:
                    return invalid_receipt
            else:
                known_exit = _known_exit_red_outcome(
                    spec, record, completed, identity,
                    f"result collection failed: {detail}",
                )
                if known_exit is not None:
                    return known_exit
            if isinstance(exc, RemoteCIError):
                raise
            raise RemoteCIError(f"resident result stream could not be verified: {exc}") from exc
        if isinstance(returncode, bool) or not isinstance(returncode, int):
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None, identity,
                error="remote exit status is unknown", lease=dict(record),
                setup_failure_type=setup_failure_type,
                remote_ticket_accepted=True,
            )
        status = "green" if returncode == 0 and _receipt_is_green(receipt) else "red"
        return ArmOutcome(spec.arm, status, returncode, receipt, identity,
                          lease=dict(record), remote_ticket_accepted=True)

    def _fetch_command_artifacts(
        self, spec: ArmSpec, node: RemoteNode, key: Mapping[str, str],
        record: Mapping[str, Any], *, retry_deadline: float | None = None,
    ) -> dict[str, dict[str, Any]]:
        override = self.config.runner.command_overrides.get(spec.command_id or "")
        if override is None or not override.whole_suite:
            return {}
        if (isinstance(node, RemoteNode)
                and Path(node.box.remote_exec[0]).name == "ssh"):
            try:
                node = self._fresh_pinned_node(node, record)
            except RemoteCIError as exc:
                raise ReceiptError(f"result artifact route verification failed: {exc}") from exc
        if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", spec.request_id)
                or spec.arm not in {"base", "candidate"}
                or not isinstance(spec.command_id, str)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", spec.command_id)):
            raise ReceiptError("result artifact destination identity is unsafe")
        definitions = {
            "junitxml": "pytest-results.xml",
            "report_log": "pytest-report.jsonl",
        }
        artifact_limit_bytes = _result_artifact_limit_bytes(self.config.runner.env)
        command_artifacts_dir = self.config.result_dir / "artifacts" / spec.command_id
        request_artifacts_dir = command_artifacts_dir / spec.request_id
        destination_dir = request_artifacts_dir / spec.arm
        artifacts: dict[str, dict[str, Any]] = {}
        try:
            for name, filename in definitions.items():
                transport_timeout = (
                    BUNDLE_TRANSFER_TIMEOUT_SECONDS + REMOTE_TRANSPORT_ALLOWANCE_SECONDS
                )
                if retry_deadline is not None:
                    remaining = retry_deadline - time.monotonic()
                    if remaining <= 0:
                        raise ResultArtifactUnavailableError(
                            f"node could not fetch the {name} result artifact: "
                            "collection retry window expired"
                        )
                    transport_timeout = min(transport_timeout, remaining)
                try:
                    fetched = node.call(
                        "fetch", **key, artifact=name,
                        _transport_timeout=transport_timeout,
                    )
                except (RemoteTransportError, RemoteTransportTimeoutError) as exc:
                    raise ResultArtifactUnavailableError(
                        f"node could not fetch the {name} result artifact: {exc}"
                    ) from exc
                except RemoteCIError as exc:
                    raise ReceiptError(
                        f"node could not fetch the {name} result artifact: {exc}"
                    ) from exc
                if isinstance(fetched, Mapping) and fetched.get("status") == "missing":
                    raise ResultArtifactUnavailableError(
                        f"node could not fetch the {name} result artifact: artifact is missing"
                    )
                if not isinstance(fetched, Mapping) or fetched.get("status") != "ok":
                    detail = fetched.get("error") if isinstance(fetched, Mapping) else None
                    raise ReceiptError(
                        f"node could not fetch the {name} result artifact"
                        + (f": {detail}" if isinstance(detail, str) else "")
                    )
                encoded = fetched.get("body_gzip_base64")
                expected_size = fetched.get("size_bytes")
                expected_digest = fetched.get("sha256")
                if (fetched.get("compression") != "gzip"
                        or not isinstance(encoded, str)
                        or isinstance(expected_size, bool)
                        or not isinstance(expected_size, int)
                        or expected_size < 0 or expected_size > artifact_limit_bytes
                        or not isinstance(expected_digest, str)
                        or not re.fullmatch(r"[0-9a-f]{64}", expected_digest)):
                    raise ReceiptError(f"node returned invalid {name} artifact metadata")
                max_compressed = artifact_limit_bytes + 1024 * 1024
                if len(encoded) > 4 * ((max_compressed + 2) // 3):
                    raise ReceiptError(f"node {name} artifact exceeds the transfer cap")
                try:
                    compressed = base64.b64decode(encoded, validate=True)
                    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    body_parts = []
                    pending = compressed
                    body_size = 0
                    while pending:
                        piece = decoder.decompress(
                            pending, artifact_limit_bytes - body_size + 1,
                        )
                        body_parts.append(piece)
                        body_size += len(piece)
                        if body_size > artifact_limit_bytes:
                            raise ReceiptError(f"node {name} artifact exceeds the size cap")
                        pending = decoder.unconsumed_tail
                    tail = decoder.flush(artifact_limit_bytes - body_size + 1)
                    body_parts.append(tail)
                    body_size += len(tail)
                    if (body_size > artifact_limit_bytes or not decoder.eof
                            or decoder.unused_data):
                        raise ReceiptError(f"node returned invalid gzip data for {name}")
                    body = b"".join(body_parts)
                except (ValueError, zlib.error) as exc:
                    raise ReceiptError(f"node {name} artifact could not be decompressed") from exc
                if (len(body) != expected_size
                        or hashlib.sha256(body).hexdigest() != expected_digest):
                    raise ReceiptError(f"node {name} artifact digest did not verify")
                destination = destination_dir / filename
                _atomic_write_bytes(destination, body)
                artifacts[name] = {
                    "path": str(destination), "size_bytes": len(body),
                    "sha256": expected_digest,
                }
        finally:
            if request_artifacts_dir.is_dir():
                try:
                    os.utime(request_artifacts_dir, None)
                    runs = []
                    for path in command_artifacts_dir.iterdir():
                        info = path.lstat()
                        if stat.S_ISDIR(info.st_mode):
                            runs.append((path.name == spec.request_id, info.st_mtime_ns, path))
                    runs.sort(key=lambda row: (row[0], row[1]), reverse=True)
                    for _current, _mtime_ns, old_run in runs[MAX_RESULT_ARTIFACT_RUNS_PER_COMMAND:]:
                        shutil.rmtree(old_run)
                except OSError as exc:
                    raise ReceiptError(f"result artifact retention failed: {exc}") from exc
        return artifacts

    def _lookup_resident_submission(
        self, node: RemoteNode, spec: ArmSpec,
    ) -> Mapping[str, Any] | None:
        records = node.call(
            "list", repo=self.config.repo,
            request_id=spec.request_id, arm=spec.arm,
            _transport_timeout=REMOTE_STATUS_TIMEOUT_SECONDS,
        )
        if not isinstance(records, list):
            raise RemoteCIError("resident ticket lookup response was not a list")
        for record in records:
            if not isinstance(record, Mapping) or record.get("state") != "UNREADABLE":
                continue
            request_id = record.get("request_id")
            arm = record.get("arm")
            resident = record.get("resident_submission")
            if (not isinstance(request_id, str) or not isinstance(arm, str)
                    or resident is not True):
                raise RemoteCIError("resident ticket lookup contains unidentified unreadable metadata")
            if request_id == spec.request_id and arm == spec.arm:
                raise RemoteCIError("resident ticket lookup contains unreadable metadata")
        existing = next((record for record in records
                         if isinstance(record, Mapping)
                         and record.get("request_id") == spec.request_id
                         and record.get("arm") == spec.arm
                         and record.get("resident_submission") is True), None)
        if (existing is not None
                and (not isinstance(existing.get("run_directory"), str)
                     or not isinstance(existing.get("lease_token"), str))):
            raise RemoteCIError("resident ticket lookup did not identify its ticket")
        return existing

    def _admit_new_work(
        self, placement: str | BoxPlacement, operation: str, *,
        with_host: bool, deadline: float,
        prepare: Callable[[str | BoxPlacement], tuple[RemoteNode, Mapping[str, Any]]],
        before_call: Callable[[str | BoxPlacement, RemoteNode], None] | None = None,
        box_set: Sequence[str] | None = None,
    ) -> tuple[str | BoxPlacement, RemoteNode, Any]:
        """Fence a work-creating RPC against a drain census and reroute if needed."""
        if operation not in {"submit", "enqueue"}:
            raise ValueError(f"unsupported work-admission operation: {operation!r}")
        eligible_boxes = self._eligible_box_names(box_set)
        tried: set[str] = set()
        current = placement
        while True:
            box_name = current.box_name if isinstance(current, BoxPlacement) else current
            if time.monotonic() >= deadline:
                raise NoCapacityAvailable("request deadline expired before remote work admission")
            destination_eligible = box_name in eligible_boxes
            node, arguments = None, {}
            blocked = False
            callback_started = False
            call_started = False
            try:
                with _drain_file_lock(
                    self.config, exclusive=False, deadline=deadline,
                    timeout_message="placement deadline expired before remote work admission",
                ):
                    if (not destination_eligible
                            or box_name in _drain_unavailable_boxes(self.config)):
                        blocked = True
                    else:
                        node, arguments = prepare(current)
                        if node.box.name != box_name:
                            raise RemoteCIError("work preparation selected a different box")
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise NoCapacityAvailable(
                                "request deadline expired before remote work admission"
                            )
                        arguments = dict(arguments)
                        arguments["_transport_timeout"] = min(
                            arguments.get("_transport_timeout", remaining), remaining,
                        )
                        assert node is not None
                        if before_call is not None:
                            callback_started = True
                            before_call(current, node)
                        call_started = True
                        assert node is not None
                        return current, node, node.call(operation, **arguments)
            except RemoteCIError as exc:
                if (call_started and operation == "enqueue"
                        and _is_unknown_cpu_probe_error(exc)):
                    raise NoCapacityAvailable(
                        f"cpu-unknown; enqueue probe failed: {exc}"
                    ) from exc
                if not callback_started and not call_started:
                    raise NoCapacityAvailable(str(exc)) from exc
                raise
            if not blocked:
                raise AssertionError("work admission exited without a result or drain block")
            if len(eligible_boxes) == 1 and box_name in eligible_boxes:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise NoCapacityAvailable(
                        f"box {box_name} is unavailable while a project drain is held"
                    )
                sleeper = getattr(self, "sleeper", None) or time.sleep
                sleeper(min(max(self.config.poll_seconds, 0.005), remaining))
                tried.clear()
                if time.monotonic() >= deadline:
                    raise NoCapacityAvailable(
                        f"box {box_name} remained unavailable while a project drain was held"
                    )
                current = placement
                continue
            tried.add(box_name)
            if not (eligible_boxes - tried):
                raise NoCapacityAvailable(
                    f"box {box_name} is unavailable while a project drain is held"
                )
            try:
                current = self.choose_box(
                    excluding=tuple(sorted(tried)), deadline=deadline,
                    _with_host=with_host,
                    **({"box_set": box_set} if box_set is not None else {}),
                )
            except NoCapacityAvailable as exc:
                raise NoCapacityAvailable(
                    f"box {box_name} is unavailable while a project drain is held; {exc}"
                ) from exc

    @staticmethod
    def _discard_rsync_source(node: RemoteNode, source_id: str | None) -> None:
        if source_id is not None:
            with contextlib.suppress(RemoteCIError, OSError):
                node.call("rsync-discard", source_id=source_id)

    def _rsync_enabled(self, spec: ArmSpec) -> bool:
        return self.config.rsync_source if spec.rsync_source is None else spec.rsync_source

    @staticmethod
    def _legacy_source_required(metrics: Mapping[str, Any]) -> bool:
        return metrics.get("source_fallback_reason") in {
            "node does not advertise rsync source",
            "node mirror has no confirmed rsync basis",
            "no rsync snapshot route",
            "node does not advertise rsync env-check",
        }

    def _try_rsync_source(
        self, node: RemoteNode, spec: ArmSpec, *, deadline: float | None = None,
    ) -> tuple[str | None, dict[str, Any]]:
        source_id, metrics = self._stage_rsync_source(node, spec, deadline=deadline)
        if (source_id is None and "confirmed rsync basis changed before mint"
                in metrics.get("source_fallback_reason", "")
                and (deadline is None or time.monotonic() < deadline)):
            return self._stage_rsync_source(node, spec, deadline=deadline)
        return source_id, metrics

    def _stage_rsync_source(
        self, node: RemoteNode, spec: ArmSpec, *, deadline: float | None,
    ) -> tuple[str | None, dict[str, Any]]:
        metrics: dict[str, Any] = {"source_transport": "bundle"}
        if not self._rsync_enabled(spec):
            metrics["source_fallback_reason"] = "disabled by project config"
            return None, metrics
        root = spec.snapshot_root
        if (root is None or not isinstance(node, RemoteNode)
                or Path(node.box.remote_exec[0]).name != "ssh"):
            metrics["source_fallback_reason"] = "no rsync snapshot route"
            return None, metrics
        source_id = None
        try:
            def budget(seconds: float) -> float:
                return _snapshot_timeout(deadline, seconds)

            sha = spec.sha
            env = _snapshot_git_environment()
            offset = 0
            while True:
                offered = _git_output(
                    root, ["rev-list", "--max-count=64", f"--skip={offset}", sha],
                    env=env, timeout=budget(30),
                ).splitlines()
                if not offered:
                    raise RemoteCIError("warm mirror has no shared rsync basis")
                capability = node.call(
                    "rsync-basis", repo=self.config.repo, basis_candidates=offered,
                    _transport_timeout=budget(30),
                )
                if not isinstance(capability, Mapping) or capability.get("rsync_source") is not True:
                    metrics["source_fallback_reason"] = "node does not advertise rsync source"
                    return None, metrics
                if spec.arm == "env-check" and capability.get("rsync_env_check") is not True:
                    metrics["source_fallback_reason"] = "node does not advertise rsync env-check"
                    return None, metrics
                basis = capability.get("commit")
                if capability.get("more_candidates") is not True:
                    break
                offset += len(offered)
            manifest_supported = capability.get("rsync_manifest") == "delta-v1"
            negotiated = capability.get("basis_negotiated") is True
            if negotiated and basis not in offered:
                raise RemoteCIError("node selected an unoffered rsync basis")
            # Legacy helpers ignore the offer and may name another client's private tip.
            if (not isinstance(basis, str) or not _SHA_RE.fullmatch(basis)
                    or (not negotiated and basis not in offered and _run_git_process(
                        root, ["cat-file", "-e", f"{basis}^{{commit}}"],
                        env=env, timeout=budget(30),
                    ).returncode)):
                metrics["source_fallback_reason"] = "node mirror has no confirmed rsync basis"
                return None, metrics

            def git_bytes(*args: str, input_data: bytes | None = None) -> bytes:
                return subprocess.run(
                    ["git", "-C", str(root), *args], check=True, capture_output=True,
                    env=env, timeout=budget(30), input=input_data,
                ).stdout

            tree = git_bytes("rev-parse", f"{sha}^{{tree}}").strip().decode("ascii")
            changed, deleted, blobs, _links_changed = _snapshot_delta(
                root, basis, tree, deadline=deadline,
            )
            changed_list = b"".join(path + b"\0" for path in changed)
            sizes = git_bytes(
                "cat-file", "--batch-check=%(objectsize)",
                input_data=b"".join(blob + b"\n" for blob in blobs),
            )
            transfer_timeout = _bundle_transfer_timeout_seconds(
                sum(int(size) for size in sizes.splitlines())
            )
            setup_timeout = BUNDLE_TRANSFER_TIMEOUT_SECONDS
            with tempfile.TemporaryDirectory(prefix="goalflight-rsync-") as directory:
                scratch = Path(directory)
                if manifest_supported:
                    changes = scratch / "delta-v1"
                    changes.write_bytes(
                        b"".join(b"D" + path + b"\0" for path in deleted)
                        + b"".join(b"M" + path + b"\0" for path in changed)
                    )
                else:
                    changes = scratch / "deletions"
                    changes.write_bytes(b"".join(path + b"\0" for path in deleted))
                commit = scratch / "commit"
                commit_data = git_bytes("cat-file", "commit", sha)
                commit.write_bytes(commit_data)
                _headers, separator, _message = commit_data.partition(b"\n\n")
                if not separator:
                    raise RemoteCIError("rsync snapshot commit is malformed")
                parent_shas = [
                    line[7:].decode("ascii")
                    for line in _headers.split(b"\n")
                    if line.startswith(b"parent ")
                ]
                source = root
                if changed and ((spec.dirty and spec.arm == "base")
                                or (sha != spec.head_sha and not spec.dirty)):
                    source = scratch / "historical"
                    source.mkdir()
                    env["GIT_INDEX_FILE"] = str(scratch / "index")
                    env["GIT_WORK_TREE"] = str(source)
                    git_bytes("read-tree", sha)
                    git_bytes("checkout-index", "--stdin", "-z", f"--prefix={source}/",
                              input_data=changed_list)
                opened = node.call(
                    "rsync-open", repo=self.config.repo, _transport_timeout=budget(30),
                )
                if (not isinstance(opened, Mapping)
                        or not isinstance(opened.get("source_id"), str)
                        or not isinstance(opened.get("directory"), str)):
                    raise RemoteCIError("node did not return an rsync upload")
                source_id = opened["source_id"]
                upload = Path(opened["directory"])

                def send_ancestry(commits: list[str]) -> None:
                    ancestry_started = time.monotonic()
                    ancestry_bundle = scratch / "ancestry.bundle"
                    ancestry_refs = []
                    ancestry_prefix = (
                        "refs/goalflight/remote-ci/rsync-ancestry/"
                        + uuid.uuid4().hex
                    )
                    bundle_deadline = time.monotonic() + BUNDLE_PREPARATION_TIMEOUT_SECONDS
                    if deadline is not None:
                        bundle_deadline = min(bundle_deadline, deadline)
                    try:
                        for index, parent_sha in enumerate(commits):
                            parent_ref = f"{ancestry_prefix}/{index}"
                            git_bytes(
                                "update-ref", parent_ref, parent_sha,
                                "0" * len(parent_sha),
                            )
                            ancestry_refs.append((parent_ref, parent_sha))
                        _create_snapshot_bundle(
                            root, ancestry_refs[0][0], ancestry_bundle,
                            commits[0], basis,
                            extra_refs=[ref for ref, _sha in ancestry_refs[1:]],
                            deadline=bundle_deadline, require_basis=True,
                        )
                        ancestry_bytes = ancestry_bundle.stat().st_size
                        if ancestry_bytes > MAX_SUBMIT_BUNDLE_BYTES:
                            raise RemoteCIBundleTooLargeError(
                                "rsync ancestry bundle exceeds the 512 MiB limit"
                            )
                        node.transfer_bundle(ancestry_bundle, str(upload))
                    finally:
                        for parent_ref, parent_sha in ancestry_refs:
                            git_bytes(
                                "update-ref", "-d", parent_ref, parent_sha,
                            )
                    ancestry_seconds = time.monotonic() - ancestry_started
                    print(
                        "remote-ci rsync ancestry bundle "
                        f"request={spec.request_id} arm={spec.arm} "
                        f"bytes={ancestry_bytes} elapsed_seconds={ancestry_seconds:.3f}",
                        file=sys.stderr, flush=True,
                    )

                required = list(parent_shas)
                if spec.overlay and spec.candidate_sha not in required:
                    required.append(spec.candidate_sha)
                if required and capability.get("rsync_prerequisites") is True:
                    def ensure_objects():
                        return node.call(
                            "rsync-prerequisites", source_id=source_id, repo=self.config.repo,
                            commits=required, repo_url=self.config.repo_url,
                            source_timeout=budget(setup_timeout),
                            _transport_timeout=budget(setup_timeout),
                        )["missing"]

                    missing = ensure_objects()
                    if missing:
                        if not isinstance(missing, list) or any(sha not in required for sha in missing):
                            raise RemoteCIError("node requested unrelated rsync prerequisites")
                        send_ancestry(missing)
                        if ensure_objects():
                            raise RemoteCIError("rsync prerequisites are still unavailable")
                metrics["source_rsync_bytes_sent"] = node.rsync_source(
                    upload, [changes, commit], timeout=budget(transfer_timeout),
                )
                minted = node.call(
                    "rsync-mint", source_id=source_id, repo=self.config.repo,
                    **({"basis_negotiated": True} if negotiated else {}),
                    basis_commit=basis, overlay_sha=spec.candidate_sha if spec.overlay else None,
                    source_timeout=budget(setup_timeout), _transport_timeout=budget(setup_timeout),
                )
                if not isinstance(minted, Mapping) or minted.get("basis_commit") != basis:
                    raise RemoteCIError("node did not confirm the rsync mint basis")
                if changed:
                    manifest = scratch / "changed"
                    manifest.write_bytes(changed_list)
                    metrics["source_rsync_bytes_sent"] += node.rsync_source(
                        upload, [source], manifest=manifest, timeout=budget(transfer_timeout),
                    )
                sealed = node.call(
                    "rsync-seal", source_id=source_id, sha=sha, tree=tree,
                    repo=self.config.repo, request_id=spec.request_id, arm=spec.arm,
                    source_timeout=budget(setup_timeout), _transport_timeout=budget(setup_timeout),
                )
                if (not isinstance(sealed, Mapping)
                        or sealed.get("source_id") != source_id
                        or not isinstance(sealed.get("shallow"), bool)):
                    raise RemoteCIError("node did not verify the rsync upload")
                if sealed["shallow"]:
                    if not parent_shas:
                        raise RemoteCIError(
                            "node reported missing ancestry for a root snapshot"
                        )
                    send_ancestry(parent_shas)
                    sealed = node.call(
                        "rsync-seal", source_id=source_id, sha=sha, tree=tree,
                        repo=self.config.repo, request_id=spec.request_id, arm=spec.arm,
                        source_timeout=budget(setup_timeout),
                        _transport_timeout=budget(setup_timeout),
                    )
            if not isinstance(sealed, Mapping) or sealed.get("source_id") != source_id:
                raise RemoteCIError("node did not verify the rsync upload")
            if not isinstance(sealed.get("shallow"), bool):
                raise RemoteCIError("node returned invalid rsync history status")
            if sealed["shallow"]:
                print(
                    "WARNING: remote CI rsync snapshot history remains shallow; "
                    f"parent commits are unavailable for {spec.request_id}/{spec.arm}",
                    file=sys.stderr, flush=True,
                )
            metrics.update(source_transport="rsync", source_history_shallow=sealed["shallow"])
            return source_id, metrics
        except (RemoteCIError, OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
            metrics["source_fallback_reason"] = str(exc)
            self._discard_rsync_source(node, source_id)
            return None, metrics

    def _run_resident_arm(
        self, spec: ArmSpec, *, admission_deadline: float | None = None,
    ) -> ArmOutcome:
        state = _load_resident_arm(spec.spool_path, spec.arm)
        configured_node = self.nodes.get(spec.box)
        pin_route_required = (
            isinstance(configured_node, RemoteNode)
            and Path(configured_node.box.remote_exec[0]).name == "ssh"
        )
        bundle_transfer = state.get("bundle_transfer")
        if not isinstance(bundle_transfer, dict):
            bundle_transfer = None
        bundle_bytes = state.get("bundle_bytes")
        if isinstance(bundle_bytes, bool) or not isinstance(bundle_bytes, int):
            bundle_bytes = None
        if (state.get("phase") == "preparing"
                and _request_cancelled(self.config, spec.request_id, spec.caller_identity)):
            return ArmOutcome(spec.arm, "cancelled", 130, None, cancelled=True,
                              remote_ticket_accepted=None)
        if state.get("phase") == "failed":
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None,
                error=str(state.get("error") or "resident submit failed"),
                remote_ticket_accepted=(
                    state.get("remote_ticket_accepted")
                    if isinstance(state.get("remote_ticket_accepted"), bool) else None
                ),
            )
        if not state:
            if _request_cancelled(self.config, spec.request_id, spec.caller_identity):
                return ArmOutcome(spec.arm, "cancelled", 130, None, cancelled=True,
                                  remote_ticket_accepted=None)
            try:
                placement_deadline = (
                    admission_deadline if admission_deadline is not None
                    else time.monotonic() + _command_queue_wait_seconds(
                        self.config, spec.command_id,
                    )
                )
                requested_node = self.nodes.get(spec.box)
                requested_pin_route = (
                    isinstance(requested_node, RemoteNode)
                    and Path(requested_node.box.remote_exec[0]).name == "ssh"
                )
                try:
                    persisted_box = _request_box_pin(spec.spool_path)
                except RemoteCIError:
                    persisted_box = None
                if (isinstance(persisted_box, str) and persisted_box in self.nodes
                        and persisted_box not in getattr(self.config, "deny_boxes", ())
                        and (spec.box_set is None or persisted_box in spec.box_set)):
                    selected_box = persisted_box
                    placement = None
                else:
                    try:
                        selected_box = self.choose_box(
                            requested=spec.box, deadline=placement_deadline,
                            _with_host=requested_pin_route,
                            **({"box_set": spec.box_set} if spec.box_set is not None else {}),
                        )
                    except NoCapacityAvailable as requested_error:
                        requested_box_eligible = (
                            spec.box in self._eligible_box_names(spec.box_set)
                        )
                        if requested_box_eligible:
                            raise requested_error
                        selected_box = self.choose_box(
                            excluding=(spec.box,), deadline=placement_deadline,
                            _with_host=requested_pin_route,
                            **({"box_set": spec.box_set}
                               if spec.box_set is not None else {}),
                        )
                    placement = (selected_box if isinstance(selected_box, BoxPlacement)
                                 else None)
                    if placement is not None:
                        selected_box = placement.box_name
            except NoCapacityAvailable as exc:
                return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                  remote_ticket_accepted=None)
            except HealthProbeUnknown as exc:
                return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                  remote_ticket_accepted=None)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                  remote_ticket_accepted=None)
            spec = replace(spec, box=str(selected_box))
            selected_node = self.nodes.get(spec.box)
            pin_route_required = (
                isinstance(selected_node, RemoteNode)
                and Path(selected_node.box.remote_exec[0]).name == "ssh"
            )
            if (pin_route_required
                    and (placement is None or placement.box_name != spec.box)):
                try:
                    placement = self.choose_box(
                        requested=spec.box, deadline=placement_deadline,
                        _with_host=True,
                        **({"box_set": spec.box_set} if spec.box_set is not None else {}),
                    )
                    if (not isinstance(placement, BoxPlacement)
                            or placement.box_name != spec.box):
                        raise RemoteCIError(
                            "resident placement did not return the selected measured host"
                        )
                except NoCapacityAvailable as exc:
                    return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                      remote_ticket_accepted=None)
                except HealthProbeUnknown as exc:
                    return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                      remote_ticket_accepted=None)
                except RemoteCIError as exc:
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                      remote_ticket_accepted=None)
            state = {"phase": "preparing", "box": spec.box, "owner": self._owner()}
            if placement is not None:
                state.update(
                    measured_hostname=placement.measured_hostname,
                    destination_address=placement.peer_address,
                )
            try:
                _persist_request_box(spec.spool_path, spec.box)
                _save_resident_arm(spec.spool_path, spec.arm, state)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                  remote_ticket_accepted=None)
        phase = state.get("phase")
        box = str(state.get("box") or spec.box)
        if box not in self.nodes:
            error = f"resident ticket names unknown box {box!r}; collection is pending"
            if phase in {"submitting", "accepted", "collecting"}:
                return ArmOutcome(
                    spec.arm, "submitted", 0, None, error=error,
                    remote_ticket_accepted=(
                        True if phase in {"accepted", "collecting"} else None
                    ),
                )
            return ArmOutcome(
                spec.arm, "setup-failed", 2, None,
                error=f"resident ticket names unknown box {box!r}",
                remote_ticket_accepted=(
                    None if phase == "preparing" else True
                ),
            )
        spec = replace(spec, box=box)
        node = self.nodes[box]
        pin_route_required = (
            isinstance(node, RemoteNode)
            and Path(node.box.remote_exec[0]).name == "ssh"
        )
        phase = state.get("phase")
        if (pin_route_required and phase == "preparing"
                and box in self._eligible_box_names(spec.box_set)):
            try:
                placement = self.choose_box(
                    requested=box,
                    deadline=(
                        admission_deadline if admission_deadline is not None
                        else time.monotonic() + _command_queue_wait_seconds(
                            self.config, spec.command_id,
                        )
                    ),
                    _with_host=True,
                    **({"box_set": spec.box_set} if spec.box_set is not None else {}),
                )
                if (not isinstance(placement, BoxPlacement)
                        or placement.box_name != box):
                    raise RemoteCIError(
                        "resident placement did not return the saved measured host"
                    )
                state.update(
                    measured_hostname=placement.measured_hostname,
                    destination_address=placement.peer_address,
                )
                _save_resident_arm(spec.spool_path, spec.arm, state)
                node = node.with_pinned_host(placement.peer_address)
            except NoCapacityAvailable as exc:
                return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                  remote_ticket_accepted=None)
            except HealthProbeUnknown as exc:
                return ArmOutcome(spec.arm, "capacity", 75, None, error=str(exc),
                                  remote_ticket_accepted=None)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "setup-failed", 2, None,
                                  error=str(exc), remote_ticket_accepted=None)
        owner = state.get("owner")
        if not isinstance(owner, Mapping):
            return ArmOutcome(spec.arm, "setup-failed", 2, None,
                              error="resident ticket owner checkpoint is missing",
                              remote_ticket_accepted=(
                                  None if state.get("phase") == "preparing" else True
                              ))
        if phase == "submitting":
            try:
                existing = self._lookup_resident_submission(node, spec)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                  remote_ticket_accepted=None)
            if existing is None:
                # A list miss does not prove the submit failed: its private
                # upload is intentionally absent from list until publication.
                # Keep ownership ambiguous and retry this lookup on a later
                # awake-time daemon pass.
                return ArmOutcome(
                    spec.arm, "submitted", 0, None,
                    error="resident submit ticket is not visible yet; reconciliation will retry",
                    remote_ticket_accepted=None,
                )
            try:
                if pin_route_required:
                    node = self._node_for_lease(node, existing)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                  remote_ticket_accepted=None)
            state.update(
                phase="accepted",
                measured_hostname=existing.get("measured_hostname"),
                destination_address=existing.get("destination_address"),
                ticket={
                    "run_dir": existing["run_directory"],
                    "lease_token": existing["lease_token"],
                    "lease_id": existing.get("lease_id"),
                    "ticket": existing.get("ticket"),
                },
            )
            try:
                _save_resident_arm(spec.spool_path, spec.arm, state)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                  remote_ticket_accepted=None)
            phase = "accepted"
        if phase in {"preparing", "submitting"}:
            prepared: dict[str, tuple[ArmSpec, dict[str, Any]]] = {}
            staged_sources: dict[str, tuple[RemoteNode, str]] = {}
            submit_started = False
            placement_deadline = (
                admission_deadline if admission_deadline is not None
                else time.monotonic() + _command_queue_wait_seconds(
                    self.config, spec.command_id,
                )
            )

            def prepare_submit(
                placement: str | BoxPlacement,
            ) -> tuple[RemoteNode, Mapping[str, Any]]:
                target_box = (
                    placement.box_name if isinstance(placement, BoxPlacement)
                    else placement
                )
                target_spec = replace(spec, box=target_box)
                target_node = node if target_box == box else self.nodes[target_box]
                target_state = dict(state)
                target_state["box"] = target_box
                bundle_path_value = target_state.get("bundle_path")
                if target_box != box:
                    bundle_path_value = None
                    target_state.pop("basis_commit", None)
                    target_state.pop("command", None)
                    target_state.pop("rsync_source_id", None)
                    target_state.pop("source_metrics", None)
                target_pin_required = (
                    isinstance(target_node, RemoteNode)
                    and Path(target_node.box.remote_exec[0]).name == "ssh"
                )
                if target_pin_required:
                    if isinstance(placement, BoxPlacement):
                        target_node = target_node.with_pinned_host(
                            placement.peer_address,
                        )
                        target_state.update(
                            measured_hostname=placement.measured_hostname,
                            destination_address=placement.peer_address,
                        )
                    elif (target_box == box and target_node.pinned_host
                          and target_state.get("destination_address") == target_node.pinned_host):
                        pass
                    else:
                        raise RemoteCIError(
                            "resident submit placement is missing its measured host pin"
                        )
                started_preparation = _source_clock() if self._rsync_enabled(target_spec) else None
                source_id = None
                if started_preparation is not None:
                    source_id, metrics = self._try_rsync_source(
                        target_node, target_spec, deadline=placement_deadline,
                    )
                    target_state["source_metrics"] = metrics
                    if source_id is None and not self._legacy_source_required(metrics):
                        # A rejected snapshot is a setup failure. Capacity
                        # retries cannot make its reconstructed tree valid.
                        raise ValueError(metrics["source_fallback_reason"])
                if source_id is not None:
                    staged_sources[target_box] = (target_node, source_id)
                    target_state.pop("bundle_path", None)
                    target_state.pop("basis_commit", None)
                    target_state["rsync_source_id"] = source_id
                    source_options = {"rsync_source_id": source_id}
                elif isinstance(bundle_path_value, str):
                    source_options = {"candidate_bundle_path": bundle_path_value}
                else:
                    if (target_spec.snapshot_root is None or not target_spec.snapshot_ref
                            or target_spec.bundle_path is None):
                        raise RemoteCIError(
                            "box admission requires a durable candidate snapshot bundle"
                        )
                    bundle_path, basis = self._prepare_request_bundle_with_basis(
                        target_spec, target_node, target_state,
                        transport_timeout=min(
                            BUNDLE_BASIS_TIMEOUT_SECONDS,
                            max(0.001, placement_deadline - time.monotonic()),
                        ),
                        admission_deadline=placement_deadline,
                    )
                    if bundle_path is None:
                        # submit requires a streamed body even when the box
                        # already confirms this exact snapshot.
                        basis = None
                        bundle_path = self._create_request_bundle(
                            target_spec, None,
                            extra_refs=_candidate_bundle_extra_refs(target_spec),
                            deadline=(
                                min(placement_deadline,
                                    time.monotonic() + BUNDLE_PREPARATION_TIMEOUT_SECONDS)
                            ),
                        )
                    if bundle_path is None:
                        raise RemoteCIError("could not build a candidate bundle for submit")
                    target_state.update(
                        basis_commit=basis.lower() if basis else None,
                        bundle_path=str(bundle_path),
                    )
                    source_options = {"candidate_bundle_path": str(bundle_path)}
                if started_preparation is not None and "source_metrics" in target_state:
                    target_state["source_metrics"] = dict(target_state["source_metrics"])
                    for key, elapsed in _source_elapsed(started_preparation).items():
                        metrics = target_state["source_metrics"]
                        metrics[key] = metrics.get(key, 0.0) + elapsed
                if (not isinstance(target_state.get("command"), Mapping)
                        or target_box != box):
                    target_state["command"] = self._resident_command_spec(
                        target_spec, target_node,
                    )
                    target_state["box_env_sha256"] = _environment_sha256(target_node.box.env)
                target_override = self.config.runner.command_overrides.get(
                    target_spec.command_id or "",
                )
                exclusive_per_box = bool(
                    target_override and target_override.exclusive_per_box
                )
                prepared[target_box] = (target_spec, target_state)
                return target_node, {
                    **source_options,
                    "request_id": target_spec.request_id,
                    "arm": target_spec.arm,
                    "owner": dict(owner),
                    "repo": self.config.repo,
                    "max_concurrent_seats": (
                        1 if exclusive_per_box
                        else target_node.box.max_concurrent_seats
                    ),
                    "exclusive_per_box": exclusive_per_box,
                    "queue_wait_seconds": max(
                        0.0,
                        min(
                            _command_queue_wait_seconds(
                                self.config, target_spec.command_id,
                            ),
                            placement_deadline - time.monotonic(),
                        ),
                    ),
                    "checkout_basename": self.config.checkout_basename,
                    "python_interpreter": target_node.box.python_interpreter,
                    "command": dict(target_state["command"]),
                    "basis_commit": target_state.get("basis_commit"),
                }

            def checkpoint_submit(
                placement: str | BoxPlacement, target_node: RemoteNode,
            ) -> None:
                nonlocal box, node, spec, state, submit_started
                target_box = (
                    placement.box_name if isinstance(placement, BoxPlacement)
                    else placement
                )
                target_spec, target_state = prepared[target_box]
                if spec.spool_path is not None:
                    with _drain_file_lock(
                        self.config, exclusive=False, deadline=placement_deadline,
                    ):
                        if _request_cancelled(
                            self.config, spec.request_id, spec.caller_identity,
                        ):
                            raise RemoteCIError("request was cancelled before resident submit")
                        persisted_box = _request_box_pin(spec.spool_path)
                        if persisted_box is not None and persisted_box != target_box:
                            _clear_request_box(spec.spool_path, persisted_box)
                        _persist_request_box(spec.spool_path, target_box)
                        spec = target_spec
                        state = target_state
                        state["phase"] = "submitting"
                        box = target_box
                        node = target_node
                        _save_resident_arm(spec.spool_path, spec.arm, state)
                        submit_started = True
                else:
                    persisted_box = _request_box_pin(spec.spool_path)
                    if persisted_box is not None and persisted_box != target_box:
                        _clear_request_box(spec.spool_path, persisted_box)
                    _persist_request_box(spec.spool_path, target_box)
                    spec = target_spec
                    state = target_state
                    state["phase"] = "submitting"
                    box = target_box
                    node = target_node
                    _save_resident_arm(spec.spool_path, spec.arm, state)
                    submit_started = True

            def submit_with_admission() -> Any:
                nonlocal box, node, spec
                try:
                    selected_placement, selected_node, submitted = self._admit_new_work(
                        box, "submit", with_host=pin_route_required,
                        deadline=placement_deadline,
                        prepare=prepare_submit, before_call=checkpoint_submit,
                        box_set=spec.box_set,
                    )
                finally:
                    # The submit either took the sealed checkout or can no
                    # longer rely on it. A concurrent take holds its own lock.
                    for staged_node, staged_source in staged_sources.values():
                        self._discard_rsync_source(staged_node, staged_source)
                    staged_sources.clear()
                box = (
                    selected_placement.box_name
                    if isinstance(selected_placement, BoxPlacement)
                    else selected_placement
                )
                spec = replace(spec, box=box)
                node = selected_node
                return submitted

            try:
                record = submit_with_admission()
            except NoCapacityAvailable as exc:
                if submit_started:
                    raise
                try:
                    _clear_request_box(spec.spool_path, box)
                    _save_resident_arm(spec.spool_path, spec.arm, {})
                except RemoteCIError as cleanup_error:
                    return ArmOutcome(
                        spec.arm, "setup-failed", 2, None,
                        error=f"could not reset refused resident placement: {cleanup_error}",
                        remote_ticket_accepted=False,
                    )
                return ArmOutcome(
                    spec.arm, "capacity", 75, None, error=str(exc),
                    remote_ticket_accepted=False,
                )
            except RemoteSubmitRejectedError as exc:
                if (state.get("rsync_source_id") is not None
                        and "rsync source rejected before publication" in str(exc)):
                    state.pop("rsync_source_id")
                    # The rejected upload is discarded. Re-negotiate the
                    # mirror basis before staging the same pinned snapshot.
                    try:
                        record = submit_with_admission()
                    except RemoteSubmitRejectedError as retry_error:
                        exc = retry_error
                    except RemoteCIError as retry_error:
                        return ArmOutcome(
                            spec.arm, "submitted", 0, None,
                            error=str(retry_error), remote_ticket_accepted=None,
                        )
                    else:
                        exc = None
                missing_basis = "basis commit is no longer available" in str(exc)
                invalid_bundle = "candidate bundle verification failed" in str(exc)
                # A resident ticket cannot pin its basis until submit arrives;
                # if the node pruned it in that window, retry the same snapshot
                # as a self-contained bundle before treating the lease as failed.
                if ((missing_basis or invalid_bundle)
                        and state.get("basis_commit")):
                    try:
                        if (spec.snapshot_root is None or not spec.snapshot_ref
                                or spec.bundle_path is None):
                            raise RemoteCIError(
                                "cannot rebuild a full bundle without the candidate snapshot"
                            )
                        extra_refs = _candidate_bundle_extra_refs(spec)
                        full_bundle = self._create_request_bundle(
                            spec, None, extra_refs=extra_refs,
                            deadline=(time.monotonic()
                                      + BUNDLE_PREPARATION_TIMEOUT_SECONDS),
                        )
                        if full_bundle is None:
                            raise RemoteCIError(
                                "could not build a full candidate bundle after basis verification failed"
                            )
                        state.update(basis_commit=None, bundle_path=str(full_bundle))
                        bundle_basis = state.get("bundle_basis")
                        if isinstance(bundle_basis, dict):
                            _set_bundle_basis_diagnostic(
                                bundle_basis, "basis-rejected-full-retry",
                            )
                            _log_bundle_basis_diagnostic(
                                bundle_basis, request_id=spec.request_id,
                                arm=spec.arm,
                            )
                        _save_resident_arm(spec.spool_path, spec.arm, state)
                    except (OSError, RemoteCIError, subprocess.SubprocessError, ValueError) as exc:
                        state.update(
                            phase="failed", error=str(exc), remote_ticket_accepted=False,
                        )
                        with contextlib.suppress(RemoteCIError):
                            _save_resident_arm(spec.spool_path, spec.arm, state)
                        return ArmOutcome(
                            spec.arm, "setup-failed", 2, None, error=str(exc),
                            remote_ticket_accepted=False,
                        )
                    try:
                        record = submit_with_admission()
                    except RemoteSubmitRejectedError as retry_error:
                        exc = retry_error
                    except RemoteCIError as retry_error:
                        return ArmOutcome(
                            spec.arm, "submitted", 0, None,
                            error=str(retry_error), remote_ticket_accepted=None,
                        )
                    else:
                        exc = None
                if exc is not None:
                    try:
                        existing = self._lookup_resident_submission(node, spec)
                    except RemoteCIError as list_error:
                        return ArmOutcome(
                            spec.arm, "submitted", 0, None,
                            error=f"submit reply was ambiguous: {exc}; ticket lookup failed: {list_error}",
                            remote_ticket_accepted=None,
                        )
                    if isinstance(existing, Mapping):
                        state.update(
                            phase="accepted",
                            ticket={
                                "run_dir": existing.get("run_directory"),
                                "lease_token": existing.get("lease_token"),
                                "lease_id": existing.get("lease_id"),
                                "ticket": existing.get("ticket"),
                            },
                        )
                        with contextlib.suppress(RemoteCIError):
                            _save_resident_arm(spec.spool_path, spec.arm, state)
                        existing_lease = dict(existing)
                        bundle_basis = state.get("bundle_basis")
                        if isinstance(bundle_basis, Mapping):
                            existing_lease["bundle_basis"] = dict(bundle_basis)
                        return ArmOutcome(spec.arm, "submitted", 0, None,
                                          lease=existing_lease,
                                          remote_ticket_accepted=True)
                    state.update(
                        phase="failed", error=str(exc), remote_ticket_accepted=False,
                    )
                    with contextlib.suppress(RemoteCIError):
                        _save_resident_arm(spec.spool_path, spec.arm, state)
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                      remote_ticket_accepted=False)
            except RemoteCIBundleTooLargeError as exc:
                state.update(
                    phase="failed", error=str(exc), remote_ticket_accepted=False,
                )
                with contextlib.suppress(RemoteCIError):
                    _save_resident_arm(spec.spool_path, spec.arm, state)
                return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                  remote_ticket_accepted=False)
            except (OSError, RemoteCIError, subprocess.SubprocessError, ValueError) as exc:
                if submit_started:
                    # A transport failure can arrive after the node published
                    # the ticket. The submitting checkpoint makes retry idempotent.
                    return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                      remote_ticket_accepted=None)
                state.update(phase="failed", error=str(exc), remote_ticket_accepted=None)
                with contextlib.suppress(RemoteCIError):
                    _save_resident_arm(spec.spool_path, spec.arm, state)
                return ArmOutcome(spec.arm, "setup-failed", 2, None, error=str(exc),
                                  remote_ticket_accepted=None)
            refusal = record.get("result") if isinstance(record, Mapping) else None
            if (isinstance(refusal, Mapping)
                    and refusal.get("status") == "capacity-refused"
                    and refusal.get("reason") == "cordoned"):
                _save_resident_arm(spec.spool_path, spec.arm, {})
                return ArmOutcome(
                    spec.arm, "capacity", 75, None,
                    error="cordoned",
                    remote_ticket_accepted=False,
                )
            record = dict(record) if isinstance(record, Mapping) else record
            if isinstance(record, dict):
                bundle_transfer = record.pop("_bundle_transfer_metrics", None)
                if not isinstance(bundle_transfer, dict):
                    bundle_transfer = None
            if (not isinstance(record, Mapping)
                    or not isinstance(record.get("run_directory"), str)
                    or not isinstance(record.get("lease_token"), str)):
                return ArmOutcome(spec.arm, "submitted", 0, None,
                                  error="submit response did not identify its ticket",
                                  remote_ticket_accepted=None)
            record = dict(record)
            bundle_basis = state.get("bundle_basis")
            if isinstance(bundle_basis, Mapping):
                record["bundle_basis"] = dict(bundle_basis)
            bundle_bytes = None
            if isinstance(state.get("bundle_path"), str):
                with contextlib.suppress(OSError):
                    bundle_bytes = Path(state["bundle_path"]).stat().st_size
            source_metrics = state.get("source_metrics")
            if source_metrics is not None and bundle_bytes is not None:
                source_metrics["source_bundle_bytes_sent"] = (
                    bundle_transfer.get("bytes_sent", bundle_bytes)
                    if bundle_transfer is not None else bundle_bytes
                )
            state.update(
                phase="accepted",
                ticket={
                    "run_dir": record["run_directory"],
                    "lease_token": record["lease_token"],
                    "lease_id": record.get("lease_id"),
                    "ticket": record.get("ticket"),
                },
                bundle_bytes=bundle_bytes,
                bundle_transfer=bundle_transfer,
            )
            try:
                _save_resident_arm(spec.spool_path, spec.arm, state)
            except RemoteCIError as exc:
                # The durable submitting checkpoint is sufficient to repeat
                # this request safely because node submit is idempotent.
                return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                  remote_ticket_accepted=None)
            if isinstance(state.get("bundle_path"), str) and not (
                spec.arm == "base" and spec.candidate_sha != (spec.snapshot_sha or spec.sha)
                and _SHA_RE.fullmatch(str(state.get("basis_commit", "")).lower())
            ):
                _remove_request_spool_bundle(
                    self.config, Path(state["bundle_path"]),
                )
            return ArmOutcome(spec.arm, "submitted", 0, None,
                              lease=dict(record), bundle_bytes=bundle_bytes,
                              remote_ticket_accepted=True,
                              bundle_transfer=bundle_transfer, source_metrics=source_metrics)

        ticket = state.get("ticket")
        if not isinstance(ticket, Mapping):
            return ArmOutcome(spec.arm, "submitted", 0, None,
                              error="resident ticket checkpoint is not yet available",
                              remote_ticket_accepted=None)
        key = {
            "run_dir": str(ticket.get("run_dir") or ""),
            "lease_token": str(ticket.get("lease_token") or ""),
        }
        if not all(key.values()):
            return ArmOutcome(spec.arm, "submitted", 0, None,
                              error="resident ticket key is incomplete",
                              remote_ticket_accepted=None)
        if (state.get("cancel_acknowledged") is not True
                and _request_cancelled(
                    self.config, spec.request_id, spec.caller_identity,
                )):
            try:
                node.call("cancel", **key, expected_owner=dict(owner))
                state["cancel_requested"] = True
                _save_resident_arm(spec.spool_path, spec.arm, state)
            except RemoteCIError as exc:
                return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                                  remote_ticket_accepted=True)
        try:
            record = node.call(
                "status", **key, result_tail_bytes=self.config.result_tail_kib * 1024,
                _transport_timeout=REMOTE_STATUS_TIMEOUT_SECONDS,
            )
            if not isinstance(record, Mapping):
                raise RemoteCIError("resident status response was not an object")
            if record.get("state") == "released" and state.get("cancel_requested") is True:
                state["cancel_acknowledged"] = True
                _save_resident_arm(spec.spool_path, spec.arm, state)
            collection_retry = state.get("collection_retry")
            retry_started = (
                collection_retry.get("started_at")
                if isinstance(collection_retry, Mapping) else None
            )
            retry_attempts = (
                collection_retry.get("attempts")
                if isinstance(collection_retry, Mapping) else None
            )
            retry_at = (
                collection_retry.get("retry_at")
                if isinstance(collection_retry, Mapping) else None
            )
            if (record.get("state") == "released"
                    and isinstance(retry_started, (int, float))
                    and not isinstance(retry_started, bool)
                    and isinstance(retry_attempts, int)
                    and not isinstance(retry_attempts, bool)):
                retry_now = time.time()
                retry_error = collection_retry.get("error")
                if not isinstance(retry_error, str) or not retry_error:
                    retry_error = "missing-output: remote output collection failed"
                retry_returncode = collection_retry.get("returncode")
                if (isinstance(retry_returncode, bool)
                        or not isinstance(retry_returncode, int)):
                    retry_returncode = 2
                raw_identity = record.get("remote_run")
                retry_identity = (
                    RemoteRunIdentity.from_mapping(raw_identity)
                    if isinstance(raw_identity, Mapping) else None
                )
                if (retry_attempts >= RESIDENT_COLLECTION_RETRY_MAX_ATTEMPTS
                        or retry_now - retry_started >= RESIDENT_COLLECTION_RETRY_WINDOW_SECONDS):
                    completed = record.get("result")
                    if isinstance(completed, Mapping):
                        known_exit = _known_exit_collection_outcome(
                            spec, record, completed, retry_identity, retry_error,
                        )
                        if known_exit is not None:
                            return replace(
                                known_exit, bundle_bytes=bundle_bytes,
                                bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                            )
                    return ArmOutcome(
                        spec.arm, "missing-output", retry_returncode, None, retry_identity,
                        error=retry_error, lease=dict(record),
                        remote_ticket_accepted=True, bundle_bytes=bundle_bytes,
                        bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                    )
                if (isinstance(retry_at, (int, float))
                        and not isinstance(retry_at, bool) and retry_now < retry_at):
                    return ArmOutcome(
                        spec.arm, "submitted", 0, None, retry_identity,
                        error=retry_error, lease=dict(record),
                        remote_ticket_accepted=True, bundle_bytes=bundle_bytes,
                        bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                    )
            prior_retry = state.get("collection_retry")
            retry_started_at = (
                prior_retry.get("started_at")
                if isinstance(prior_retry, Mapping) else None
            )
            if (not isinstance(retry_started_at, (int, float))
                    or isinstance(retry_started_at, bool)):
                retry_started_at = time.time()
            outcome = self._resident_terminal_outcome(
                spec, node, key, record,
                collection_retry_started_at=retry_started_at,
                box_env_sha256=state.get("box_env_sha256"),
            )
            if outcome is not None and outcome.status == "collection-pending":
                now = time.time()
                attempts = (
                    prior_retry.get("attempts")
                    if isinstance(prior_retry, Mapping) else None
                )
                if not isinstance(attempts, int) or isinstance(attempts, bool):
                    attempts = 0
                attempts += 1
                delay = 0.0
                if RESIDENT_COLLECTION_RETRY_BACKOFF_SECONDS:
                    backoff_index = min(
                        attempts - 1, len(RESIDENT_COLLECTION_RETRY_BACKOFF_SECONDS) - 1,
                    )
                    delay = RESIDENT_COLLECTION_RETRY_BACKOFF_SECONDS[backoff_index]
                retry_state = {
                    "started_at": retry_started_at,
                    "attempts": attempts,
                    "retry_at": now + delay,
                    "returncode": outcome.returncode,
                    "error": outcome.error,
                }
                state["collection_retry"] = retry_state
                _save_resident_arm(spec.spool_path, spec.arm, state)
                if (attempts >= RESIDENT_COLLECTION_RETRY_MAX_ATTEMPTS
                        or now - retry_started_at >= RESIDENT_COLLECTION_RETRY_WINDOW_SECONDS):
                    completed = record.get("result")
                    if isinstance(completed, Mapping):
                        known_exit = _known_exit_collection_outcome(
                            spec, record, completed, outcome.identity, outcome.error,
                        )
                        if known_exit is not None:
                            return replace(
                                known_exit, bundle_bytes=bundle_bytes,
                                bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                            )
                    return replace(
                        outcome, status="missing-output", bundle_bytes=bundle_bytes,
                        bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                    )
                return ArmOutcome(
                    spec.arm, "submitted", 0, None, outcome.identity,
                    error=outcome.error, lease=outcome.lease,
                    remote_ticket_accepted=True, bundle_bytes=bundle_bytes,
                    bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                )
            if outcome is not None:
                if "collection_retry" in state:
                    state.pop("collection_retry", None)
                    _save_resident_arm(spec.spool_path, spec.arm, state)
                return replace(
                    outcome, bundle_bytes=bundle_bytes,
                    bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                )
            if state.get("phase") != "collecting":
                state["phase"] = "collecting"
                _save_resident_arm(spec.spool_path, spec.arm, state)
            return ArmOutcome(spec.arm, "submitted", 0, None,
                              lease=dict(record), remote_ticket_accepted=True,
                              bundle_bytes=bundle_bytes,
                              bundle_transfer=bundle_transfer)
        except RemoteCIError as exc:
            # Sleep and a disconnected SSH session are expected for resident
            # tickets. Keep ownership and retry on the next daemon pass.
            collection_retry = state.get("collection_retry")
            if isinstance(collection_retry, Mapping):
                retry_started = collection_retry.get("started_at")
                retry_attempts = collection_retry.get("attempts")
                retry_error = collection_retry.get("error")
                retry_returncode = collection_retry.get("returncode")
                known_exit_error = (
                    isinstance(retry_error, str)
                    and retry_error.startswith((
                        "receipt-invalid-pending: ", "known-exit-pending: ",
                    ))
                )
                retry_window_expired = (
                    isinstance(retry_started, (int, float))
                    and not isinstance(retry_started, bool)
                    and (time.time() - retry_started
                         >= RESIDENT_COLLECTION_RETRY_WINDOW_SECONDS)
                )
                retry_attempts_exhausted = (
                    isinstance(retry_attempts, int)
                    and not isinstance(retry_attempts, bool)
                    and retry_attempts >= RESIDENT_COLLECTION_RETRY_MAX_ATTEMPTS
                )
                if (known_exit_error
                        and (retry_window_expired or retry_attempts_exhausted)
                        and isinstance(retry_returncode, int)
                        and not isinstance(retry_returncode, bool)):
                    completed = {
                        "exit_known": True, "returncode": retry_returncode,
                    }
                    record = {"state": "released", "result": completed}
                    known_exit = _known_exit_collection_outcome(
                        spec, record, completed, None, retry_error,
                    )
                    if known_exit is not None:
                        return replace(
                            known_exit, bundle_bytes=bundle_bytes,
                            bundle_transfer=bundle_transfer, source_metrics=state.get("source_metrics"),
                        )
            return ArmOutcome(spec.arm, "submitted", 0, None, error=str(exc),
                              remote_ticket_accepted=True,
                              bundle_bytes=bundle_bytes,
                              bundle_transfer=bundle_transfer)

    def run_arm(
        self, spec: ArmSpec, *, admission_deadline: float | None = None,
    ) -> ArmOutcome:
        if _request_cancelled(self.config, spec.request_id, spec.caller_identity):
            if (self.config.admission_mode == "box"
                    and _load_resident_arm(spec.spool_path, spec.arm)):
                return self._run_resident_arm(
                    spec, admission_deadline=admission_deadline,
                )
            return ArmOutcome(spec.arm, "cancelled", 130, None, cancelled=True)
        resident_state = (
            _load_resident_arm(spec.spool_path, spec.arm)
            if self.config.admission_mode == "box" else {}
        )
        collecting_accepted_ticket = resident_state.get("phase") in {
            "submitting", "accepted", "collecting",
        }
        command_override = self.config.runner.command_overrides.get(spec.command_id or "")
        command_profile = self.config.runner.command_profiles.get(spec.command_id or "")
        profile_enabled = self.config.profile_enabled
        if ((self.config.profile_enabled or command_profile is not None)
                and not collecting_accepted_ticket
                and not (command_override and command_override.command is not None)):
            try:
                snapshot_files = None
                profile_root = _profile_root(self.config)
                if spec.snapshot_root is not None and spec.snapshot_sha:
                    profile_root = spec.snapshot_root
                    snapshot_files = frozenset(filter(None, _git_output(
                        profile_root,
                        ["ls-tree", "-r", "--name-only", "-z", spec.snapshot_sha],
                    ).split("\0")))
                if command_profile is not None:
                    if spec.command is None:
                        raise RemoteCIError(
                            "named command profile requires a command request"
                        )
                    _profile_command_files(
                        spec.command, label="profiled command",
                        command_profile=command_profile,
                        command_id=spec.command_id or "",
                    )
                    _profile_file_identity(
                        command_profile[1], repo_root=profile_root,
                        cwd_relative="", label="profiled command script",
                        snapshot_files=snapshot_files,
                    )
                elif (spec.command is not None and command_override is not None
                        and command_override.whole_suite):
                    if snapshot_files is not None:
                        has_tests = any(path.startswith("tests/") for path in snapshot_files)
                    else:
                        has_tests = (profile_root / "tests").is_dir()
                    if not has_tests:
                        raise RemoteCIError(
                            "whole-suite command snapshot does not contain tests/"
                        )
                elif spec.command is not None:
                    selected = _profile_command_files(
                        spec.command, label="profiled command",
                        generated_node_id=spec.generated_node_id,
                    )
                    cwd_relative = spec.cwd_relative
                    label = "profile test selector"
                    for path in selected:
                        _profile_file_identity(
                            path, repo_root=profile_root,
                            cwd_relative=cwd_relative,
                            label=label,
                            snapshot_files=snapshot_files,
                        )
                else:
                    _profile_request_files({
                        "selection": spec.selection,
                        "test_files": spec.test_files,
                        "cwd_relative": spec.cwd_relative,
                    }, self.config, snapshot_files=snapshot_files)
            except ProfileIneligible as exc:
                return ArmOutcome(
                    spec.arm, "setup-failed", 2, None,
                    error=str(exc),
                )
            except RemoteCIError as exc:
                return ArmOutcome(
                    spec.arm, "setup-failed", 2, None,
                    error=str(exc),
                )
        if self.config.admission_mode == "box":
            return self._run_resident_arm(spec, admission_deadline=admission_deadline)
        node = self.nodes[spec.box]
        # An explicit box choice is a placement pin, not proof that the alias
        # still names the configured physical Studio. Verify on every run.
        exclusive_per_box = bool(
            command_override and command_override.exclusive_per_box
        )
        command_queue_wait = _command_queue_wait_seconds(
            self.config, spec.command_id,
        )
        deadline = (
            admission_deadline if admission_deadline is not None
            else time.monotonic() + command_queue_wait
        )
        placement = self.choose_box(
            requested=spec.box, deadline=deadline, _with_host=True,
            **({"box_set": spec.box_set} if spec.box_set is not None else {}),
        )
        if not isinstance(placement, BoxPlacement):
            raise RemoteCIError("box selection did not return a measured destination")
        spec = replace(spec, box=placement.box_name)
        # Pin the work-creating RPC to the destination verified by health.
        # Follow-up operations use the configured box route after admission.
        node = self.nodes[placement.box_name].with_pinned_host(placement.peer_address)
        key: dict[str, str] | None = None
        record: Mapping[str, Any] = {}
        started = False
        expected_owner = self._owner()
        source_id = None
        source_metrics = None
        source_node = node
        try:
            if _request_cancelled(self.config, spec.request_id, spec.caller_identity):
                return ArmOutcome(spec.arm, "cancelled", 130, None, cancelled=True)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return ArmOutcome(
                    spec.arm, "capacity", 75, None,
                )
            queue_wait_seconds = min(command_queue_wait, remaining)
            node_queue_wait_seconds = (
                0 if self.config.fallback == "fail" and not exclusive_per_box
                else queue_wait_seconds
            )

            def prepare_enqueue(
                selected: str | BoxPlacement,
            ) -> tuple[RemoteNode, Mapping[str, Any]]:
                selected_box = (
                    selected.box_name if isinstance(selected, BoxPlacement) else selected
                )
                selected_node = self.nodes[selected_box].with_pinned_host(
                    selected.peer_address if isinstance(selected, BoxPlacement)
                    else self.nodes[selected_box].box.host
                )
                return selected_node, {
                    "request_id": spec.request_id,
                    "arm": spec.arm,
                    "owner": expected_owner,
                    "repo": self.config.repo,
                    "max_concurrent_seats": (
                        1 if exclusive_per_box
                        else selected_node.box.max_concurrent_seats
                    ),
                    "exclusive_per_box": exclusive_per_box,
                    "checkout_basename": self.config.checkout_basename,
                    "queue_wait_seconds": node_queue_wait_seconds,
                    "_transport_timeout": (
                        node_queue_wait_seconds + REMOTE_TRANSPORT_ALLOWANCE_SECONDS
                    ),
                }

            def persist_enqueue_box(
                selected: str | BoxPlacement, _selected_node: RemoteNode,
            ) -> None:
                selected_box = (
                    selected.box_name if isinstance(selected, BoxPlacement) else selected
                )
                persisted_box = _request_box_pin(spec.spool_path)
                if persisted_box is not None and persisted_box != selected_box:
                    _clear_request_box(spec.spool_path, persisted_box)
                _persist_request_box(spec.spool_path, selected_box)

            # The node creates the lease before enqueue replies. Reap must
            # recognize it by request/arm until we can register its lease key.
            pending = (spec.request_id, spec.arm)
            self._pending_enqueues.add(pending)
            try:
                placement, node, record = self._admit_new_work(
                    placement, "enqueue", with_host=True, deadline=deadline,
                    prepare=prepare_enqueue, before_call=persist_enqueue_box,
                    box_set=spec.box_set,
                )
                record = dict(record)
                spec = replace(
                    spec,
                    box=(placement.box_name if isinstance(placement, BoxPlacement) else placement),
                )
                key = {"run_dir": record["run_directory"], "lease_token": record["lease_token"]}
                self._inflight.add((key["run_dir"], key["lease_token"]))
            finally:
                self._pending_enqueues.discard(pending)
            source_node = node
            # Admission is pinned to the health-checked peer. Later lease
            # operations follow the configured box alias so a saved route
            # cannot strand the run after the client leaves that network.
            node = self.nodes[spec.box]
            self._node_for_lease(node, record)
            if (record.get("state") == "queued"
                    and time.monotonic() >= deadline):
                record = self._status(
                    node, key, phase="post-enqueue admission deadline status",
                )
            first_status_after_enqueue = True
            while True:
                self._node_for_lease(node, record)
                completed = record.get("result")
                if isinstance(completed, Mapping) and completed.get("status") == "capacity-refused":
                    reason = completed.get("reason")
                    return ArmOutcome(
                        spec.arm, "capacity", 75, None, lease=record,
                        error=str(reason) if isinstance(reason, str) else None,
                    )
                if isinstance(completed, Mapping):
                    started = True
                    return self._watch(spec, node, key, expected_owner)
                if record["state"] == "admitted":
                    break
                if record.get("command_present") or record["state"] in {"running", "draining", "released"}:
                    started = True
                    break
                if (record.get("state") == "queued"
                        and time.monotonic() >= deadline):
                    # The holder can admit between this status and release.
                    # Release and start both hold command.lock, so if release
                    # wins, this only falls back for a run that never started.
                    released = node.call(
                        "release", **key, expected_owner=expected_owner,
                        _transport_timeout=REMOTE_TRANSPORT_ALLOWANCE_SECONDS,
                    )
                    if not isinstance(released, Mapping) or released.get("status") != "releasing":
                        raise AmbiguousRemoteError(
                            f"could not confirm queued run {spec.request_id}/{spec.arm} was withdrawn"
                        )
                    return ArmOutcome(
                        spec.arm, "capacity", 75, None, lease=record,
                    )
                if (not first_status_after_enqueue
                        and not record.get("holder_alive")):
                    raise AdmissionError("node admission holder exited before admission")
                if first_status_after_enqueue:
                    first_status_after_enqueue = False
                else:
                    self._recover_other_forgotten(node, deadline=deadline)
                    # This status check crosses SSH. Keep controller polling at
                    # the configured steady interval; token-file retries happen
                    # locally on the node and stay on their separate fast path.
                    self.sleeper(min(
                        self.config.poll_seconds,
                        max(0.0, deadline - time.monotonic()),
                    ))
                record = self._status(node, key, phase="post-enqueue status")
            # Token ownership precedes rendering, checkout, push and test work.
            rsync_enabled = self._rsync_enabled(spec)
            if (rsync_enabled and record["state"] == "admitted"
                    and not record.get("command_present")):
                if _request_cancelled(self.config, spec.request_id, spec.caller_identity):
                    return ArmOutcome(
                        spec.arm, "cancelled", 130, None, cancelled=True, lease=record,
                    )
                started_preparation = _source_clock()
                source_id, source_metrics = self._try_rsync_source(source_node, spec)
                source_metrics.update(_source_elapsed(started_preparation))
                if source_id is None and not self._legacy_source_required(source_metrics):
                    return ArmOutcome(
                        spec.arm, "setup-failed", 2, None, lease=record,
                        error=source_metrics["source_fallback_reason"],
                        source_metrics=source_metrics,
                    )
            values = {
                "box": spec.box, "host": node.box.host, "arm": spec.arm,
                "sha": spec.sha, "tip_sha": spec.tip_sha, "candidate_sha": spec.candidate_sha,
                "request_id": spec.request_id, "run_id": record["lease_id"],
                "lease_id": record["lease_id"], "lease_token": record["lease_token"],
                "owner_identity": record["owner_identity"], "run_dir": key["run_dir"],
                "managed_run_directory": str(node.box.managed_run_directory),
                "token_index": str(record["token_index"]), "overlay": "1" if spec.overlay else "0",
                "slot_dir": str(record.get("slot") or ""),
                "checkout_dir": str(record.get("checkout_dir") or record.get("slot") or ""),
            }
            source_checkout = None
            if not rsync_enabled and self.config.git_push_transport:
                source_checkout = self._prepare_git_source(spec, node, key, record)
                if source_checkout is not None:
                    record = {**record, "checkout_dir": source_checkout}
                    values["checkout_dir"] = source_checkout
            if source_id is not None:
                values["checkout_dir"] = str(
                    Path(key["run_dir"]).parent.parent / "tmp" / record["lease_id"]
                    / "source" / (self.config.checkout_basename or "checkout")
                )

            def render_command() -> tuple[list[str], dict[str, str]]:
                if command_override is not None and command_override.command is not None:
                    command = expand_command(
                        command_override.command, values,
                        selection=(), test_files=(),
                        test_command=self.config.runner.test_command,
                    )
                elif spec.command is not None:
                    command = list(spec.command)
                elif profile_enabled:
                    command = [*self.config.runner.command, *spec.selection]
                else:
                    command = expand_command(
                        self.config.runner.command, values,
                        selection=spec.selection, test_files=spec.test_files,
                        test_command=self.config.runner.test_command,
                    )
                command = list(_command_with_override(
                    command, command_override, cwd_relative=spec.cwd_relative,
                    profile_enabled=profile_enabled,
                    pytest_workers_cap=self.config.runner.pytest_workers_cap,
                    targeted=spec.generated_node_id is not None,
                ))
                profile_env = {}
                if profile_enabled and self.config.checkout_basename:
                    checkout_dir = Path(values["checkout_dir"])
                    profile_paths = [str(checkout_dir.parent)]
                    runner_pythonpath = self.config.runner.env.get("PYTHONPATH", "")
                    for entry in runner_pythonpath.split(os.pathsep):
                        if entry:
                            path = Path(entry)
                            profile_paths.append(str(path if path.is_absolute() else checkout_dir / path))
                    box_pythonpath = node.box.env.get("PYTHONPATH", "")
                    if box_pythonpath:
                        profile_paths.extend(part for part in box_pythonpath.split(os.pathsep) if part)
                    profile_env["PYTHONPATH"] = os.pathsep.join(profile_paths)
                env = _build_command_environment(
                    spec.caller_env, self.config.runner.env, node.box.env,
                    profile_enabled=profile_enabled,
                    profile_env=profile_env,
                )
                if command_override and command_override.whole_suite:
                    env[RESULT_ARTIFACT_LIMIT_ENV] = str(
                        _result_artifact_limit_bytes(self.config.runner.env)
                    )
                env.update({"GOALFLIGHT_REMOTE_CI_" + name.upper(): value
                            for name, value in values.items() if name != "lease_token"})
                env.update(_command_revision_environment(spec, command_override))
                environment_recipe = _expanded_environment_recipe(self.config, node.box)
                base_overlays = _expanded_base_overlays(self.config, node.box)
                seat_sibling_links = _expanded_seat_sibling_links(
                    self.config, node.box,
                )
                env.update({
                    "GOALFLIGHT_REMOTE_CI_TEST_FILES_JSON": json.dumps(list(spec.test_files)),
                    "GOALFLIGHT_REMOTE_CI_OVERLAY_PATHS_JSON": json.dumps(
                        list(self.config.selection.path_prefixes)),
                    "GOALFLIGHT_REMOTE_CI_SELECTION_JSON": json.dumps(list(spec.selection)),
                    "GOALFLIGHT_REMOTE_CI_TEST_COMMAND_JSON": json.dumps(list(self.config.runner.test_command)),
                    self.config.runner.self_cap_env: str(min(self.config.runner.self_cap,
                                                            record["sample"].get("self_cap", self.config.runner.self_cap))),
                    "GOALFLIGHT_REMOTE_CI_REPO_URL": self.config.repo_url or "",
                    "GOALFLIGHT_REMOTE_CI_ENVIRONMENT_JSON": json.dumps(environment_recipe),
                    "GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED": (
                        "1" if profile_enabled else "0"
                    ),
                    "GOALFLIGHT_REMOTE_CI_RECEIPT_PROBES_JSON": json.dumps({
                        name: {
                            **probe,
                            "command": [
                                _expand_profile_value(value, node.box.env,
                                                      f"receipt_probes.{name}.command")
                                for value in probe["command"]
                            ],
                            **({"expected": _expand_profile_value(
                                probe["expected"], node.box.env,
                                f"receipt_probes.{name}.expected",
                            )} if "expected" in probe else {}),
                        }
                        for name, probe in self.config.receipt_probes.items()
                    }),
                    "GOALFLIGHT_REMOTE_CI_BASE_OVERLAYS_JSON": json.dumps(base_overlays),
                    "GOALFLIGHT_REMOTE_CI_SEAT_SIBLING_LINKS_JSON": json.dumps(
                        seat_sibling_links),
                    "GOALFLIGHT_REMOTE_CI_PYTHON_INTERPRETER": node.box.python_interpreter,
                    "GOALFLIGHT_REMOTE_CI_CHECKOUT_BASENAME": self.config.checkout_basename,
                    "GOALFLIGHT_REMOTE_CI_EXPECTED_HOSTNAME": node.box.expected_hostname or "",
                    "GOALFLIGHT_REMOTE_CI_HEAD_SHA": spec.head_sha or spec.sha,
                    "GOALFLIGHT_REMOTE_CI_SNAPSHOT_SHA": spec.snapshot_sha or spec.sha,
                    "GOALFLIGHT_REMOTE_CI_DIRTY": "true" if spec.dirty else "false",
                    "GOALFLIGHT_REMOTE_CI_COMMAND_ID": spec.command_id or "",
                    **({"GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID": spec.command_id}
                       if command_override is not None else {}),
                    "GOALFLIGHT_REMOTE_CI_ROUTE_REASON": spec.route_reason or "heavy-command",
                    "GOALFLIGHT_REMOTE_CI_EMIT_RECEIPT": (
                        "1" if spec.command is not None or profile_enabled or command_override else "0"
                    ),
                    "GOALFLIGHT_REMOTE_CI_EMIT_REPORT_LOG": (
                        "1" if command_override and command_override.whole_suite else "0"
                    ),
                    "GOALFLIGHT_REMOTE_CI_QUEUE_WAIT_SECONDS": str(self.config.admission.queue_wait_seconds),
                    "GOALFLIGHT_REMOTE_CI_PROJECT_ID": self.config.repo,
                    "GOALFLIGHT_REMOTE_CI_POLICY_OUTCOME": (
                        "queued" if record.get("queue_waited") is True else "ran_remote"
                    ),
                })
                return command, env

            command, env = render_command()
            bundle_bytes = None
            bundle_transfer = None
            bundle_basis_record = None

            def prepare_bundle() -> ArmOutcome | None:
                nonlocal bundle_bytes, bundle_transfer, bundle_basis_record
                preparation_clock = _source_clock() if source_metrics is not None else None
                bundle_path = spec.bundle_path
                bundle_transfer = None
                bundle_basis_record = None
                if (source_checkout is None
                        and spec.snapshot_root is not None and spec.snapshot_ref
                        and spec.bundle_path is not None):
                    bundle_path, _basis = self._prepare_request_bundle_with_basis(
                        spec, node, record,
                        transport_timeout=BUNDLE_BASIS_TIMEOUT_SECONDS,
                        admission_deadline=None,
                        lease_id=record["lease_id"],
                        lease_token=record["lease_token"],
                    )
                    bundle_basis_record = record.get("bundle_basis")
                env.pop("GOALFLIGHT_REMOTE_CI_JOB_CHECKOUT", None)
                if source_checkout is not None:
                    bundle_bytes = 0
                elif bundle_path is not None:
                    try:
                        bundle_bytes = bundle_path.stat().st_size
                    except OSError:
                        bundle_bytes = None
                    try:
                        transfer_started = time.monotonic()
                        transfer_node = (
                            self._fresh_pinned_node(node, record)
                            if Path(node.box.remote_exec[0]).name == "ssh"
                            else node
                        )
                        remote_bundle = transfer_node.transfer_bundle(
                            bundle_path, key["run_dir"],
                        )
                        if not _candidate_bundle_extra_refs(spec):
                            _remove_request_spool_bundle(self.config, bundle_path)
                    except RemoteCIError as exc:
                        bundle_transfer = exc.bundle_transfer
                        if (not isinstance(bundle_transfer, dict)
                                and bundle_bytes is not None):
                            bundle_transfer = _bundle_transfer_metrics(
                                0, time.monotonic() - transfer_started, False,
                                bundle_bytes=bundle_bytes,
                            )
                        return ArmOutcome(spec.arm, "setup-failed", 2, None,
                                          error=str(exc), lease=record,
                                          bundle_bytes=bundle_bytes,
                                          bundle_transfer=bundle_transfer)
                    if bundle_bytes is not None:
                        bundle_transfer = _bundle_transfer_metrics(
                            bundle_bytes, time.monotonic() - transfer_started, True,
                            bundle_bytes=bundle_bytes,
                        )
                    env["GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE"] = remote_bundle
                else:
                    bundle_bytes = 0
                    bundle_transfer = None
                if preparation_clock is not None:
                    for timing, elapsed in _source_elapsed(preparation_clock).items():
                        source_metrics[timing] += elapsed
                    if bundle_transfer is not None:
                        source_metrics["source_bundle_bytes_sent"] = bundle_bytes
                return None

            if source_id is None:
                failure = prepare_bundle()
                if failure is not None:
                    return failure
            if not record.get("command_present"):
                self._node_for_lease(node, record)
                if _request_cancelled(self.config, spec.request_id, spec.caller_identity):
                    return ArmOutcome(
                        spec.arm, "cancelled", 130, None, cancelled=True, lease=record,
                    )
                started = True
                checkout = Path(values["checkout_dir"])
                cwd = checkout / spec.cwd_relative if spec.cwd_relative else checkout
                command_spec = {
                    "argv": command, "env": env,
                    **({"command_profile_prefix": list(command_profile)}
                       if command_profile is not None else {}),
                    "timeout": self.config.runner.timeout_seconds,
                    "wall_timeout": (
                        command_override.wall_timeout_seconds
                        if command_override is not None else None
                    ),
                    "cwd": str(cwd),
                    "emit_receipt": (
                        spec.command is not None or profile_enabled or command_override is not None
                    ),
                }
                if command_override is not None:
                    command_spec["env_set"] = command_override.env_set
                    command_spec["env_unset"] = list(command_override.env_unset)
                if source_id is None:
                    node.call("start", **key, command=command_spec)
                else:
                    response = source_node.call(
                        "start", **key, command=command_spec, rsync_source_id=source_id,
                    )
                    status = response.get("status") if isinstance(response, Mapping) else None
                    if status == "start-unavailable":
                        started = False
                        return ArmOutcome(
                            spec.arm, "setup-failed", 2, None, lease=record,
                            error=str(response.get("reason")), source_metrics=source_metrics,
                        )
                    if status == "source-rejected":
                        started = False
                        return ArmOutcome(
                            spec.arm, "setup-failed", 2, None, lease=record,
                            error=str(response.get("reason")), source_metrics=source_metrics,
                        )
                    source_id = None
            else:
                started = True
            outcome = self._watch(spec, node, key, expected_owner)
            if (isinstance(bundle_basis_record, Mapping)
                    and outcome.lease is not None):
                outcome_lease = dict(outcome.lease)
                outcome_lease["bundle_basis"] = dict(bundle_basis_record)
                outcome = replace(outcome, lease=outcome_lease)
            return replace(
                outcome, bundle_bytes=bundle_bytes,
                bundle_transfer=bundle_transfer, source_metrics=source_metrics,
            )
        except BaseException as exc:
            if isinstance(exc, RemoteCIError):
                if key is None and isinstance(exc, NoCapacityAvailable):
                    raise
                cleanup_timeout = (
                    REMOTE_TRANSPORT_ALLOWANCE_SECONDS if not started else 30.0
                )
                self._cancel_best_effort(
                    node, key, expected_owner, spec.request_id, spec.arm,
                    transport_timeout=cleanup_timeout,
                )
                raise AmbiguousRemoteError(
                    f"remote run {spec.request_id}/{spec.arm} has no clean verified outcome: {exc}",
                ) from exc
            raise
        finally:
            self._discard_rsync_source(source_node, source_id)
            if key is not None:
                try:
                    if not started:
                        # The holder is already forked. If it has admitted,
                        # cancel the unstarted lease; queued runs are withdrawn.
                        identity = record.get("remote_run")
                        if isinstance(identity, Mapping):
                            node.call(
                                "cancel", **key, identity=identity,
                                expected_owner=expected_owner,
                                _transport_timeout=REMOTE_TRANSPORT_ALLOWANCE_SECONDS,
                            )
                        else:
                            node.call(
                                "release", **key, expected_owner=expected_owner,
                                _transport_timeout=REMOTE_TRANSPORT_ALLOWANCE_SECONDS,
                            )
                except RemoteCIError:
                    pass
                finally:
                    self._inflight.discard((key["run_dir"], key["lease_token"]))

    def _watch(self, spec: ArmSpec, node: RemoteNode, key: dict[str, str],
               expected_owner: Mapping[str, Any]) -> ArmOutcome:
        phase = "setup"
        phase_budgets = _remote_phase_budgets(self.config, spec.command_id)
        watch_started = time.monotonic()
        overall_result_deadline = watch_started + sum(phase_budgets.values())
        phase_deadline = watch_started + phase_budgets[phase]
        execution_timed_out = False
        timeout_cancelled = False
        cancel_requested = False
        last_record: Mapping[str, Any] | None = None
        status_force_no_multiplexing = False
        post_deadline_collection_attempted = False

        def heartbeat_is_fresh(record: Mapping[str, Any]) -> bool:
            state = record.get("state")
            heartbeat_at = record.get("heartbeat_at")
            if (state not in {"admitted", "running"}
                    or not isinstance(heartbeat_at, (int, float))
                    or isinstance(heartbeat_at, bool)):
                return False
            heartbeat_age = time.time() - heartbeat_at
            return -5.0 <= heartbeat_age <= _remote_heartbeat_stale_seconds(self.config)

        def publish_heartbeat(record: Mapping[str, Any]) -> None:
            if heartbeat_is_fresh(record) and spec.spool_path is not None:
                lease_progress = {
                    name: record[name] for name in (
                        "state", "heartbeat_at", "box", "ticket",
                    ) if name in record
                }
                _publish_request_result(
                    self.config, spec.spool_path,
                    {
                        "schema": RESULT_SCHEMA,
                        "request_id": spec.request_id,
                        "status": "SUBMITTED",
                        spec.arm: {
                            "status": "submitted", "lease": lease_progress,
                            "remote_ticket_accepted": True,
                        },
                        "remote_ticket_accepted": True,
                    },
                )

        def process_cancel_request(record: Mapping[str, Any] | None) -> None:
            nonlocal cancel_requested, timeout_cancelled, phase
            nonlocal phase_deadline, overall_result_deadline
            if (_request_cancelled(
                    self.config, spec.request_id, spec.caller_identity,
            ) and not cancel_requested):
                raw_identity = record.get("remote_run") if record is not None else None
                identity = (RemoteRunIdentity.from_mapping(raw_identity)
                            if isinstance(raw_identity, Mapping) else None)
                try:
                    if identity is not None:
                        result = node.call("cancel", **key, identity=identity.to_dict(),
                                           expected_owner=dict(expected_owner))
                    else:
                        result = node.call("release", **key,
                                           expected_owner=dict(expected_owner))
                    timeout_cancelled = result.get("status") in {"cancelled", "finished"}
                except RemoteCIError:
                    return
                cancel_requested = True
                phase = "finalization"
                phase_deadline = time.monotonic() + phase_budgets[phase]
                overall_result_deadline = max(
                    overall_result_deadline, phase_deadline,
                )

        def status_retry_tick() -> None:
            process_cancel_request(last_record)
            if last_record is not None:
                publish_heartbeat(last_record)

        def current_retry_phase_deadline() -> float | None:
            if (phase == "execution" and last_record is not None
                    and heartbeat_is_fresh(last_record)):
                return None
            return phase_deadline

        def collect_status() -> Mapping[str, Any] | None:
            nonlocal post_deadline_collection_attempted

            def collect_after_deadline() -> Mapping[str, Any] | None:
                nonlocal post_deadline_collection_attempted
                post_deadline_collection_attempted = True
                # Bound three status RPCs, with room for their retry backoffs.
                collection_deadline = (
                    time.monotonic()
                    + 4 * REMOTE_STATUS_TIMEOUT_SECONDS
                )
                return self._status(
                    node, key, phase="watch status",
                    overall_deadline=collection_deadline,
                    phase_deadline=None,
                    disable_multiplexing=status_force_no_multiplexing,
                    on_retry=status_retry_tick,
                    max_attempts=3,
                )

            if time.monotonic() >= overall_result_deadline:
                if post_deadline_collection_attempted:
                    return last_record
                return collect_after_deadline()
            try:
                return self._status(
                    node, key, phase="watch status",
                    overall_deadline=lambda: overall_result_deadline,
                    phase_deadline=current_retry_phase_deadline,
                    disable_multiplexing=status_force_no_multiplexing,
                    on_retry=status_retry_tick,
                )
            except RemoteTransportTimeoutError:
                if (post_deadline_collection_attempted
                        or time.monotonic() < overall_result_deadline):
                    raise
                return collect_after_deadline()

        while True:
            previous_record = last_record
            try:
                record = collect_status()
            except RemoteTransportTimeoutError:
                if not post_deadline_collection_attempted or last_record is None:
                    raise
                status_force_no_multiplexing = True
                record = last_record
            if (record is None and post_deadline_collection_attempted
                    and last_record is None):
                result = node.call(
                    "release", **key, expected_owner=dict(expected_owner),
                )
                timeout_cancelled = result.get("status") in {"cancelled", "finished"}
                return ArmOutcome(
                    spec.arm, "timeout", 124, None, None,
                    timed_out=True, cancelled=timeout_cancelled,
                    error=None if timeout_cancelled
                    else "remote cancellation identity unknown",
                )
            if record is None:
                status_force_no_multiplexing = True
                if last_record is None:
                    now = time.monotonic()
                    if phase == "setup" and now >= phase_deadline:
                        raise AmbiguousRemoteError(
                            "remote setup exceeded its 300 second wait deadline"
                        )
                    if phase == "finalization" and now >= phase_deadline:
                        if execution_timed_out:
                            return ArmOutcome(
                                spec.arm, "timeout", 124, None, None,
                                timed_out=True, cancelled=timeout_cancelled,
                                error=None if timeout_cancelled
                                else "remote cancellation identity unknown",
                            )
                        if cancel_requested:
                            return ArmOutcome(
                                spec.arm, "cancelled", 130, None, None,
                                cancelled=True,
                                error="remote cancellation did not finish before its deadline",
                            )
                        raise AmbiguousRemoteError(
                            "remote finalization exceeded its 300 second wait deadline"
                        )
                    continue
                record = last_record
            else:
                last_record = record
                status_force_no_multiplexing = False
            phase_deadline_epoch = record.get("phase_deadline_epoch")
            previous_phase_deadline_epoch = (
                previous_record.get("phase_deadline_epoch")
                if isinstance(previous_record, Mapping) else None
            )
            execution_progressed = (
                record.get("phase") == "execution"
                and isinstance(phase_deadline_epoch, (int, float))
                and not isinstance(phase_deadline_epoch, bool)
                and math.isfinite(phase_deadline_epoch)
                and isinstance(previous_record, Mapping)
                and previous_record.get("phase") == "execution"
                and isinstance(previous_phase_deadline_epoch, (int, float))
                and not isinstance(previous_phase_deadline_epoch, bool)
                and math.isfinite(previous_phase_deadline_epoch)
                and phase_deadline_epoch > previous_phase_deadline_epoch + 0.25
            )
            raw_identity = record.get("remote_run")
            identity = (RemoteRunIdentity.from_mapping(raw_identity)
                        if isinstance(raw_identity, Mapping) else None)
            if getattr(node, "pinned_host", None) is not None:
                self._node_for_lease(node, record)
            process_cancel_request(record)
            request_abandoned = (
                spec.spool_path is not None
                and _request_is_abandoned(self.config, spec.spool_path)
            )
            if (request_abandoned and record.get("state") == "released"
                    and spec.spool_path is not None):
                _publish_request_result(
                    self.config, spec.spool_path,
                    cancel_confirmed_box=spec.box,
                )
            elif (request_abandoned and record.get("result") is not None
                  and not post_deadline_collection_attempted):
                # Completion is not release confirmation. Keep polling so the
                # drain tombstone stays until the node has dropped the lease,
                # while another status RPC can still observe that release.
                self.sleeper(self.config.poll_seconds)
                continue
            completed = record.get("result")
            if (phase == "execution" and heartbeat_is_fresh(record)
                    and (execution_progressed or "phase_deadline_epoch" not in record)):
                post_deadline_collection_attempted = False
            if post_deadline_collection_attempted and completed is None:
                if not cancel_requested and not execution_timed_out:
                    if identity is None:
                        result = node.call(
                            "release", **key, expected_owner=dict(expected_owner),
                        )
                    else:
                        result = node.call(
                            "cancel", **key, identity=identity.to_dict(),
                            expected_owner=dict(expected_owner),
                        )
                    timeout_cancelled = result.get("status") in {"cancelled", "finished"}
                is_timed_out = execution_timed_out or not cancel_requested
                error = None if timeout_cancelled else (
                    "remote cancellation did not finish before its deadline"
                    if cancel_requested and not execution_timed_out
                    else "remote cancellation identity unknown"
                )
                return ArmOutcome(
                    spec.arm, "timeout" if is_timed_out else "cancelled",
                    124 if is_timed_out else 130, None, identity,
                    timed_out=is_timed_out, cancelled=timeout_cancelled,
                    error=error, lease=record,
                )
            if completed is not None:
                kind = completed.get("status")
                if kind == "MEMORY_LIMIT":
                    return _memory_limit_arm_outcome(
                        spec, record, identity, completed,
                    )
                setup_failure_type = completed.get("setup_failure_type")
                if not isinstance(setup_failure_type, str) or not setup_failure_type:
                    setup_failure_type = None
                if kind == "capacity-refused":
                    reason = completed.get("reason")
                    return ArmOutcome(
                        spec.arm, "capacity", 75, None, identity, lease=record,
                        error=str(reason) if isinstance(reason, str) else None,
                    )
                if kind == "artifact-limit":
                    error = completed.get("error")
                    return ArmOutcome(
                        spec.arm, "artifact-limit", 125, None, identity,
                        error=error if isinstance(error, str)
                        else "remote result artifact exceeded its size cap",
                        lease=record, remote_ticket_accepted=True,
                    )
                if kind == "cancelled":
                    if execution_timed_out:
                        return ArmOutcome(spec.arm, "timeout", 124, None, identity,
                                          timed_out=True, cancelled=True,
                                          lease=record)
                    return ArmOutcome(spec.arm, "cancelled", int(completed.get("returncode", 130)),
                                      None, identity, cancelled=True,
                                      lease=record)
                if kind == "killed-by-deadline":
                    return ArmOutcome(spec.arm, "killed-by-deadline", 124, None, identity,
                                      timed_out=True, cancelled=True, lease=record,
                                      error=_deadline_error(completed))
                if kind == "deadline" or completed.get("timed_out"):
                    return ArmOutcome(spec.arm, "timeout", 124, None, identity,
                                      timed_out=True, cancelled=True,
                                      lease=record)
                workload_returncode = completed.get("returncode")
                exit_known = (
                    completed.get("exit_known") is True
                    and isinstance(workload_returncode, int)
                    and not isinstance(workload_returncode, bool)
                )
                command_started = completed.get("command_started") is True
                completed_error = completed.get("error")
                if not isinstance(completed_error, str) or not completed_error.strip():
                    completed_error = None
                streams = completed.get("streams")
                stderr = streams.get("stderr") if isinstance(streams, Mapping) else None
                tail = stderr.get("tail") if isinstance(stderr, Mapping) else None
                stderr_tail = tail.get("text") if isinstance(tail, Mapping) else None
                if not isinstance(stderr_tail, str) or not stderr_tail.strip():
                    stderr_tail = None
                else:
                    stderr_tail = stderr_tail.strip()
                    if tail.get("truncated") is True:
                        stderr_tail = f"{stderr_tail} (stderr tail truncated)"
                setup_error = completed_error or stderr_tail or "remote setup failed"
                if not exit_known and not command_started:
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, identity,
                                      error=setup_error,
                                      lease=record,
                                      setup_failure_type=setup_failure_type)
                omitted: list[str] = []
                receipt_valid = False
                try:
                    streams = completed.get("streams")
                    if not isinstance(streams, Mapping):
                        raise ReceiptError("node result omitted bounded stdout/stderr receipts")
                    output_parts: list[str] = []
                    for name in ("stdout", "stderr"):
                        stream = streams.get(name)
                        tail = stream.get("tail") if isinstance(stream, Mapping) else None
                        if not isinstance(tail, Mapping) or not isinstance(tail.get("text"), str):
                            raise ReceiptError(f"node result has an invalid {name} tail receipt")
                        output_parts.append(tail["text"])
                        if tail.get("truncated") is True:
                            omitted_bytes = tail.get("omitted_bytes")
                            if isinstance(omitted_bytes, int) and omitted_bytes > 0:
                                omitted.append(f"{name} omitted {omitted_bytes} bytes")
                    try:
                        receipt = receipt_from_output("\n".join(output_parts))
                    except ReceiptError as tail_error:
                        try:
                            fetch_node = node
                            if (isinstance(node, RemoteNode)
                                    and Path(node.box.remote_exec[0]).name == "ssh"):
                                fetch_node = self._fresh_pinned_node(node, record)
                            snapshot = streams.get("stdout")
                            fetched_stdout, fetched_truncated, fetched_omitted = (
                                self._fetch_verified_stream_tail(
                                    fetch_node, key, "stdout", snapshot,
                                )
                            )
                            output_parts[0] = fetched_stdout
                            omitted = [
                                detail for detail in omitted
                                if not detail.startswith("stdout omitted ")
                            ]
                            if fetched_truncated and fetched_omitted > 0:
                                omitted.append(f"stdout omitted {fetched_omitted} bytes")
                            receipt = receipt_from_output("\n".join(output_parts))
                        except (RemoteCIError, ReceiptError, OSError, ValueError) as fetch_error:
                            raise ReceiptError(
                                f"{tail_error}; verified stdout fetch failed: {fetch_error}"
                            ) from fetch_error
                    execution_argv = (
                        spec.command if spec.command is not None
                        else self.config.runner.command
                    )
                    sampled_hostname = record.get("sample", {}).get("hostname")
                    if (not isinstance(sampled_hostname, str)
                            or self._normalize_hostname(sampled_hostname)
                            != self._normalize_hostname(receipt.hostname)):
                        raise ReceiptError("receipt hostname differs from the measured node")
                    receipt_valid = True
                    override = self.config.runner.command_overrides.get(spec.command_id or "")
                    artifacts = self._fetch_command_artifacts(
                        spec, node, key, record,
                    )
                    receipt = replace(
                        receipt,
                        exit_only=bool(override and override.exit_only),
                        metadata={
                            **receipt.metadata,
                            **({"result_artifacts": artifacts} if artifacts else {}),
                            "box_id": spec.box,
                            "expected_hostname": self.config.boxes[spec.box].expected_hostname,
                            "measured_hostname": sampled_hostname,
                            **_daemon_config_receipt_metadata(self.config),
                            **_execution_receipt_metadata(
                                execution_argv, spec.selection, spec.caller_env,
                                spec.receipt_metadata, cwd_relative=spec.cwd_relative,
                            ),
                            "box_env_sha256": _environment_sha256(node.box.env),
                        },
                    )
                except ResultArtifactUnavailableError as exc:
                    workload_returncode = completed.get("returncode")
                    if (isinstance(workload_returncode, bool)
                            or not isinstance(workload_returncode, int)):
                        workload_returncode = 2
                    known_exit = _known_exit_collection_outcome(
                        spec, record, completed, identity,
                        f"result artifact unavailable: {exc}",
                    )
                    if known_exit is not None:
                        return known_exit
                    return ArmOutcome(
                        spec.arm, "missing-output", workload_returncode, None, identity,
                        error=f"missing-output: {exc}", lease=record,
                        remote_ticket_accepted=True,
                    )
                except ReceiptError as exc:
                    if omitted:
                        exc = ReceiptError(f"{exc}; truncated output: {', '.join(omitted)}")
                    if stderr_tail and stderr_tail not in str(exc):
                        exc = ReceiptError(f"{exc}; stderr tail: {stderr_tail}")
                    invalid_receipt = _known_exit_invalid_receipt_outcome(
                        spec, record, completed, identity, str(exc),
                    ) if not receipt_valid else None
                    if invalid_receipt is not None:
                        return invalid_receipt
                    if receipt_valid and exit_known:
                        return ArmOutcome(
                            spec.arm, "red", workload_returncode, None, identity,
                            error=str(exc), lease=record,
                            remote_ticket_accepted=True,
                        )
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, identity,
                                      error=str(exc), lease=record,
                                      setup_failure_type=setup_failure_type)
                if not exit_known and not command_started:
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, identity,
                                      error=setup_error,
                                      lease=record,
                                      setup_failure_type=setup_failure_type)
                if not exit_known:
                    return ArmOutcome(spec.arm, "setup-failed", 2, None, identity,
                                      error=completed_error or stderr_tail or "remote exit status unknown",
                                      lease=record,
                                      setup_failure_type=setup_failure_type)
                returncode = workload_returncode
                status = (
                    "green" if kind != "setup-failed" and returncode == 0
                    and _receipt_is_green(receipt) else "red"
                )
                return ArmOutcome(spec.arm, status, returncode, receipt, identity, lease=record)
            now = time.monotonic()
            state = record.get("state")
            heartbeat_fresh = heartbeat_is_fresh(record)
            publish_heartbeat(record)
            if phase == "setup" and (
                    (state == "running" and record.get("command_started") is True)
                    or (state is None and identity is not None)):
                phase = "execution"
                phase_deadline = now + phase_budgets["execution"]
                overall_result_deadline = max(
                    overall_result_deadline,
                    phase_deadline + phase_budgets["finalization"],
                )
            if (phase == "execution" and heartbeat_fresh
                    and (execution_progressed or "phase_deadline_epoch" not in record)):
                if execution_progressed:
                    progress_deadline = now + max(
                        0.0, phase_deadline_epoch - time.time(),
                    )
                    phase_deadline = max(phase_deadline, progress_deadline)
                else:
                    # Older helpers expose liveness but not a progress deadline;
                    # they still enforce their own wall deadline.
                    heartbeat_deadline = (
                        now + record["heartbeat_at"] - time.time()
                        + _remote_heartbeat_stale_seconds(self.config)
                    )
                    phase_deadline = max(phase_deadline, heartbeat_deadline)
                overall_result_deadline = max(
                    overall_result_deadline,
                    phase_deadline + phase_budgets["finalization"],
                )
            if state in {"draining", "released"} and phase != "finalization":
                phase = "finalization"
                phase_deadline = now + phase_budgets[phase]
                overall_result_deadline = max(
                    overall_result_deadline, phase_deadline,
                )
            if identity is None:
                if not record.get("holder_alive"):
                    raise AmbiguousRemoteError(
                        "node holder died before publishing a remote run identity or result")
                if phase == "setup" and now >= phase_deadline:
                    raise AmbiguousRemoteError(
                        "remote setup exceeded its 300 second wait deadline")
                if phase == "execution" and now >= phase_deadline and not heartbeat_fresh:
                    raise AmbiguousRemoteError(
                        "remote execution timed out before its identity could be verified")
                if phase == "finalization" and now >= phase_deadline:
                    if execution_timed_out:
                        return ArmOutcome(
                            spec.arm, "timeout", 124, None, identity,
                            timed_out=True, cancelled=timeout_cancelled, lease=record,
                            error=None if timeout_cancelled
                            else "remote cancellation identity unknown",
                        )
                    if cancel_requested:
                        return ArmOutcome(
                            spec.arm, "cancelled", 130, None, identity,
                            cancelled=True,
                            error="remote cancellation did not finish before its deadline",
                            lease=record,
                        )
                    raise AmbiguousRemoteError(
                        "remote finalization exceeded its 300 second wait deadline")
                self.sleeper(self.config.poll_seconds)
                continue
            if not record["holder_alive"]:
                raise RemoteCIError("node holder died without a result; remote identity is unknown")
            if phase == "setup" and now >= phase_deadline:
                raise AmbiguousRemoteError("remote setup exceeded its 300 second deadline")
            if phase == "execution" and now >= phase_deadline:
                result = node.call("cancel", **key, identity=identity.to_dict(),
                                   expected_owner=dict(expected_owner))
                timeout_cancelled = result["status"] in {"cancelled", "finished"}
                execution_timed_out = True
                phase = "finalization"
                phase_deadline = now + phase_budgets[phase]
                overall_result_deadline = max(
                    overall_result_deadline, phase_deadline,
                )
            elif phase == "finalization" and now >= phase_deadline:
                if execution_timed_out:
                    return ArmOutcome(
                        spec.arm, "timeout", 124, None, identity,
                        timed_out=True, cancelled=timeout_cancelled, lease=record,
                        error=None if timeout_cancelled else "remote cancellation identity unknown",
                    )
                if cancel_requested:
                    return ArmOutcome(
                        spec.arm, "cancelled", 130, None, identity,
                        cancelled=True,
                        error="remote cancellation did not finish before its deadline",
                        lease=record,
                    )
                raise AmbiguousRemoteError(
                    "remote finalization exceeded its 300 second wait deadline")
            self.sleeper(self.config.poll_seconds)

    def reap(self) -> list[dict[str, Any]]:
        results = []
        for name, node in self.nodes.items():
            # The configured box alias is the route for all lease operations.
            for record in node.call("list", active_only=True):
                if record.get("state") == "UNREADABLE":
                    results.append({
                        "box": name, "lease_id": None, "status": "unreadable",
                        "path": record.get("path"),
                    })
                    continue
                if record["state"] == "released":
                    continue
                if record.get("resident_submission") is True:
                    results.append({
                        "box": name, "lease_id": record.get("lease_id"),
                        "status": "resident", "request_id": record.get("request_id"),
                    })
                    continue
                try:
                    lease_node = self._node_for_lease(node, record)
                except AmbiguousRemoteError:
                    results.append({
                        "box": name, "lease_id": record["lease_id"],
                        "status": "unresolved",
                    })
                    continue
                status = "unknown"
                # A PID from another controller host proves nothing locally.
                alive = self._owner_alive(record)
                forgotten = (
                    alive is True
                    and self._owns(record)
                    and (record.get("request_id"), record.get("arm")) not in self._pending_enqueues
                    and self._lease_key(record) not in self._inflight
                )
                if forgotten:
                    status = self._release_forgotten(lease_node, record)
                elif alive is True:
                    status = "owned"
                elif alive is False and record.get("remote_run"):
                    identity = RemoteRunIdentity.from_mapping(record["remote_run"])
                    status = lease_node.call(
                        "cancel", run_dir=record["run_directory"],
                        lease_token=record["lease_token"],
                        identity=identity.to_dict(),
                        expected_owner={key: record.get(key) for key in
                                        ("owner_host", "owner_pid", "owner_start_token",
                                         "owner_identity")},
                    )["status"]
                results.append({"box": name, "lease_id": record["lease_id"], "status": status})
        return results


def _receipt_has_test_nodes(receipt: RemoteReceipt) -> bool:
    # Node counts come from the runner's per-run JUnit file; stdout summaries
    # remain diagnostics and cannot make echoed or stale output look green.
    if not receipt.has_test_counts:
        return False
    if receipt.collection_import_errors:
        return False
    return bool(
        receipt.passed or receipt.failed or receipt.skipped or receipt.errors
    )


def _receipt_is_green(receipt: RemoteReceipt, *, exit_only: bool = False) -> bool:
    if exit_only or receipt.exit_only:
        return receipt.returncode == 0 and receipt.status.lower() in {"pass", "passed", "green"}
    if not receipt.has_test_counts:
        return (
            receipt.status.lower() in {"pass", "passed", "green"}
            and receipt.returncode == 0
            and isinstance(receipt.metadata.get("stdout_path"), str)
            and bool(receipt.metadata["stdout_path"])
            and isinstance(receipt.metadata.get("stderr_path"), str)
            and bool(receipt.metadata["stderr_path"])
        )
    return (
        receipt.status.lower() in {"pass", "passed", "green"}
        and receipt.failed == 0
        and receipt.errors == 0
        and not receipt.collection_import_errors
        and not receipt.failing_node_ids
        and _receipt_has_test_nodes(receipt)
    )


def _arm_is_red(outcome: Mapping[str, Any] | ArmOutcome) -> bool:
    if isinstance(outcome, ArmOutcome):
        if outcome.status.lower() not in {"green", "pass", "passed"}:
            return True
        receipt = outcome.receipt
        return receipt is None or not _receipt_is_green(receipt)
    status = str(outcome.get("status", "red")).lower()
    if status not in {"green", "pass", "passed"}:
        return True
    receipt_value = outcome.get("receipt")
    if not isinstance(receipt_value, Mapping):
        return True
    try:
        return not _receipt_is_green(parse_receipt(receipt_value))
    except ReceiptError:
        return True


def _missing_output_reason(value: Mapping[str, Any]) -> str | None:
    error = value.get("error")
    if not isinstance(error, str):
        return None
    if error.startswith("missing-output:") or error.startswith("exit-unknown, output missing"):
        return error
    return None


def _result_has_missing_output(result: Mapping[str, Any]) -> bool:
    return any(
        isinstance(result.get(name), Mapping)
        and _missing_output_reason(result[name]) is not None
        for name in ("base", "candidate")
    )


def matched_pair_verdict(base: ArmOutcome | Mapping[str, Any], candidate: ArmOutcome | Mapping[str, Any]) -> dict[str, Any]:
    """Return a verdict where BASE collection ImportErrors are RED."""
    # The pair prevents a candidate-only green from hiding a broken tip.
    base_red = _arm_is_red(base)
    candidate_red = _arm_is_red(candidate)

    def failures(value: ArmOutcome | Mapping[str, Any]) -> set[str]:
        receipt = value.receipt if isinstance(value, ArmOutcome) else value.get("receipt")
        if isinstance(receipt, RemoteReceipt):
            return set(receipt.failing_node_ids) | set(receipt.collection_import_errors)
        if isinstance(receipt, Mapping):
            return set(_list_field(receipt.get("failing_node_ids"), "failing_node_ids")) | set(
                _list_field(receipt.get("collection_import_errors"), "collection_import_errors")
            )
        return set()

    def has_receipt(value: ArmOutcome | Mapping[str, Any]) -> bool:
        receipt = value.receipt if isinstance(value, ArmOutcome) else value.get("receipt")
        return isinstance(receipt, (RemoteReceipt, Mapping))

    if has_receipt(base) and has_receipt(candidate):
        base_failures = failures(base)
        candidate_failures = failures(candidate)
    else:
        base_failures = set()
        candidate_failures = set()
    base_dict = base.to_dict() if isinstance(base, ArmOutcome) else dict(base)
    candidate_dict = candidate.to_dict() if isinstance(candidate, ArmOutcome) else dict(candidate)
    base_hostname = _outcome_hostname(base)
    candidate_hostname = _outcome_hostname(candidate)
    hostname_mismatch = (
        base_hostname is not None and candidate_hostname is not None
        and base_hostname != candidate_hostname
    )
    base_box = _outcome_box_id(base)
    candidate_box = _outcome_box_id(candidate)
    box_id = base_box if base_box is not None and base_box == candidate_box else None
    invalid_evidence_reason = (
        f"matched-pair hostnames differ: base={base_hostname}, "
        f"candidate={candidate_hostname}"
        if hostname_mismatch else None
    )
    return {
        "schema": RESULT_SCHEMA,
        "status": (
            "INVALID_EVIDENCE" if hostname_mismatch
            else "RED" if base_red or candidate_red else "GREEN"
        ),
        "base": base_dict,
        "candidate": candidate_dict,
        "base_red": base_red,
        "candidate_red": candidate_red,
        "new_failure_node_ids": sorted(candidate_failures - base_failures),
        "fixed_failure_node_ids": sorted(base_failures - candidate_failures),
        "box_id": box_id,
        "measured_hostnames": {
            "base": base_hostname,
            "candidate": candidate_hostname,
        },
        **({"invalid_evidence_reason": invalid_evidence_reason}
           if invalid_evidence_reason else {}),
    }


def _outcome_hostname(value: ArmOutcome | Mapping[str, Any]) -> str | None:
    receipt = value.receipt if isinstance(value, ArmOutcome) else value.get("receipt")
    if isinstance(receipt, RemoteReceipt):
        return receipt.hostname
    if isinstance(receipt, Mapping):
        hostname = receipt.get("hostname")
        return hostname if isinstance(hostname, str) and hostname else None
    return None


def _outcome_box_id(value: ArmOutcome | Mapping[str, Any]) -> str | None:
    if isinstance(value, ArmOutcome):
        receipt = value.receipt
        lease = value.lease
    else:
        receipt = value.get("receipt")
        lease = value.get("lease")
    if isinstance(receipt, RemoteReceipt):
        box_id = receipt.metadata.get("box_id")
    elif isinstance(receipt, Mapping):
        box_id = receipt.get("box_id")
    else:
        box_id = None
    if not isinstance(box_id, str) or not box_id:
        box_id = (
            lease.get("box") or lease.get("box_id")
            if isinstance(lease, Mapping) else None
        )
    return box_id if isinstance(box_id, str) and box_id else None


def _pair_box_lost(value: Any) -> bool:
    if isinstance(value, NoCapacityAvailable):
        return False
    if isinstance(value, HealthProbeUnknown):
        return True
    if isinstance(value, NoHealthyBox) and not isinstance(value, NoCapacityAvailable):
        return True
    if isinstance(value, ArmOutcome):
        if value.status == "capacity":
            message = (value.error or "").lower()
            return value.remote_ticket_accepted is not True and any(
                signature in message for signature in _TRANSIENT_HEALTH_PROBE_SIGNATURES
            )
        details = [value.status, value.error or ""]
        if isinstance(value.lease, Mapping):
            details.append(str(value.lease.get("release_reason", "")))
            result = value.lease.get("result")
            if isinstance(result, Mapping):
                details.append(str(result.get("reason", "")))
    elif isinstance(value, Mapping):
        details = [str(value.get("status", "")), str(value.get("error", ""))]
        lease = value.get("lease")
        if isinstance(lease, Mapping):
            details.append(str(lease.get("release_reason", "")))
            result = lease.get("result")
            if isinstance(result, Mapping):
                details.append(str(result.get("reason", "")))
    else:
        details = [str(value)]
    message = " ".join(details).lower()
    return any(marker in message for marker in (
        "cordon", "drain", "offline", "unhealthy", "hostname-mismatch",
        "connection refused", "connection reset", "connection timed out",
        "unreachable", "peer is unreachable",
    ))


def build_pair_specs(request: Mapping[str, Any], config: DaemonConfig) -> tuple[ArmSpec, ArmSpec]:
    box_value = request.get("box")
    if not isinstance(box_value, str) or box_value not in config.boxes:
        raise RemoteCIError("matched arms must be pinned to a selected box")
    box = box_value
    selection = tuple(str(value) for value in request["selection"])
    base_selection = list(selection)
    if request.get("command") is None and config.runner.base_collection_option not in base_selection:
        if config.profile_enabled:
            base_selection.insert(0, config.runner.base_collection_option)
        else:
            base_selection.append(config.runner.base_collection_option)
    test_files = tuple(str(value) for value in request["test_files"])
    command = tuple(str(value) for value in request["command"]) if request.get("command") is not None else None
    command_id = str(request["command_id"]) if request.get("command_id") is not None else None
    route_reason = str(request["route_reason"]) if request.get("route_reason") is not None else None
    common = {
        "tip_sha": str(request["tip_sha"]),
        "candidate_sha": str(request["candidate_sha"]),
        "test_files": test_files,
        "request_id": str(request["request_id"]),
        "box": box,
        "command": command,
        "command_id": command_id,
        "default_branch_sha": request.get("_default_branch_sha"),
        "base_sha": (
            str(request["base_sha"]) if request.get("base_sha") is not None else None
        ),
        "route_reason": route_reason,
        "head_sha": str(request.get("head_sha", request["candidate_sha"])),
        "dirty": bool(request.get("dirty", False)),
        "cwd_relative": str(request.get("cwd_relative", "")),
        "caller_env": dict(request.get("caller_env", {})),
        "receipt_metadata": dict(request.get("receipt_metadata", {})),
        "caller_identity": request.get("caller_identity"),
        "spool_path": Path(request["_spool_path"]) if request.get("_spool_path") else None,
        "box_set": tuple(request["box_set"]) if request.get("box_set") is not None else None,
        "rsync_source": request.get("_rsync_source"),
    }
    snapshot_root = Path(request["snapshot_root"]) if request.get("snapshot_root") else None
    if (config.admission_mode != "box"
            and config.fallback != "queue"
            and not _request_has_resident_ticket_checkpoint(request)):
        common.update(
            snapshot_sha=str(request.get("snapshot_sha", common["candidate_sha"])),
            bundle_path=(Path(request["bundle_path"])
                         if request.get("bundle_path") else None),
            snapshot_root=snapshot_root,
            snapshot_ref=(str(request["snapshot_ref"])
                          if request.get("snapshot_ref") else None),
        )
        base_values = common
        candidate_values = common
    else:
        base_values = {
            **common,
            "snapshot_sha": str(request.get("base_snapshot_sha", common["tip_sha"])),
            "bundle_path": (Path(request["base_bundle_path"])
                            if request.get("base_bundle_path") else None),
            "snapshot_root": snapshot_root,
            "snapshot_ref": (str(request["base_snapshot_ref"])
                             if request.get("base_snapshot_ref") else None),
        }
        candidate_values = {
            **common,
            "snapshot_sha": str(request.get("snapshot_sha", common["candidate_sha"])),
            "bundle_path": (Path(request["bundle_path"])
                            if request.get("bundle_path") else None),
            "snapshot_root": snapshot_root,
            "snapshot_ref": (str(request["snapshot_ref"])
                             if request.get("snapshot_ref") else None),
        }
    return (
        ArmSpec(arm="base", sha=common["tip_sha"], selection=tuple(base_selection),
                overlay=request.get("command") is None, **base_values),
        ArmSpec(
            arm="candidate", sha=common["candidate_sha"], selection=selection,
            overlay=False,
            **candidate_values,
        ),
    )


def _command_for_node(
    spec: ArmSpec, node_id: str, rules: SelectionRules, *, repo_root: str,
) -> tuple[str, ...]:
    command: list[str] = []
    waiting_for_value = False
    for value in spec.command if spec.command is not None else spec.selection:
        if waiting_for_value:
            command.append(value)
            waiting_for_value = False
            continue
        if value in rules.value_options:
            command.append(value)
            waiting_for_value = True
            continue
        if value.startswith("-"):
            command.append(value)
            continue
        path = value.split("::", 1)[0].replace("\\", "/")
        if posixpath.isabs(path):
            path = posixpath.relpath(path, repo_root)
        else:
            path = posixpath.normpath(posixpath.join(spec.cwd_relative, path))
        if path not in spec.test_files:
            command.append(value)
    command.append(node_id)
    return tuple(command)


def _publish_pair_recheck_count(request: Mapping[str, Any], runner: RemoteRunner, count: int) -> None:
    request_id = str(request["request_id"])
    queued = runner.config.queue_dir / f"{request_id}.json"
    if queued.is_file():
        selected = _daemon_request_from_disk(
            json.loads(queued.read_text(encoding="utf-8")),
        )
        selected["_pair_rechecked_ids"] = count
        _atomic_write_json(queued, _daemon_request_for_disk(selected))


def _pin_request_box(
    request: Mapping[str, Any], runner: RemoteRunner, *, excluding: Sequence[str] = (),
    deadline: float | None = None,
) -> dict[str, Any]:
    selected = dict(request)
    if deadline is None:
        timeout = getattr(getattr(runner.config, "runner", None), "timeout_seconds", 1.0)
        deadline = time.monotonic() + timeout
    pinned_box = selected.get("box")
    if isinstance(pinned_box, str):
        return selected
    box_set = selected.get("box_set")
    placement = runner.choose_box(
        excluding=excluding, deadline=deadline,
        **({"box_set": box_set} if box_set is not None else {}),
    )
    selected["box"] = (
        placement.box_name if isinstance(placement, BoxPlacement) else placement
    )
    return selected


def _run_arm_with_placement_retries(
    request: Mapping[str, Any], runner: RemoteRunner, spec: ArmSpec, *,
    deadline: float, pinned_at_entry: bool | None = None,
    fixed_pair_box: bool = False, explicit_pair_pin: bool = False,
    excluding_boxes: Sequence[str] = (),
) -> ArmOutcome:
    started = request.get("_admission_started_at", time.monotonic())
    selected = dict(request)
    boxes = set(getattr(runner.config, "boxes", {}))
    if request.get("box_set") is not None:
        boxes.intersection_update(request["box_set"])
    tried: set[str] = set()
    latest_error: RemoteCIError | None = None
    capacity_seen = False
    reported_error: str | None = None
    retry_delay = max(0.005, getattr(runner.config, "poll_seconds", 0.05))

    def single_box_pin() -> bool:
        box_set = selected.get("box_set")
        return isinstance(box_set, (list, tuple)) and len(box_set) == 1

    def include_box(error: RemoteCIError) -> RemoteCIError:
        box = selected.get("box")
        if not isinstance(box, str) and single_box_pin():
            box = selected["box_set"][0]
        if isinstance(box, str) and box not in str(error):
            return type(error)(f"box {box}: {error}")
        return error

    def wait_for_capacity(*, report_placement: bool = False) -> None:
        nonlocal reported_error, retry_delay
        if report_placement and explicit_pair_pin and spec.spool_path is not None:
            error = str(latest_error)
            if error != reported_error:
                with contextlib.suppress(OSError, RemoteCIError):
                    _publish_request_result(runner.config, spec.spool_path, {
                        "schema": RESULT_SCHEMA, "request_id": spec.request_id,
                        "status": "SUBMITTED", "box_id": spec.box, "error": error,
                        "remote_ticket_accepted": False,
                    }, deadline=deadline)
                    reported_error = error
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            waited = max(0.0, time.monotonic() - started)
            raise NoCapacityAvailable(
                f"remote request timed out waiting for Studio capacity after "
                f"{waited:.1f}s; {latest_error or 'capacity remained unavailable'}"
            ) from latest_error
        sleeper = getattr(runner, "sleeper", None) or time.sleep
        sleeper(min(retry_delay, remaining))
        retry_delay = min(retry_delay * 2, 1.0)
        tried.clear()

    while True:
        recovering = _request_has_resident_ticket_checkpoint(selected)
        if time.monotonic() >= deadline and not recovering:
            wait_for_capacity()
        current = spec
        try:
            if fixed_pair_box:
                if not isinstance(selected.get("box"), str):
                    raise RemoteCIError("matched arm has no committed pair box")
            elif not recovering:
                selected = _pin_request_box(
                    selected, runner,
                    excluding=tuple(sorted(set(excluding_boxes) | tried)),
                    deadline=deadline,
                )
            box = selected.get("box")
            if isinstance(box, str):
                current = replace(
                    spec, box=box,
                    box_set=(box,) if fixed_pair_box else spec.box_set,
                )
                if isinstance(request, MutableMapping):
                    request["box"] = box
            if (recovering
                    and getattr(runner.config, "admission_mode", None) != "box"):
                outcome = runner._run_resident_arm(current, admission_deadline=deadline)
            else:
                outcome = runner.run_arm(current, admission_deadline=deadline)
            queue_expired = _expired_queue_without_execution({"candidate": outcome.to_dict()})
            if outcome.status not in {"capacity", "expired"} and not queue_expired:
                if (outcome.status == "setup-failed" and single_box_pin()
                        and not fixed_pair_box
                        and outcome.remote_ticket_accepted is not True):
                    box = selected.get("box")
                    if not isinstance(box, str):
                        box = current.box
                    detail = outcome.error or "setup failed without a reported cause"
                    latest_error = NoCapacityAvailable(
                        f"box {box}: setup failed: {detail}"
                    )
                    capacity_seen = True
                    if spec.spool_path is not None:
                        _save_resident_arm(spec.spool_path, spec.arm, {})
                        resident = dict(selected.get("_resident") or {})
                        arms = dict(resident.get("arms") or {})
                        arms.pop(spec.arm, None)
                        selected["_resident"] = {**resident, "arms": arms}
                    wait_for_capacity()
                    continue
                return outcome
            if queue_expired:
                # Expiry before execution releases the ticket; placement may try
                # another box with the same remaining request budget.
                _save_resident_arm(spec.spool_path, spec.arm, {})
                resident = dict(selected.get("_resident") or {})
                arms = dict(resident.get("arms") or {})
                arms.pop(spec.arm, None)
                selected["_resident"] = {**resident, "arms": arms}
                recovering = False
                pinned_at_entry = False
            latest_error = include_box(NoCapacityAvailable(
                f"admission reason: {outcome.error or 'capacity remained unavailable'}"
            ))
            capacity_seen = True
            if outcome.remote_ticket_accepted is True and not queue_expired:
                # A resident ticket owns its box until collected or withdrawn.
                wait_for_capacity()
                continue
            if fixed_pair_box:
                if not explicit_pair_pin and _pair_box_lost(outcome):
                    return outcome
                wait_for_capacity(report_placement=not recovering)
                continue
        except (NoCapacityAvailable, HealthProbeUnknown) as exc:
            latest_error = include_box(exc)
            capacity_seen = True
            if fixed_pair_box:
                if not explicit_pair_pin and _pair_box_lost(exc):
                    raise
                wait_for_capacity(report_placement=not recovering)
                continue
            if pinned_at_entry:
                wait_for_capacity()
                continue
            if (isinstance(exc, HealthProbeUnknown)
                    and getattr(runner.config, "fallback", None) == "queue"
                    and not pinned_at_entry and not recovering):
                box = selected.get("box")
                if isinstance(box, str):
                    _abandon_request_box(selected, spec.spool_path, box)
                wait_for_capacity()
                continue
        except NoHealthyBox as exc:
            latest_error = include_box(exc)
            single_pin_probe_failure = (
                single_box_pin() and "probe-error" in str(exc).casefold()
            )
            if fixed_pair_box:
                raise
            if ((not selected.get("box") or pinned_at_entry)
                    and not single_pin_probe_failure):
                raise

        failed_box = selected.get("box")
        if single_box_pin() or pinned_at_entry or recovering or not isinstance(failed_box, str):
            wait_for_capacity(report_placement=not recovering)
            continue
        repeated_box = failed_box in tried
        tried.add(failed_box)
        _abandon_request_box(selected, spec.spool_path, failed_box)
        if getattr(runner.config, "admission_mode", None) == "box":
            _save_resident_arm(spec.spool_path, current.arm, {})
        if repeated_box or not (boxes - tried):
            if not capacity_seen:
                raise latest_error
            wait_for_capacity()


def _request_admission_deadline(
    request: Mapping[str, Any], runner: RemoteRunner,
) -> float:
    deadline = request.get("_admission_deadline")
    if isinstance(deadline, (int, float)) and not isinstance(deadline, bool):
        return float(deadline)
    wait_seconds = _request_admission_wait_seconds(request, runner.config)
    return time.monotonic() + wait_seconds


def _request_admission_wait_seconds(
    request: Mapping[str, Any], config: DaemonConfig,
) -> float:
    command_id = request.get("command_id")
    if request.get("command") is not None and isinstance(command_id, str):
        return _command_queue_wait_seconds(config, command_id)
    return config.runner.timeout_seconds


def _arm_acceptance(*outcomes: ArmOutcome) -> bool | None:
    if any(outcome.remote_ticket_accepted is True for outcome in outcomes):
        return True
    if any(outcome.remote_ticket_accepted is None for outcome in outcomes):
        return None
    return False


def _submitted_response(
    request_id: str, *, box_id: str | None = None, **arms: ArmOutcome,
) -> dict[str, Any]:
    return {
        "schema": RESULT_SCHEMA,
        "request_id": request_id,
        "status": "SUBMITTED",
        **({"box_id": box_id} if box_id is not None else {}),
        **{name: outcome.to_dict() for name, outcome in arms.items()},
        "remote_ticket_accepted": _arm_acceptance(*arms.values()),
    }


def _complete_pytest_receipt(receipt: RemoteReceipt) -> bool:
    if not receipt.has_test_counts:
        return False
    if receipt.returncode == 0:
        return _receipt_is_green(receipt)
    return (
        receipt.returncode == 1 and receipt.status == "fail"
        and not receipt.collection_import_errors
        and receipt.metadata.get("failure_summary_complete") is True
        and all("::" in node and not node.startswith(("-", "@"))
                for node in receipt.failing_node_ids)
        and len(set(receipt.failing_node_ids)) == receipt.failed + receipt.errors > 0
    )


def _recent_pair_results(result_dir: Path) -> list[Path]:
    def entries() -> Iterator[tuple[int, Path]]:
        try:
            with os.scandir(result_dir) as directory:
                for entry in directory:
                    if not entry.name.endswith(".json"):
                        continue
                    try:
                        info = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISREG(info.st_mode):
                        yield info.st_mtime_ns, Path(entry.path)
        except OSError:
            return

    # Enumerate directory metadata, then open only the newest result bodies.
    return [path for _, path in heapq.nlargest(PAIR_BASE_RESULT_SCAN_LIMIT, entries())]


def _recorded_pair_bases(
    request: Mapping[str, Any], config: DaemonConfig, base: ArmSpec,
) -> Iterator[tuple[str, ArmOutcome]]:
    # Only command pairs have receipts for the unmodified base tree.
    if (request.get("fresh_base") or base.command is None
            or _pytest_argument_index(base.command) is None):
        return
    if not request.get("_pair_base_record") and _load_resident_arm(base.spool_path, "base"):
        return
    override = config.runner.command_overrides.get(base.command_id or "")
    # Overrides are outside the historical command fingerprint. Require the
    # same config snapshot when an override can change what pytest selects.
    config_sha = None
    if override is not None:
        if config.config_identity is None:
            return
        config_sha = config.config_identity.sha256
    if any(
        arg in {"-x", "--exitfirst", "--stepwise", "--sw", "--last-failed", "--lf"}
        or arg.startswith("--maxfail")
        for arg in (*base.command, *(override.pytest_args if override else ()))
    ):
        return
    execution_key = _execution_receipt_metadata(
        base.command, base.selection, base.caller_env, cwd_relative=base.cwd_relative,
    )
    pinned_record = request.get("_pair_base_record")
    paths = (
        [config.result_dir / f"{pinned_record}.json"]
        if isinstance(pinned_record, str) and _ID_RE.fullmatch(pinned_record)
        else _recent_pair_results(config.result_dir)
    )
    for path in paths:
        if path.stem == base.request_id:
            continue
        try:
            result = json.loads(path.read_text(encoding="utf-8"))
            if (not isinstance(result, dict) or result.get("schema") != RESULT_SCHEMA
                    or result.get("project_id") != config.repo
                    or result.get("request_id") != path.stem
                    or result.get("status") not in {"GREEN", "RED"}
                    or not isinstance(result.get("finished_at"), str)
                    or _request_cancelled(config, path.stem)):
                continue
            arm = result.get("base")
            if (not isinstance(arm, dict) or arm.get("status") not in {"green", "red"}
                    or arm.get("timed_out") is not False or arm.get("cancelled") is not False
                    or arm.get("error") or arm.get("recorded_request_id")):
                continue
            raw = arm.get("receipt")
            if (not isinstance(raw, dict)
                    or any(key not in raw for key in (
                        "status", "returncode", "passed", "failed", "skipped",
                        "errors", "failing_node_ids", "collection_import_errors",
                    ))
                    or raw.get("tip_sha") != base.sha or raw.get("snapshot_sha") != base.sha
                    or raw.get("command_id") != base.command_id
                    or any(raw.get(key) != value for key, value in execution_key.items())
                    or (config_sha is None and raw.get("command_override_id"))
                    or (config_sha is not None and raw.get("daemon_config_sha256") != config_sha)
                    or not isinstance(raw.get("box_id"), str)
                    or raw["box_id"] not in config.boxes
                    or not isinstance(raw.get("box_env_sha256"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", raw["box_env_sha256"])
                    or not isinstance(raw.get("requirements_sha256"), str)
                    or not re.fullmatch(r"[0-9a-f]{64}", raw["requirements_sha256"])):
                continue
            receipt = parse_receipt(raw)
        except (OSError, UnicodeError, json.JSONDecodeError, ReceiptError):
            continue
        if (not _complete_pytest_receipt(receipt)
                or arm.get("returncode") != receipt.returncode
                or (arm["status"] == "green") != (receipt.returncode == 0)):
            continue
        yield path.stem, ArmOutcome("base", arm["status"], receipt.returncode, receipt)


def _base_record_matches_candidate(
    record: RemoteReceipt, candidate: ArmOutcome, config: DaemonConfig,
) -> bool:
    receipt = candidate.receipt
    if (receipt is None or candidate.status not in {"green", "red"}
            or candidate.cancelled or candidate.timed_out or candidate.returncode != receipt.returncode
            or not _complete_pytest_receipt(receipt)
            or receipt.metadata.get("requirements_sha256") != record.metadata["requirements_sha256"]):
        return False
    box_id = receipt.metadata.get("box_id")
    if not isinstance(box_id, str):
        return False
    measured_box = config.boxes.get(box_id)
    recorded_box = config.boxes[record.metadata["box_id"]]
    return (
        measured_box is not None
        and RemoteRunner._normalize_hostname(receipt.hostname)
        == RemoteRunner._normalize_hostname(measured_box.expected_hostname)
        and RemoteRunner._normalize_hostname(record.hostname)
        == RemoteRunner._normalize_hostname(recorded_box.expected_hostname)
        and RemoteRunner._normalize_hostname(record.hostname)
        == RemoteRunner._normalize_hostname(receipt.hostname)
        and record.metadata.get("source_history_shallow", True)
        == receipt.metadata.get("source_history_shallow", True)
        and measured_box.p_cores == recorded_box.p_cores
        and measured_box.python_interpreter == recorded_box.python_interpreter
        and isinstance(record.metadata.get("box_env_sha256"), str)
        and record.metadata["box_env_sha256"] == receipt.metadata.get("box_env_sha256")
        and _environment_sha256(measured_box.env) == receipt.metadata["box_env_sha256"]
    )


def _recheck_recorded_base(
    request: MutableMapping[str, Any], runner: RemoteRunner, base: ArmSpec,
    candidate: ArmOutcome, verdict: dict[str, Any], record_id: str, *, deadline: float,
    explicit_pair_pin: bool,
) -> dict[str, Any] | None:
    node_ids = tuple(verdict["new_failure_node_ids"])
    box = candidate.receipt.metadata["box_id"]
    request["box"] = box
    if base.spool_path is not None and not request.get("_pair_base_record"):
        # A resident recheck can span daemon passes. Keep its source fixed while
        # the targeted ticket is outstanding, even if a newer result arrives.
        saved = _daemon_request_from_disk(json.loads(base.spool_path.read_text(encoding="utf-8")))
        saved["_pair_base_record"] = record_id
        _persist_daemon_request(base.spool_path, saved)
    spec = replace(
        base, box=box, box_set=(box,),
        command=(*_command_for_node(
            base, node_ids[0], runner.config.selection, repo_root=str(request["repo_root"]),
        ), *node_ids[1:]),
        generated_node_id=node_ids[0],
    )
    recheck = _run_arm_with_placement_retries(
        request, runner, spec, deadline=deadline, pinned_at_entry=True,
        fixed_pair_box=True,
        explicit_pair_pin=explicit_pair_pin,
    )
    verdict["base_recheck"] = recheck.to_dict()
    if recheck.status == "submitted":
        result = _submitted_response(str(request["request_id"]), candidate=candidate)
        result.update(base=verdict["base"], base_recheck=verdict["base_recheck"])
        return result
    if (recheck.returncode in {4, 5} and len(node_ids) == 1
            and recheck.receipt is not None and not _receipt_has_test_nodes(recheck.receipt)
            and recheck.receipt.has_test_counts
            and not recheck.receipt.collection_import_errors
            and recheck.receipt.metadata.get("box_id") == box):
        verdict["rechecks"] = {node_ids[0]: {"classification": "absent-at-base"}}
        verdict["absent_at_base_node_ids"] = list(node_ids)
        verdict["new_failure_node_ids"] = []
        return None
    if (_outcome_has_memory_limit(recheck) or recheck.status not in {"green", "red"}
            or recheck.receipt is None
            or not _base_record_matches_candidate(recheck.receipt, candidate, runner.config)
            or recheck.receipt.metadata["box_id"] != box
            or recheck.returncode != recheck.receipt.returncode
            or not _complete_pytest_receipt(recheck.receipt)
            or sum((recheck.receipt.passed, recheck.receipt.failed,
                    recheck.receipt.errors, recheck.receipt.skipped)) != len(node_ids)
            or not set(recheck.receipt.failing_node_ids).issubset(node_ids)):
        verdict.update(
            status="ERROR", error=_setup_failure_detail(recheck)
            or "targeted base recheck did not produce a complete result on the candidate box",
        )
        return None
    repeated = set(recheck.receipt.failing_node_ids)
    verdict["new_failure_node_ids"] = sorted(set(node_ids) - repeated)
    verdict["rechecks"] = {
        node_id: {"classification": "base-failing" if node_id in repeated else "regression"}
        for node_id in node_ids
    }
    return None


def run_matched_pair(request: Mapping[str, Any], runner: RemoteRunner) -> dict[str, Any]:
    admission_deadline = _request_admission_deadline(request, runner)
    resident_recovery = _request_has_resident_ticket_checkpoint(request)
    queue_wait_seconds = _request_admission_wait_seconds(request, runner.config)
    resident = request.get("_resident")
    resident_arms = resident.get("arms") if isinstance(resident, Mapping) else None
    resident_checkpoints = []
    if isinstance(resident_arms, Mapping):
        resident_checkpoints = [
            (arm, state)
            for arm, state in resident_arms.items()
            if isinstance(state, Mapping)
            and state.get("phase") in {"submitting", "accepted", "collecting"}
        ]
    resident_cancel_outcomes: dict[str, ArmOutcome] = {}

    def pair_not_placed(box_id: str | None, detail: Any = None) -> dict[str, Any]:
        error = (
            f"pair not placed: no box could admit both arms within "
            f"{queue_wait_seconds:g} s"
        )
        if detail:
            error += f"; last placement reason: {detail}"
        if resident_recovery:
            for arm_name, state in resident_checkpoints:
                checkpoint_box = state.get("box")
                if not isinstance(checkpoint_box, str):
                    error += f"; accepted {arm_name} checkpoint has no box"
                    continue
                error += f"; accepted {arm_name} checkpoint remains on box {checkpoint_box}"
                if box_id is not None and checkpoint_box != box_id:
                    error += (
                        f"; refusing to resume across boxes {checkpoint_box} and {box_id}"
                    )
                elif box_id is not None:
                    box_set = request.get("box_set")
                    allowed_boxes = (
                        set(box_set) if isinstance(box_set, (list, tuple))
                        else set(runner.config.boxes)
                    )
                    alternatives = sorted(
                        (allowed_boxes & set(runner.config.boxes))
                        - set(getattr(runner.config, "deny_boxes", ()))
                        - {checkpoint_box}
                    )
                    if alternatives:
                        error += (
                            f"; moving to configured box(es) {', '.join(alternatives)} "
                            f"would split the pair"
                        )
        result = {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "ERROR", "fallback_reason": "pair-not-placed",
            "error": error,
            **({"returncode": 75} if isinstance(detail, NoCapacityAvailable) else {}),
            **({"box_id": box_id} if box_id is not None else {}),
        }
        result.update({
            arm: outcome.to_dict()
            for arm, outcome in resident_cancel_outcomes.items()
        })
        return result

    selected_request = dict(request)
    requested_box = selected_request.get("box")
    allowed = selected_request.get("box_set")
    if requested_box is None and allowed is not None and len(allowed) == 1:
        requested_box = selected_request["box"] = allowed[0]
    requested_box_is_valid = (
        isinstance(requested_box, str) and requested_box in runner.config.boxes
    )
    explicit_pair_pin = requested_box_is_valid
    if requested_box is not None and not requested_box_is_valid:
        selected_request.pop("box", None)
    spec_box = (
        requested_box if requested_box_is_valid else next(iter(runner.config.boxes))
    )
    specs_request = {**selected_request, "box": spec_box}
    base, candidate = build_pair_specs(specs_request, runner.config)
    requested_box_set = selected_request.get("box_set")
    box_was_pinned = (
        requested_box_is_valid
        or isinstance(requested_box_set, (list, tuple))
        and len(requested_box_set) == 1
    )

    pair_box = selected_request.get("box")

    def reject_resident_pair(box_id: str | None, detail: Any) -> dict[str, Any]:
        _mark_request_cancelled(
            runner.config, str(request["request_id"]),
            "matched-pair-resident-box-mismatch",
        )
        spool_path = (
            Path(selected_request["_spool_path"])
            if selected_request.get("_spool_path") else None
        )
        specs = {"base": base, "candidate": candidate}
        pending = {
            arm for arm, state in resident_checkpoints
            if state.get("cancel_acknowledged") is not True
        }
        for arm in tuple(pending):
            state = (
                _load_resident_arm(spool_path, arm)
                if spool_path is not None
                else dict(next(value for name, value in resident_checkpoints if name == arm))
            )
            if state.get("cancel_acknowledged") is True:
                pending.remove(arm)
                continue
            checkpoint_box = state.get("box")
            arm_spec = specs[arm]
            if isinstance(checkpoint_box, str) and checkpoint_box in runner.config.boxes:
                arm_spec = replace(arm_spec, box=checkpoint_box)
            outcome = runner._run_resident_arm(
                arm_spec, admission_deadline=admission_deadline,
            )
            resident_cancel_outcomes[arm] = outcome
            state = (
                _load_resident_arm(spool_path, arm)
                if spool_path is not None else state
            )
            lease_result = (
                outcome.lease.get("result")
                if isinstance(outcome.lease, Mapping) else None
            )
            if (state.get("cancel_acknowledged") is True
                    or isinstance(lease_result, Mapping)):
                pending.remove(arm)
        if pending:
            result = pair_not_placed(box_id, detail)
            result["status"] = "SUBMITTED"
            result["remote_ticket_accepted"] = True
            return result
        return pair_not_placed(box_id, detail)

    if resident_recovery:
        checkpoint_boxes = {
            state.get("box") for _arm, state in resident_checkpoints
            if isinstance(state.get("box"), str)
        }
        if len(checkpoint_boxes) > 1:
            details = ", ".join(
                f"{arm} on {state.get('box') or 'an unknown box'}"
                for arm, state in resident_checkpoints
            )
            return reject_resident_pair(
                pair_box if isinstance(pair_box, str) else None,
                f"resident pair checkpoints disagree: {details}",
            )
        if not isinstance(pair_box, str) and checkpoint_boxes:
            pair_box = next(iter(checkpoint_boxes))
        if not isinstance(pair_box, str):
            return reject_resident_pair(None, "resident pair has no committed pair box")
        box_set = selected_request.get("box_set")
        allowed_boxes = (
            set(box_set) if isinstance(box_set, (list, tuple))
            else set(runner.config.boxes)
        )
        if (pair_box not in runner.config.boxes
                or pair_box not in allowed_boxes
                or pair_box in getattr(runner.config, "deny_boxes", ())):
            return reject_resident_pair(
                pair_box,
                f"resident checkpoint box {pair_box} is outside pair placement constraints",
            )
        for arm_name, state in resident_checkpoints:
            checkpoint_box = state.get("box")
            if checkpoint_box != pair_box:
                return reject_resident_pair(
                    pair_box,
                    f"resident {arm_name} checkpoint is on box {checkpoint_box or 'unknown'}, "
                    f"but the matched pair is pinned to box {pair_box}",
                )
        try:
            spool_path = (
                Path(selected_request["_spool_path"])
                if selected_request.get("_spool_path") else None
            )
            _persist_request_box(spool_path, pair_box)
        except RemoteCIError as exc:
            return reject_resident_pair(pair_box, exc)
        selected_request["box"] = pair_box
        base, candidate = build_pair_specs(selected_request, runner.config)

    candidate_outcome: ArmOutcome | None = None
    candidate_box: str | None = None
    records = _recorded_pair_bases(request, runner.config, base)
    recorded = next(records, None)
    if recorded is not None:
        try:
            candidate_outcome = _run_arm_with_placement_retries(
                selected_request, runner, candidate, deadline=admission_deadline,
                pinned_at_entry=box_was_pinned,
                explicit_pair_pin=explicit_pair_pin,
            )
        except NoCapacityAvailable as exc:
            return pair_not_placed(selected_request.get("box"), exc)
        if candidate_outcome.status == "submitted":
            return _submitted_response(
                str(request["request_id"]), candidate=candidate_outcome,
            )
        if _outcome_has_memory_limit(candidate_outcome):
            return _memory_limit_pair_result(
                str(request["request_id"]), candidate=candidate_outcome,
            )
        while recorded is not None and not _base_record_matches_candidate(
            recorded[1].receipt, candidate_outcome, runner.config,
        ):
            recorded = next(records, None)
        if recorded is not None:
            record_id, recorded_outcome = recorded
            verdict = matched_pair_verdict(recorded_outcome, candidate_outcome)
            # Generated node ids may be relative to pytest's rootdir. The
            # existing targeted rerun assumes pytest ran at the repo root.
            if not verdict["new_failure_node_ids"] or not (
                request.get("recheck") or base.cwd_relative
            ):
                verdict["base"]["recorded_request_id"] = record_id
                if verdict["new_failure_node_ids"]:
                    recheck_result = _recheck_recorded_base(
                        selected_request, runner, base, candidate_outcome, verdict,
                        record_id, deadline=admission_deadline,
                        explicit_pair_pin=explicit_pair_pin,
                    )
                    if recheck_result is not None:
                        return recheck_result
                if runner.config.admission_mode == "box" or resident_recovery:
                    verdict["remote_ticket_accepted"] = _arm_acceptance(
                        candidate_outcome,
                    )
                return verdict
        if request.get("_pair_base_record"):
            raise RemoteCIError(
                "recorded base recheck lost its matching candidate receipt"
            )
        if candidate_outcome.receipt is not None:
            measured_box = candidate_outcome.receipt.metadata.get("box_id")
            if isinstance(measured_box, str) and measured_box in runner.config.boxes:
                candidate_box = measured_box
                selected_request["box"] = measured_box
                box_was_pinned = True
        if candidate_box is None:
            candidate_outcome = None
    elif request.get("_pair_base_record"):
        raise RemoteCIError("recorded base recheck lost its source receipt")

    placement_exclusions: set[str] = set()

    def select_replacement(current_box: str | None) -> tuple[dict[str, Any] | None, Any]:
        if explicit_pair_pin:
            return None, None
        if current_box is None:
            return None, "the previous pair box is unknown"
        placement_exclusions.add(current_box)
        if allowed is not None and not (set(allowed) - placement_exclusions):
            return None, None
        spool_path = (
            Path(selected_request["_spool_path"])
            if selected_request.get("_spool_path") else None
        )
        _abandon_request_box(selected_request, spool_path, current_box)
        if time.monotonic() >= admission_deadline:
            return None, "pair queue wait expired"
        try:
            replacement = _pin_request_box(
                selected_request, runner,
                excluding=tuple(sorted(placement_exclusions)),
                deadline=admission_deadline,
            )
        except (NoCapacityAvailable, NoHealthyBox, HealthProbeUnknown) as exc:
            return None, exc
        replacement_box = replacement.get("box")
        if (not isinstance(replacement_box, str)
                or replacement_box in placement_exclusions):
            return None, "no different box is eligible for the pair"
        return replacement, None

    if (runner.config.admission_mode != "box" and not resident_recovery
            and admission_deadline <= time.monotonic()):
        return pair_not_placed(None, NoCapacityAvailable("timed out before placement"))

    pair_box = selected_request.get("box")
    if isinstance(pair_box, str) and pair_box not in runner.config.boxes:
        return pair_not_placed(
            pair_box,
            "no valid matched-pair box was selected",
        )

    while True:
        pair_box = selected_request.get("box")
        pair_box = pair_box if isinstance(pair_box, str) else None
        base, candidate = build_pair_specs(
            {**selected_request, "box": pair_box or base.box}, runner.config,
        )
        try:
            base_outcome = _run_arm_with_placement_retries(
                selected_request, runner, base, deadline=admission_deadline,
                pinned_at_entry=box_was_pinned,
                fixed_pair_box=pair_box is not None,
                explicit_pair_pin=explicit_pair_pin,
                excluding_boxes=tuple(sorted(placement_exclusions)),
            )
        except (NoCapacityAvailable, NoHealthyBox, HealthProbeUnknown) as exc:
            if (_pair_box_lost(exc) and not resident_recovery and pair_box is not None
                    and time.monotonic() < admission_deadline):
                replacement, placement_error = select_replacement(pair_box)
                if replacement is not None:
                    selected_request = replacement
                    candidate_outcome = None
                    candidate_box = None
                    continue
                exc = placement_error or exc
            return pair_not_placed(pair_box, exc)

        pair_box_value = _outcome_box_id(base_outcome)
        if not isinstance(pair_box_value, str):
            pair_box_value = selected_request.get("box")
        pair_box = pair_box_value if isinstance(pair_box_value, str) else base.box
        selected_request["box"] = pair_box
        base, candidate = build_pair_specs(
            {**selected_request, "box": pair_box or base.box}, runner.config,
        )
        if _pair_box_lost(base_outcome) and not resident_recovery:
            if pair_box is not None and time.monotonic() < admission_deadline:
                replacement, placement_error = select_replacement(pair_box)
                if replacement is not None:
                    selected_request = replacement
                    candidate_outcome = None
                    candidate_box = None
                    continue
                return pair_not_placed(pair_box, placement_error or base_outcome.error)
            return pair_not_placed(
                pair_box, base_outcome.error or "the selected box was lost",
            )
        if base_outcome.status in {"capacity", "expired"}:
            return pair_not_placed(pair_box, base_outcome.error)
        if _outcome_has_memory_limit(base_outcome):
            result = _memory_limit_pair_result(
                str(request["request_id"]), base=base_outcome,
            )
            if pair_box is not None:
                result["box_id"] = pair_box
            return result
        if base_outcome.status == "submitted":
            return _submitted_response(
                str(request["request_id"]), box_id=pair_box, base=base_outcome,
            )
        if base_outcome.status not in {"green", "red", "missing-output"}:
            result = {
                "schema": RESULT_SCHEMA, "request_id": request["request_id"],
                "status": "LOCAL_FALLBACK_REQUIRED",
                "fallback_reason": f"base-{base_outcome.status}",
                "base": base_outcome.to_dict(),
                **({"box_id": pair_box} if pair_box is not None else {}),
            }
            if runner.config.admission_mode == "box" or resident_recovery:
                result["remote_ticket_accepted"] = _arm_acceptance(base_outcome)
            error = _setup_failure_detail(base_outcome)
            result["error"] = error or (
                f"remote base arm ended with status {base_outcome.status}"
            )
            return result

        candidate = replace(candidate, box=str(pair_box or base.box))
        if candidate_outcome is None or candidate_box != pair_box:
            try:
                candidate_outcome = _run_arm_with_placement_retries(
                    selected_request, runner, candidate, deadline=admission_deadline,
                    pinned_at_entry=True, fixed_pair_box=True,
                    explicit_pair_pin=explicit_pair_pin,
                )
            except (NoCapacityAvailable, NoHealthyBox, HealthProbeUnknown) as exc:
                if (_pair_box_lost(exc) and not resident_recovery
                        and pair_box is not None
                        and time.monotonic() < admission_deadline):
                    replacement, placement_error = select_replacement(pair_box)
                    if replacement is not None:
                        selected_request = replacement
                        candidate_outcome = None
                        candidate_box = None
                        continue
                    exc = placement_error or exc
                return pair_not_placed(pair_box, exc)
        candidate_box = pair_box
        if _pair_box_lost(candidate_outcome) and not resident_recovery:
            if pair_box is not None and time.monotonic() < admission_deadline:
                replacement, placement_error = select_replacement(pair_box)
                if replacement is not None:
                    selected_request = replacement
                    candidate_outcome = None
                    candidate_box = None
                    continue
                return pair_not_placed(pair_box, placement_error or candidate_outcome.error)
            return pair_not_placed(
                pair_box, candidate_outcome.error or "the selected box was lost",
            )
        if candidate_outcome.status in {"capacity", "expired"}:
            return pair_not_placed(pair_box, candidate_outcome.error)
        break

    if _outcome_has_memory_limit(candidate_outcome):
        result = _memory_limit_pair_result(
            str(request["request_id"]), base=base_outcome,
            candidate=candidate_outcome,
        )
        if pair_box is not None:
            result["box_id"] = pair_box
        return result
    if candidate_outcome.status == "submitted":
        return _submitted_response(
            str(request["request_id"]), box_id=pair_box, base=base_outcome,
            candidate=candidate_outcome,
        )
    if candidate_outcome.status not in {"green", "red", "missing-output"}:
        result = {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": (
                "missing-output" if base_outcome.status == "missing-output"
                else f"candidate-{candidate_outcome.status}"
            ),
            "base": base_outcome.to_dict(),
            "candidate": candidate_outcome.to_dict(),
            **({"box_id": pair_box} if pair_box is not None else {}),
        }
        if runner.config.admission_mode == "box" or resident_recovery:
            result["remote_ticket_accepted"] = _arm_acceptance(
                base_outcome, candidate_outcome,
            )
        error = _setup_failure_detail(candidate_outcome)
        result["error"] = error or (
            f"remote candidate arm ended with status {candidate_outcome.status}"
        )
        return result

    if (base_outcome.status == "missing-output"
            or candidate_outcome.status == "missing-output"):
        result = {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": "missing-output",
            "base": base_outcome.to_dict(),
            "candidate": candidate_outcome.to_dict(),
            **({"box_id": pair_box} if pair_box is not None else {}),
            "error": "; ".join(
                outcome.error or "missing output"
                for outcome in (base_outcome, candidate_outcome)
                if outcome.status == "missing-output"
            ),
        }
        if runner.config.admission_mode == "box" or resident_recovery:
            result["remote_ticket_accepted"] = _arm_acceptance(
                base_outcome, candidate_outcome,
            )
        return result

    verdict = matched_pair_verdict(base_outcome, candidate_outcome)
    if pair_box is not None:
        verdict["box_id"] = pair_box
    if verdict.get("status") == "INVALID_EVIDENCE":
        verdict["error"] = verdict.get("invalid_evidence_reason")
    recheck_count = int(request.get("recheck", 0))
    if recheck_count and verdict["new_failure_node_ids"]:
        _publish_pair_recheck_count(request, runner, len(verdict["new_failure_node_ids"]))
        classifications: dict[str, dict[str, Any]] = {}
        absent_ids: list[str] = []
        for node_id in verdict["new_failure_node_ids"]:
            outcomes: dict[str, list[bool]] = {"base": [], "candidate": []}
            base_absent_count = 0
            for _ in range(recheck_count):
                for template in (base, candidate):
                    spec = (
                        replace(template, command=_command_for_node(
                            template, node_id, runner.config.selection,
                            repo_root=str(request["repo_root"]),
                        ), generated_node_id=node_id)
                        if template.command is not None
                        else replace(template, selection=(node_id,))
                    )
                    try:
                        outcome = _run_arm_with_placement_retries(
                            selected_request, runner, spec, deadline=admission_deadline,
                            fixed_pair_box=True,
                            explicit_pair_pin=explicit_pair_pin,
                        )
                    except (NoCapacityAvailable, NoHealthyBox, HealthProbeUnknown) as exc:
                        return pair_not_placed(pair_box, exc)
                    if _outcome_has_memory_limit(outcome):
                        result = _memory_limit_pair_result(
                            str(request["request_id"]), base=base_outcome,
                            candidate=candidate_outcome,
                        )
                        if pair_box is not None:
                            result["box_id"] = pair_box
                        result.update(
                            memory_limit=outcome.to_dict(), rechecks=classifications,
                        )
                        return result
                    if outcome.status not in {"green", "red"}:
                        result = {
                            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
                            "status": "ERROR",
                            "base": base_outcome.to_dict(),
                            "candidate": candidate_outcome.to_dict(),
                            "rechecks": classifications,
                            **({"box_id": pair_box} if pair_box is not None else {}),
                        }
                        if runner.config.admission_mode == "box" or resident_recovery:
                            result["remote_ticket_accepted"] = _arm_acceptance(
                                base_outcome, candidate_outcome,
                            )
                        result["error"] = (
                            _setup_failure_detail(outcome)
                            or f"remote {spec.arm} recheck ended with status {outcome.status}"
                        )
                        return result
                    receipt = outcome.receipt
                    is_absent_at_base = (
                        spec.arm == "base" and outcome.status == "red"
                        and outcome.returncode in {4, 5}
                        and receipt is not None and receipt.has_test_counts
                        and receipt.passed == 0
                        and receipt.failed == 0 and receipt.errors == 0
                    )
                    if is_absent_at_base:
                        base_absent_count += 1
                    outcomes[spec.arm].append(_arm_is_red(outcome))
            base_passes = all(not failed for failed in outcomes["base"])
            candidate_fails = all(outcomes["candidate"])
            base_fails = all(outcomes["base"])
            classification = (
                "absent-at-base" if base_absent_count == recheck_count
                else "regression" if base_passes and candidate_fails
                else "base-failing" if base_fails
                else "flake"
            )
            if classification == "absent-at-base":
                absent_ids.append(node_id)
            classifications[node_id] = {
                "classification": classification,
                "base_failed": sum(outcomes["base"]),
                "base_passed": recheck_count - sum(outcomes["base"]),
                "candidate_failed": sum(outcomes["candidate"]),
                "candidate_passed": recheck_count - sum(outcomes["candidate"]),
            }
        verdict["rechecks"] = classifications
        if absent_ids:
            verdict["absent_at_base_node_ids"] = sorted(absent_ids)
            verdict["new_failure_node_ids"] = sorted(
                set(verdict["new_failure_node_ids"]) - set(absent_ids)
            )
            candidate_receipt = candidate_outcome.receipt
            candidate_failures = (
                set(candidate_receipt.failing_node_ids)
                | set(candidate_receipt.collection_import_errors)
                if candidate_receipt is not None else set()
            )
            if (candidate_receipt is not None and candidate_receipt.has_test_counts
                    and candidate_failures
                    and candidate_failures.issubset(absent_ids)
                    and candidate_receipt.failed == len(candidate_failures)
                    and candidate_receipt.errors == 0
                    and not candidate_receipt.collection_import_errors):
                verdict["candidate_red"] = False
            base_receipt = base_outcome.receipt
            if (base_receipt is not None and base_receipt.has_test_counts
                    and base_outcome.returncode in {4, 5}
                    and base_receipt.failed == 0 and base_receipt.errors == 0
                    and not base_receipt.collection_import_errors):
                verdict["base_red"] = False
            verdict["status"] = (
                "RED" if verdict["base_red"] or verdict["candidate_red"] else "GREEN"
            )
    if runner.config.admission_mode == "box" or resident_recovery:
        verdict["remote_ticket_accepted"] = _arm_acceptance(
            base_outcome, candidate_outcome,
        )
    return verdict
def run_targeted(request: Mapping[str, Any], runner: RemoteRunner) -> dict[str, Any]:
    admission_deadline = _request_admission_deadline(request, runner)
    resident_recovery = _request_has_resident_ticket_checkpoint(request)
    if (runner.config.admission_mode != "box" and not resident_recovery
            and admission_deadline <= time.monotonic()):
        return {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "ERROR",
            "error": "remote request timed out waiting for Studio admission",
        }
    requested_box = request.get("box")
    box = (
        requested_box if isinstance(requested_box, str)
        and requested_box in runner.config.boxes
        else next(iter(runner.config.boxes))
    )
    spec = ArmSpec(
        arm="candidate",
        sha=str(request["candidate_sha"]),
        tip_sha=str(request["tip_sha"]),
        candidate_sha=str(request["candidate_sha"]),
        test_files=tuple(str(value) for value in request["test_files"]),
        selection=tuple(str(value) for value in request["selection"]),
        request_id=str(request["request_id"]),
        box=box,
        overlay=False,
        head_sha=str(request.get("head_sha", request["candidate_sha"])),
        snapshot_sha=str(request.get("snapshot_sha", request["candidate_sha"])),
        dirty=bool(request.get("dirty", False)),
        cwd_relative=str(request.get("cwd_relative", "")),
        caller_env=dict(request.get("caller_env", {})),
        bundle_path=Path(request["bundle_path"]) if request.get("bundle_path") else None,
        receipt_metadata=dict(request.get("receipt_metadata", {})),
        snapshot_root=Path(request["snapshot_root"]) if request.get("snapshot_root") else None,
        snapshot_ref=str(request["snapshot_ref"]) if request.get("snapshot_ref") else None,
        caller_identity=request.get("caller_identity"),
        spool_path=Path(request["_spool_path"]) if request.get("_spool_path") else None,
        box_set=tuple(request["box_set"]) if request.get("box_set") is not None else None,
        rsync_source=request.get("_rsync_source"),
    )
    outcome = _run_arm_with_placement_retries(request, runner, spec, deadline=admission_deadline)
    if outcome.status == "submitted":
        return _submitted_response(str(request["request_id"]), candidate=outcome)
    if outcome.status not in {"green", "red"}:
        result = {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": (
                "missing-output" if outcome.status == "missing-output"
                else f"candidate-{outcome.status}"
            ),
            "candidate": outcome.to_dict(),
        }
        if runner.config.admission_mode == "box" or resident_recovery:
            result["remote_ticket_accepted"] = outcome.remote_ticket_accepted
        error = _setup_failure_detail(outcome)
        result["error"] = error or f"remote candidate arm ended with status {outcome.status}"
        return result
    return {
        "schema": RESULT_SCHEMA,
        "status": "GREEN" if not _arm_is_red(outcome) else "RED",
        "candidate": outcome.to_dict(),
        "measured_hostnames": {"candidate": _outcome_hostname(outcome)},
    }


def run_remote_command(request: Mapping[str, Any], runner: RemoteRunner) -> dict[str, Any]:
    admission_deadline = _request_admission_deadline(request, runner)
    resident_recovery = _request_has_resident_ticket_checkpoint(request)
    if (runner.config.admission_mode != "box" and not resident_recovery
            and admission_deadline <= time.monotonic()):
        return {
            "schema": RESULT_SCHEMA,
            "request_id": request["request_id"],
            "status": "ERROR",
            "error": "remote request timed out waiting for Studio admission",
        }
    requested_box = request.get("box")
    box = (
        requested_box if isinstance(requested_box, str)
        and requested_box in runner.config.boxes
        else next(iter(runner.config.boxes))
    )
    spec = ArmSpec(
        arm="candidate",
        sha=str(request["candidate_sha"]),
        tip_sha=str(request["candidate_sha"]),
        candidate_sha=str(request["candidate_sha"]),
        test_files=(),
        selection=(),
        request_id=str(request["request_id"]),
        box=box,
        overlay=False,
        command=tuple(str(value) for value in request["command"]),
        command_id=str(request["command_id"]),
        default_branch_sha=request.get("_default_branch_sha"),
        route_reason=str(request.get("route_reason") or "heavy-command"),
        head_sha=str(request.get("head_sha", request["candidate_sha"])),
        snapshot_sha=str(request.get("snapshot_sha", request["candidate_sha"])),
        dirty=bool(request.get("dirty", False)),
        cwd_relative=str(request.get("cwd_relative", "")),
        caller_env=dict(request.get("caller_env", {})),
        bundle_path=Path(request["bundle_path"]) if request.get("bundle_path") else None,
        receipt_metadata=dict(request.get("receipt_metadata", {})),
        snapshot_root=Path(request["snapshot_root"]) if request.get("snapshot_root") else None,
        snapshot_ref=str(request["snapshot_ref"]) if request.get("snapshot_ref") else None,
        caller_identity=request.get("caller_identity"),
        spool_path=Path(request["_spool_path"]) if request.get("_spool_path") else None,
        box_set=tuple(request["box_set"]) if request.get("box_set") is not None else None,
        rsync_source=request.get("_rsync_source"),
    )
    outcome = _run_arm_with_placement_retries(request, runner, spec, deadline=admission_deadline)
    if outcome.status == "submitted":
        return _submitted_response(str(request["request_id"]), candidate=outcome)
    if outcome.status not in {"green", "red"}:
        result = {
            "schema": RESULT_SCHEMA, "request_id": request["request_id"],
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": (
                "missing-output" if outcome.status == "missing-output"
                else f"candidate-{outcome.status}"
            ),
            "candidate": outcome.to_dict(),
        }
        if runner.config.admission_mode == "box" or resident_recovery:
            result["remote_ticket_accepted"] = outcome.remote_ticket_accepted
        error = _setup_failure_detail(outcome)
        result["error"] = error or f"remote command ended with status {outcome.status}"
        return result
    return {
        "schema": RESULT_SCHEMA,
        "request_id": request["request_id"],
        "status": "GREEN" if not _arm_is_red(outcome) else "RED",
        "candidate": outcome.to_dict(),
        "measured_hostnames": {"candidate": _outcome_hostname(outcome)},
    }


def _atomic_write_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(json.dumps(value, indent=2, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _atomic_write_bytes(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent),
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)
        directory = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _daemon_request_for_disk(request: Mapping[str, Any]) -> dict[str, Any]:
    persisted = {
        key: item for key, item in request.items()
        if key not in {"_spool_path", "_admission_deadline", "_admission_started_at"}
    }
    if persisted.get("command") is not None and persisted.get("base_sha") is not None:
        derived_files = request.get("test_files")
        if derived_files == []:
            derived_files = request.get("derived_test_files", [])
        persisted["derived_test_files"] = list(derived_files)
        persisted["test_files"] = []
    return persisted


def _daemon_request_from_disk(request: Mapping[str, Any]) -> dict[str, Any]:
    restored = dict(request)
    if restored.get("base_sha") is not None:
        restored["base_sha"] = _validated_base_sha(restored.get("base_sha"))
    if restored.get("command") is not None and restored.get("base_sha") is not None:
        derived_files = restored.get("derived_test_files")
        if (not isinstance(derived_files, list)
                or any(not isinstance(path, str) for path in derived_files)):
            raise RemoteCIError("persisted command request has invalid derived test files")
        restored["test_files"] = list(derived_files)
    return restored


def _persist_daemon_request(path: Path | None, request: Mapping[str, Any]) -> None:
    if path is not None:
        _atomic_write_json(path, _daemon_request_for_disk(request))


def _request_box_pin(path: Path | None) -> str | None:
    if path is None:
        return None
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RemoteCIError(f"cannot read request placement before submission: {exc}") from exc
    if not isinstance(request, dict):
        raise RemoteCIError("request spool is not an object")
    box = request.get("box")
    return box if isinstance(box, str) else None


def _persist_request_box(path: Path | None, box: str) -> None:
    if path is None:
        return
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RemoteCIError(f"cannot persist request placement before submission: {exc}") from exc
    if not isinstance(request, dict):
        raise RemoteCIError("request spool is not an object")
    current = request.get("box")
    if current is not None and current != box:
        raise RemoteCIError(
            f"request placement is pinned to {current!r}; refusing submission on {box!r}"
        )
    if current is None:
        request["box"] = box
        try:
            _atomic_write_json(path, _daemon_request_for_disk(request))
        except OSError as exc:
            raise RemoteCIError(
                f"cannot persist request placement before submission: {exc}"
            ) from exc


def _clear_request_box(path: Path | None, expected_box: str) -> None:
    if path is None:
        return
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RemoteCIError(f"cannot clear request placement before retry: {exc}") from exc
    if not isinstance(request, dict):
        raise RemoteCIError("request spool is not an object")
    if request.get("box") == expected_box:
        del request["box"]
        try:
            _atomic_write_json(path, _daemon_request_for_disk(request))
        except OSError as exc:
            raise RemoteCIError(f"cannot clear request placement before retry: {exc}") from exc


def _abandon_request_box(
    request: MutableMapping[str, Any], path: Path | None, box: str,
) -> None:
    """Clear an abandoned placement pin in memory and in the queued request."""
    _clear_request_box(path, box)
    if request.get("box") == box:
        request["box"] = None


def _load_resident_arm(path: Path | None, arm: str) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        request = _daemon_request_from_disk(json.loads(path.read_text(encoding="utf-8")))
        resident = request.get("_resident") if isinstance(request, Mapping) else None
        arms = resident.get("arms") if isinstance(resident, Mapping) else None
        value = arms.get(arm) if isinstance(arms, Mapping) else None
        return dict(value) if isinstance(value, Mapping) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _save_resident_arm(
    path: Path | None, arm: str, value: Mapping[str, Any],
) -> None:
    if path is None:
        return
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RemoteCIError(f"resident request spool became unreadable: {exc}") from exc
    if not isinstance(request, dict):
        raise RemoteCIError("resident request spool is not an object")
    request = _daemon_request_from_disk(request)
    resident = request.setdefault("_resident", {})
    if not isinstance(resident, dict):
        raise RemoteCIError("resident request checkpoint is invalid")
    arms = resident.setdefault("arms", {})
    if not isinstance(arms, dict):
        raise RemoteCIError("resident arm checkpoints are invalid")
    arms[arm] = dict(value)
    _atomic_write_json(path, _daemon_request_for_disk(request))


def _request_resident_acceptance(path: Path) -> bool | None:
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
        resident = request.get("_resident") if isinstance(request, Mapping) else None
        arms = resident.get("arms") if isinstance(resident, Mapping) else None
        if not isinstance(arms, Mapping) or not arms:
            return None
        values = [value for value in arms.values() if isinstance(value, Mapping)]
        if any(value.get("phase") in {"accepted", "collecting"} for value in values):
            return True
        if any(
            value.get("phase") in {"preparing", "submitting"}
            or value.get("remote_ticket_accepted") is None
            for value in values
        ):
            return None
        if values and all(
            value.get("phase") == "failed"
            and value.get("remote_ticket_accepted") is False
            for value in values
        ):
            return False
        return None
    except (OSError, json.JSONDecodeError):
        return None


def _request_has_resident_ticket_checkpoint(request: Any) -> bool:
    resident = request.get("_resident") if isinstance(request, Mapping) else None
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    return isinstance(arms, Mapping) and any(
        isinstance(value, Mapping)
        and value.get("phase") in {"submitting", "accepted", "collecting"}
        for value in arms.values()
    )


def _resident_arm_accepted(request: Mapping[str, Any], arm: str) -> bool:
    resident = request.get("_resident")
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    state = arms.get(arm) if isinstance(arms, Mapping) else None
    return isinstance(state, Mapping) and state.get("phase") in {"accepted", "collecting"}


def submit_request(source: Path, config: DaemonConfig) -> Path:
    try:
        payload = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RemoteCIError(f"cannot read request {source}: {exc}") from exc
    if isinstance(payload, Mapping) and payload.get("box_set") is None:
        payload = dict(payload)
        payload["box_set"] = sorted(config.boxes)
    request = validate_request(payload, config)
    if request.get("command") is not None:
        override = config.runner.command_overrides.get(request["command_id"])
        if override and override.command is not None:
            request["_default_branch_sha"] = _default_branch_sha(Path(request["repo_root"]))
    request.setdefault("attempt_id", uuid.uuid4().hex)
    # A client-side hold works while the daemon still runs older deployed code.
    destination = config.queue_dir / f"{request['request_id']}.json"
    deadline = request.get("_admission_deadline")
    if not isinstance(deadline, (int, float)) or isinstance(deadline, bool):
        deadline = time.monotonic() + _request_admission_wait_seconds(request, config)
    waited_for_drain = False
    with _client_drain_hold(config):
        while True:
            with _drain_file_lock(config, exclusive=False, deadline=deadline) as wait_deadline:
                deadline = wait_deadline
                if _read_fresh_drain_flag(_drain_flag_path(config)) is None:
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    if destination.exists():
                        raise RemoteCIError(f"request already queued: {request['request_id']}")
                    descriptor, temporary = tempfile.mkstemp(
                        prefix=f".{destination.name}.", suffix=".tmp", dir=str(destination.parent)
                    )
                    try:
                        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                            persisted = json.dumps(
                                _daemon_request_for_disk(request), indent=2, sort_keys=True,
                            )
                            stream.write(persisted + "\n")
                            stream.flush()
                            os.fsync(stream.fileno())
                        os.replace(temporary, destination)
                        directory = os.open(str(destination.parent), os.O_RDONLY)
                        try:
                            os.fsync(directory)
                        finally:
                            os.close(directory)
                    finally:
                        Path(temporary).unlink(missing_ok=True)
                    if waited_for_drain:
                        print(
                            f"goalflight-remote-ci: drain cleared; request {request['request_id']} queued",
                            file=sys.stderr,
                        )
                    return destination
            _wait_for_client_drain(config, deadline=deadline)
            waited_for_drain = True


def _create_client_request_source(payload: Mapping[str, Any], config: DaemonConfig) -> Path:
    """Stage wrapper input only inside the granted request directory."""
    deadline = payload.get("_admission_deadline")
    if not isinstance(deadline, (int, float)) or isinstance(deadline, bool):
        deadline = time.monotonic() + _request_admission_wait_seconds(payload, config)
    waited_for_drain = False
    with _client_drain_hold(config):
        while True:
            with _drain_file_lock(config, exclusive=False, deadline=deadline) as wait_deadline:
                deadline = wait_deadline
                if _read_fresh_drain_flag(_drain_flag_path(config)) is None:
                    config.queue_dir.mkdir(parents=True, exist_ok=True)
                    descriptor, temporary = tempfile.mkstemp(
                        prefix=".request.", suffix=".tmp", dir=str(config.queue_dir),
                    )
                    try:
                        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                            stream.write(json.dumps(payload, sort_keys=True) + "\n")
                            stream.flush()
                            os.fsync(stream.fileno())
                        if waited_for_drain:
                            print(
                                "goalflight-remote-ci: drain cleared; request "
                                f"{payload.get('request_id', 'unknown')} queued",
                                file=sys.stderr,
                            )
                        return Path(temporary)
                    except BaseException:
                        Path(temporary).unlink(missing_ok=True)
                        raise
            _wait_for_client_drain(config, deadline=deadline)
            waited_for_drain = True


def _drain_flag_path(config: DaemonConfig) -> Path:
    return config.queue_dir.parent / "drain.json"


def _drain_lock_path(config: DaemonConfig) -> Path:
    return config.queue_dir / ".drain.lock"


def _drain_hold_dir(config: DaemonConfig) -> Path:
    return config.queue_dir


@contextlib.contextmanager
def _drain_file_lock(
    config: DaemonConfig, *, exclusive: bool, deadline: float | None = None,
    timeout_message: str = "drain wait expired before request publication",
):
    path = _drain_lock_path(config)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(str(path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        operation = (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB
        while True:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DrainWaitExpired(timeout_message)
            try:
                fcntl.flock(descriptor, operation)
                break
            except BlockingIOError:
                if deadline is None:
                    deadline = time.monotonic() + DRAIN_CLIENT_WAIT_TIMEOUT_SECONDS
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise DrainWaitExpired(timeout_message)
                time.sleep(min(DRAIN_LOCK_POLL_SECONDS, remaining))
        yield deadline
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


def _read_fresh_drain_flag(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {"unknown": True}
    if not isinstance(value, Mapping):
        return {"unknown": True}
    pid, token = value.get("set_by_pid"), value.get("start_token")
    if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 and isinstance(token, str) and token:
        if goalflight_compat.process_identity_matches(pid, token) is False:
            return None
    return dict(value)


def _drain_unavailable_boxes(config: DaemonConfig) -> set[str]:
    flag = _read_fresh_drain_flag(_drain_flag_path(config))
    if flag is None:
        return set()
    value = flag.get("transport_swap_boxes")
    if value is None:
        return set(config.boxes)
    if (not isinstance(value, list)
            or any(not isinstance(name, str) or name not in config.boxes for name in value)):
        return set(config.boxes)
    return set(value)


def _wait_for_client_drain(
    config: DaemonConfig, *, timeout: float | None = None,
    deadline: float | None = None,
    poll: float = DRAIN_SUBMIT_POLL_SECONDS,
    sleeper: Callable[[float], None] | None = None,
) -> None:
    timeout = DRAIN_CLIENT_WAIT_TIMEOUT_SECONDS if timeout is None else timeout
    sleeper = sleeper or time.sleep
    path = _drain_flag_path(config)
    deadline = time.monotonic() + timeout if deadline is None else deadline
    waiting = False
    while True:
        flag = _read_fresh_drain_flag(path)
        if flag is None:
            return
        if not waiting:
            print(
                "goalflight-remote-ci: waiting for project drain to finish",
                file=sys.stderr,
            )
            waiting = True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            print(
                "goalflight-remote-ci: drain wait expired; refusing remote publication",
                file=sys.stderr,
            )
            raise DrainWaitExpired("drain wait expired before request publication")
        sleeper(min(poll, remaining))


@contextlib.contextmanager
def _client_drain_hold(config: DaemonConfig):
    identity = goalflight_compat.process_start_identity(os.getpid())
    token = identity.get("start_token") if isinstance(identity, Mapping) else ""
    hold_path: Path | None = None
    if isinstance(token, str) and token:
        hold_path = _drain_hold_dir(config) / f".hold-{os.getpid()}-{uuid.uuid4().hex}"
    previous_handlers: dict[int, Any] = {}

    def terminate(signum: int, _frame: Any) -> None:
        if hold_path is not None:
            with contextlib.suppress(OSError):
                hold_path.unlink(missing_ok=True)
        raise SystemExit(128 + signum)

    try:
        if hold_path is not None:
            for name in ("SIGINT", "SIGTERM", "SIGHUP"):
                signum = getattr(signal, name, None)
                if signum is None:
                    continue
                try:
                    previous_handlers[signum] = signal.signal(signum, terminate)
                except (OSError, ValueError):
                    continue
            _atomic_write_json(hold_path, {"pid": os.getpid(), "start_token": token})
        yield
    finally:
        if hold_path is not None:
            hold_path.unlink(missing_ok=True)
        for signum, handler in previous_handlers.items():
            with contextlib.suppress(OSError, ValueError):
                signal.signal(signum, handler)


def _project_root(config: DaemonConfig) -> Path:
    return config.path.resolve().parent.parent


def _process_cwd(pid: int) -> Path | None:
    if sys.platform.startswith("linux"):
        try:
            return Path(os.readlink(f"/proc/{pid}/cwd")).resolve()
        except OSError:
            return None
    result = subprocess.run(
        ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
        capture_output=True, text=True, timeout=5, check=False,
    )
    if result.returncode not in (0, 1):
        raise OSError("lsof could not inspect process cwd")
    for line in result.stdout.splitlines():
        if line.startswith("n"):
            return Path(line[1:]).resolve()
    return None


def _held_client_pids(config: DaemonConfig) -> tuple[set[int], bool]:
    directory = _drain_hold_dir(config)
    try:
        paths = list(directory.glob(".hold-*"))
    except OSError:
        return set(), True
    pids: set[int] = set()
    unknown = False
    for path in paths:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            unknown = True
            continue
        pid = value.get("pid") if isinstance(value, Mapping) else None
        token = value.get("start_token") if isinstance(value, Mapping) else None
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
            unknown = True
            continue
        if not isinstance(token, str) or not token:
            unknown = True
            continue
        identity = goalflight_compat.process_identity_matches(pid, token)
        if identity is True:
            pids.add(pid)
        elif identity is None:
            unknown = True
    return pids, unknown


def _client_config_matches(config: DaemonConfig, argv: Sequence[str], cwd: Path) -> bool | None:
    candidate_path: Path | None = None
    for index, argument in enumerate(argv):
        if argument == "--config" and index + 1 < len(argv):
            candidate_path = Path(argv[index + 1])
            break
        if argument.startswith("--config="):
            candidate_path = Path(argument.split("=", 1)[1])
            break
    if candidate_path is not None:
        if not candidate_path.is_absolute():
            candidate_path = cwd / candidate_path
        try:
            candidate = load_config(candidate_path)
        except (OSError, RemoteCIError, ValueError):
            return None
        return candidate.repo == config.repo
    if cwd == _project_root(config) or cwd.is_relative_to(_project_root(config)):
        return True
    for parent in (cwd, *cwd.parents):
        candidate_path = parent / ".goal-flight" / "remote-ci.json"
        if candidate_path.is_file():
            try:
                candidate = load_config(candidate_path)
            except (OSError, RemoteCIError, ValueError):
                return None
            return candidate.repo == config.repo
    return False


def _remote_run_clients(config: DaemonConfig) -> tuple[list[int], bool]:
    try:
        result = subprocess.run(
            ["ps", "-axo", "pid=,stat=,comm="],
            capture_output=True, text=True, timeout=10, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return [], True
    if result.returncode != 0:
        return [], True
    held_pids, unknown = _held_client_pids(config)
    clients: list[int] = []
    for line in result.stdout.splitlines():
        fields = line.strip().split(None, 2)
        if len(fields) != 3:
            if line.strip():
                unknown = True
            continue
        try:
            pid = int(fields[0])
        except ValueError:
            unknown = True
            continue
        if not re.fullmatch(r"[A-Za-z][A-Za-z<>+=]*", fields[1]):
            if "python" in f"{fields[1]} {fields[2]}".casefold():
                unknown = True
            continue
        if fields[1].upper().startswith("Z"):
            continue
        if pid in held_pids:
            continue
        process_name = Path(fields[2]).name.casefold()
        if "python" not in process_name:
            continue
        argv = goalflight_compat.process_argv(pid)
        if argv == []:
            continue
        if argv is None:
            identity = goalflight_compat.process_start_identity(pid)
            start_token = identity.get("start_token") if isinstance(identity, Mapping) else None
            if isinstance(start_token, str) and start_token:
                still_same_process = goalflight_compat.process_identity_matches(
                    pid, start_token,
                )
                if still_same_process is not False:
                    unknown = True
            elif goalflight_compat.pid_alive(pid):
                unknown = True
            continue
        if len(argv) < 2 or not argv[1].endswith("/goalflight-remote-run"):
            continue
        try:
            cwd = _process_cwd(pid)
        except (OSError, subprocess.SubprocessError):
            unknown = True
            continue
        if cwd is None:
            unknown = True
            continue
        matches = _client_config_matches(config, argv, cwd)
        if matches is None:
            unknown = True
        elif matches:
            clients.append(pid)
    return clients, unknown


def _drain_lease_has_terminal_result(lease: Mapping[str, Any]) -> bool:
    result = lease.get("result")
    return (
        lease.get("holder_alive") is False
        and isinstance(result, Mapping)
        and isinstance(result.get("status"), str)
        and bool(result.get("status"))
    )


def in_flight_report(
    config: DaemonConfig, *, lease_config: DaemonConfig | None = None,
) -> dict[str, Any]:
    unknown = False
    requests: list[str] = []
    unplaced_client_identities: dict[int, str | None] = {}
    try:
        paths = sorted(
            path for path in config.queue_dir.iterdir()
            if (path.is_file() and not path.name.startswith(".")
                and path.name.endswith(".json") and not path.name.endswith(".local.json"))
        )
        for path in paths:
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                request = None
            if _request_blocks_restart_drain(config, path, request):
                requests.append(path.name)
                continue
            caller = request.get("caller_identity") if isinstance(request, Mapping) else None
            pid = caller.get("pid") if isinstance(caller, Mapping) else None
            token = caller.get("start_token") if isinstance(caller, Mapping) else None
            if (isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
                    and isinstance(token, str) and token):
                if pid in unplaced_client_identities \
                        and unplaced_client_identities[pid] != token:
                    unplaced_client_identities[pid] = None
                else:
                    unplaced_client_identities[pid] = token
    except OSError:
        unknown = True
    try:
        leases, failed_boxes = _remote_lease_census(lease_config or config)
    except Exception as exc:
        leases, failed_boxes = [], [("unknown", f"lease census failed ({exc})", False)]
    executing: list[dict[str, Any]] = []
    for lease in leases:
        if not isinstance(lease, Mapping):
            unknown = True
            continue
        repo = lease.get("repo")
        if isinstance(repo, str) and repo and repo != config.repo:
            continue
        if not isinstance(repo, str) or not repo:
            unknown = True
            continue
        state_value = lease.get("state")
        if not isinstance(state_value, str) or not state_value.strip():
            unknown = True
            continue
        if _drain_lease_has_terminal_result(lease):
            continue
        if state_value.casefold() != "released":
            executing.append(dict(lease))
    try:
        clients, process_unknown = _remote_run_clients(config)
    except Exception:
        clients, process_unknown = [], True
    deferred_clients: set[int] = set()
    for pid in clients:
        token = unplaced_client_identities.get(pid)
        if not isinstance(token, str):
            continue
        try:
            same_process = goalflight_compat.process_identity_matches(pid, token)
        except Exception:
            same_process = None
        if same_process is True:
            deferred_clients.add(pid)
        elif same_process is None:
            process_unknown = True
    clients = [pid for pid in clients if pid not in deferred_clients]
    blocking_boxes = []
    unresolved_boxes = []
    warnings = []
    unreachable_abandoned_requests = []
    for name, reason, unreachable in failed_boxes:
        if not unreachable:
            blocking_boxes.append({"box": name, "reason": reason})
            unresolved_boxes.append((name, reason))
            continue
        has_work, local_reason = _local_box_work(config, name)
        if has_work:
            blocking_boxes.append({
                "box": name, "reason": f"{reason}; {local_reason}",
            })
            unresolved_boxes.append((name, reason))
            request_ids = _unreachable_abandoned_requests(config, name)
            if request_ids:
                unreachable_abandoned_requests.append({
                    "box": name, "request_ids": request_ids,
                })
        else:
            accepted_ids = _unreachable_abandoned_requests(
                config, name, include_accepted=True,
            )
            if accepted_ids:
                warnings.append({
                    "box": name,
                    "reason": (
                        f"{reason}; operator accepted unreachable resident work for "
                        f"requests {json.dumps(accepted_ids)}"
                    ),
                })
            else:
                warnings.append({
                    "box": name,
                    "reason": f"{reason}; no local lease, ticket, or request for {config.repo}",
                })
    unknown = unknown or process_unknown or bool(unresolved_boxes)
    count = len(requests) + len(executing) + len(clients) + int(unknown)
    return {
        "count": count,
        "requests": requests,
        "executing_leases": executing,
        "clients": clients,
        "unknown": unknown,
        "blocking_boxes": blocking_boxes,
        "warnings": warnings,
        "unreachable_abandoned_requests": unreachable_abandoned_requests,
        "daemon_config_identity": _daemon_record(config).get("config_identity"),
    }


def _transport_swap_report(
    config: DaemonConfig, staged_config: DaemonConfig,
    changed_boxes: set[str],
) -> dict[str, Any]:
    """Census only boxes whose transport is changing, plus unplaced spool work."""
    blocking_boxes: dict[tuple[str, str], dict[str, str]] = {}
    blocking_leases: dict[tuple[str, str, str], dict[str, Any]] = {}
    unplaced_requests: list[str] = []
    unreachable_abandoned_requests: dict[str, set[str]] = {}

    def block_box(name: str, reason: str) -> None:
        blocking_boxes[(name, reason)] = {"box": name, "reason": reason}

    names = sorted(changed_boxes)
    live_boxes = {name: config.boxes[name] for name in names}
    staged_boxes = {name: staged_config.boxes[name] for name in names}

    def census(selected: DaemonConfig) -> None:
        try:
            leases, failed = _remote_lease_census(selected)
        except Exception as exc:
            for name in names:
                block_box(name, f"lease census failed ({exc})")
            return
        for name, reason, unreachable in failed:
            if name in changed_boxes:
                if unreachable:
                    request_ids = _unreachable_abandoned_requests(config, name)
                    if request_ids:
                        unreachable_abandoned_requests.setdefault(name, set()).update(
                            request_ids,
                        )
                    accepted_ids = _unreachable_abandoned_requests(
                        config, name, include_accepted=True,
                    )
                    if accepted_ids and not request_ids:
                        continue
                block_box(name, reason)
        for lease in leases:
            if not isinstance(lease, Mapping):
                for name in names:
                    block_box(name, "lease census returned an unreadable lease")
                continue
            box = lease.get("box")
            if box not in changed_boxes:
                if box is not None:
                    continue
                lease_boxes = names
            else:
                lease_boxes = [str(box)]
            repo = lease.get("repo")
            if isinstance(repo, str) and repo and repo != config.repo:
                continue
            for name in lease_boxes:
                if not isinstance(repo, str) or not repo:
                    block_box(name, "lease record has unknown project")
                    continue
                state = lease.get("state")
                if not isinstance(state, str) or not state.strip():
                    block_box(name, "lease record has unknown state")
                    continue
                if _drain_lease_has_terminal_result(lease):
                    continue
                if state.casefold() == "released":
                    continue
                lease_id = lease.get("lease_id")
                request_id = lease.get("request_id")
                detail = {
                    "box": name,
                    "lease_id": lease_id if isinstance(lease_id, str) else "unknown",
                    "request_id": request_id if isinstance(request_id, str) else "unknown",
                    "state": state,
                }
                blocking_leases[(name, detail["lease_id"], state)] = detail

    census(replace(config, boxes=live_boxes))
    census(replace(staged_config, boxes=staged_boxes))

    for name in names:
        has_work, reason = _local_box_work(config, name)
        if has_work:
            block_box(name, reason or f"local work names box {name}")

    try:
        paths = sorted(
            path for path in config.queue_dir.iterdir()
            if path.is_file() and path.name.endswith(".json")
            and not path.name.endswith(".local.json") and not path.name.startswith(".")
        )
    except FileNotFoundError:
        paths = []
    except OSError as exc:
        paths = []
        for name in names:
            block_box(name, f"spool records unreadable ({exc})")
    for path in paths:
        if not _request_blocks_drain(config, path):
            continue
        try:
            request = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            request = None
        box = request.get("box") if isinstance(request, Mapping) else None
        if not isinstance(box, str) or box not in config.boxes:
            unplaced_requests.append(path.name)
            for name in names:
                block_box(name, f"unplaced spool request {path.name} could be routed to box {name}")

    return {
        "count": len(blocking_boxes) + len(blocking_leases),
        "blocking_boxes": list(blocking_boxes.values()),
        "blocking_leases": list(blocking_leases.values()),
        "unplaced_requests": unplaced_requests,
        "unreachable_abandoned_requests": [
            {"box": name, "request_ids": sorted(request_ids)}
            for name, request_ids in sorted(unreachable_abandoned_requests.items())
        ],
        "daemon_config_identity": _daemon_record(config).get("config_identity"),
    }


def _verify_daemon_successor(
    config: DaemonConfig, prior_pid: int | None, *, deadline: float,
    sleeper: Callable[[float], None], expected_config_identity: ConfigIdentity | None = None,
) -> dict[str, Any]:
    successor: dict[str, Any] | None = None
    while (time.monotonic() + DRAIN_SUCCESSOR_STABILITY_SECONDS <= deadline):
        current = _daemon_record(config)
        pid = current.get("pid")
        start_token = current.get("start_token")
        if (isinstance(pid, int) and pid != prior_pid
                and current.get("status") == "running"
                and (expected_config_identity is None or current.get("config_identity") ==
                     expected_config_identity.__dict__)
                and isinstance(start_token, str) and start_token
                and goalflight_compat.process_identity_matches(pid, start_token) is True):
            successor = current
            break
        sleeper(min(1.0, max(0, deadline - time.monotonic())))
    if successor is None:
        raise RemoteCIError("restart did not publish a live running daemon before timeout")
    sleeper(DRAIN_SUCCESSOR_STABILITY_SECONDS)
    if time.monotonic() > deadline:
        raise RemoteCIError("successor verification timed out after restart")
    current = _daemon_record(config)
    if (current.get("pid") != successor.get("pid")
            or current.get("start_token") != successor.get("start_token")
            or current.get("status") != "running"
            or (expected_config_identity is not None and current.get("config_identity") !=
                expected_config_identity.__dict__)
            or goalflight_compat.process_identity_matches(
                successor["pid"], successor["start_token"],
            ) is not True):
        raise RemoteCIError("new daemon did not remain live and running")
    return dict(successor)


def _hold_drain_flag_until_deadline(
    flag_path: Path, nonce: str, deadline: float,
    sleeper: Callable[[float], None],
) -> None:
    while time.monotonic() < deadline:
        try:
            current = json.loads(flag_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return
        if not isinstance(current, Mapping) or current.get("nonce") != nonce:
            return
        refreshed = dict(current)
        refreshed["heartbeat_at"] = _utc_now()
        _atomic_write_json(flag_path, refreshed)
        sleeper(min(DRAIN_CHECK_INTERVAL_SECONDS, deadline - time.monotonic()))


def drain_remote_ci(
    config: DaemonConfig, *, restart: bool = False,
    timeout: float = DAEMON_DRAIN_TIMEOUT_SECONDS,
    runner: Callable[..., Any] | None = None,
    sleeper: Callable[[float], None] | None = None,
    swap_config: str | os.PathLike[str] | None = None,
    abandon_unreachable: bool = False,
) -> None:
    staged_config = None
    changed_boxes: set[str] = set()
    if swap_config is not None:
        staged_config = load_config(Path(swap_config).expanduser().resolve())
        if staged_config.repo != config.repo:
            raise RemoteCIError("staged config names a different repo")
        if set(staged_config.boxes) != set(config.boxes):
            raise RemoteCIError("staged config names a different set of boxes")
        transport_fields = {"host", "remote_exec", "env", "expected_hostname"}
        for field_name in config.__dataclass_fields__:
            if field_name in {"path", "config_identity", "config_without_rsync", "boxes"}:
                continue
            if getattr(staged_config, field_name) != getattr(config, field_name):
                raise RemoteCIError(f"staged config changes non-transport field {field_name}")
        for name in config.boxes:
            live_fields = config.boxes[name].__dict__
            staged_fields = staged_config.boxes[name].__dict__
            if any(live_fields[field] != staged_fields[field]
                   for field in live_fields if field not in transport_fields):
                raise RemoteCIError(f"staged config changes non-transport fields for box {name}")
            if any(live_fields[field] != staged_fields[field]
                   for field in transport_fields):
                changed_boxes.add(name)
    lease_config = replace(config, boxes=staged_config.boxes) if staged_config else config

    def current_report() -> dict[str, Any]:
        if staged_config and changed_boxes:
            return _transport_swap_report(config, staged_config, changed_boxes)
        if staged_config:
            return in_flight_report(config, lease_config=lease_config)
        return in_flight_report(config)

    runner = runner or subprocess.run
    sleeper = sleeper or time.sleep
    deadline = time.monotonic() + timeout
    flag_path = _drain_flag_path(config)
    flag_path.parent.mkdir(parents=True, exist_ok=True)
    identity = goalflight_compat.process_start_identity(os.getpid())
    token = identity.get("start_token") if isinstance(identity, Mapping) else None
    if not isinstance(token, str) or not token:
        raise RemoteCIError("cannot start drain without a process start token")
    nonce = uuid.uuid4().hex
    flag = {
        "set_at": _utc_now(), "heartbeat_at": _utc_now(),
        "set_by_pid": os.getpid(), "start_token": token,
        "nonce": nonce,
        # Clients honor this absolute bound even while this drainer is live.
        "deadline_at": _datetime.datetime.fromtimestamp(
            time.time() + max(0.0, deadline - time.monotonic()),
            _datetime.timezone.utc,
        ).isoformat(),
    }
    if changed_boxes:
        flag["transport_swap_boxes"] = sorted(changed_boxes)
    with _drain_file_lock(
        config, exclusive=True, deadline=deadline,
        timeout_message="drain timed out waiting for drain lock; latest blocking boxes: []",
    ):
        current = _read_fresh_drain_flag(flag_path)
        if current is not None:
            raise RemoteCIError("another live drainer already holds the drain flag")
        flag_path.unlink(missing_ok=True)
        descriptor = os.open(str(flag_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump(flag, stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
        except BaseException:
            flag_path.unlink(missing_ok=True)
            raise
        # Holding the exclusive lock while publishing the flag waits out every
        # publisher already past its shared check; later publishers see the hold.
    last_report: dict[str, Any] = {"blocking_boxes": []}
    last_visibility = float("-inf")
    previous_handlers: dict[int, Any] = {}

    def terminate(signum: int, _frame: Any) -> None:
        raise SystemExit(128 + signum)

    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            previous_handlers[signum] = signal.signal(signum, terminate)
        except ValueError:  # signal handlers can only be installed on the main thread
            pass

    def timeout_detail(message: str) -> str:
        blockers = last_report.get("blocking_boxes", [])
        leases = last_report.get("blocking_leases")
        if not isinstance(leases, list):
            leases = [
                {
                    key: lease.get(key)
                    for key in ("box", "lease_id", "request_id", "state")
                    if key in lease
                }
                for lease in last_report.get("executing_leases", [])
                if isinstance(lease, Mapping)
            ]
        requests = last_report.get("unplaced_requests", last_report.get("requests", []))
        return (
            f"{message}; latest blocking boxes: {json.dumps(blockers, sort_keys=True)}; "
            f"latest blocking leases: {json.dumps(leases, sort_keys=True)}; "
            f"latest blocking requests: {json.dumps(requests, sort_keys=True)}; "
            "daemon config identity: "
            f"{json.dumps(last_report.get('daemon_config_identity'), sort_keys=True)}"
        )

    heartbeat_stop = threading.Event()
    heartbeat_thread = threading.Thread(
        target=_drain_heartbeat_loop,
        args=(config, nonce, heartbeat_stop),
        name="remote-ci-drain-heartbeat",
        daemon=True,
    )
    try:
        if DRAIN_CHECK_INTERVAL_SECONDS > 0:
            heartbeat_thread.start()
        old_pid = _daemon_pid(config)
        while True:
            empty_checks = 0
            while empty_checks < 2:
                if time.monotonic() >= deadline:
                    raise RemoteCIError(timeout_detail(
                        f"drain timed out after {timeout:g}s while requests remained in flight"
                    ))
                _refresh_drain_heartbeat(
                    config, nonce, deadline=deadline,
                    timeout_message=timeout_detail("drain timed out waiting to refresh drain flag"),
                )
                report = current_report()
                unreachable_requests = report.get("unreachable_abandoned_requests", [])
                if isinstance(unreachable_requests, list) and unreachable_requests:
                    if not abandon_unreachable:
                        details = "; ".join(
                            f"box {item.get('box')}: request ids "
                            f"{', '.join(item.get('request_ids', []))}"
                            for item in unreachable_requests
                            if isinstance(item, Mapping)
                            and isinstance(item.get("box"), str)
                            and isinstance(item.get("request_ids"), list)
                        )
                        raise RemoteCIError(
                            "drain refused because requests with possible work are on "
                            f"unreachable boxes ({details}); rerun with "
                            "--abandon-unreachable to accept the risk"
                        )
                    accepted_boxes: dict[str, set[str]] = {}
                    for item in unreachable_requests:
                        if not isinstance(item, Mapping):
                            continue
                        box = item.get("box")
                        request_ids = item.get("request_ids")
                        if not isinstance(box, str) or not isinstance(request_ids, list):
                            continue
                        for request_id in request_ids:
                            if isinstance(request_id, str):
                                accepted_boxes.setdefault(request_id, set()).add(box)
                    for request_id, boxes in accepted_boxes.items():
                        request_path = config.queue_dir / f"{request_id}.json"
                        if request_path.is_file():
                            _accept_unreachable_abandonment(
                                config, request_path, sorted(boxes),
                            )
                    report = current_report()
                last_report = report
                now = time.monotonic()
                if now >= deadline:
                    raise RemoteCIError(timeout_detail(
                        f"drain timed out after {timeout:g}s while requests remained in flight"
                    ))
                if now - last_visibility >= DRAIN_CHECK_INTERVAL_SECONDS:
                    held_pids, _unknown_holds = _held_client_pids(config)
                    print(
                        "goalflight-remote-ci: drain holding "
                        f"{len(held_pids)} submitter(s); "
                        f"in-flight report: {json.dumps(_redact_secrets(report), sort_keys=True)}",
                        file=sys.stderr,
                    )
                    last_visibility = now
                empty_checks = empty_checks + 1 if report["count"] == 0 else 0
                if empty_checks == 2:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RemoteCIError(timeout_detail("drain timed out while requests remained in flight"))
                sleeper(min(DRAIN_CHECK_INTERVAL_SECONDS, remaining))
            if not restart:
                break

            retry_wait = False
            rollback_failure: tuple[BaseException, BaseException] | None = None
            with _drain_file_lock(
                config, exclusive=True, deadline=deadline,
                timeout_message=timeout_detail("drain timed out waiting for restart lock"),
            ):
                current_flag = _read_fresh_drain_flag(flag_path)
                if not isinstance(current_flag, Mapping) or current_flag.get("nonce") != nonce:
                    raise RemoteCIError("drain flag ownership changed before daemon restart")
                if time.monotonic() >= deadline:
                    raise RemoteCIError(timeout_detail("drain timed out before daemon restart"))
                # Keep the exclusive lock from this final census through
                # kickstart and successor verification: no resumed submitter
                # can publish into the gap after a sleep or suspend.
                final_report = current_report()
                last_report = final_report
                if time.monotonic() >= deadline:
                    raise RemoteCIError(timeout_detail("drain timed out before daemon restart"))
                if final_report["count"] != 0:
                    retry_wait = True
                else:
                    # This final census assumes the running daemon has the
                    # admission fence from fbbcf0ab; pre-fence daemons could
                    # start placement after this count. All deployed daemons
                    # include that fence; pre-fence compatibility is unsupported.
                    remaining = deadline - time.monotonic()
                    required_restart_budget = (
                        DRAIN_KICKSTART_TIMEOUT_SECONDS
                        + DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS
                    )
                    if remaining < required_restart_budget:
                        raise RemoteCIError(
                            timeout_detail("not enough time remained to reserve kickstart and successor verification")
                        )
                    _clear_never_started_request_box_pins(config)
                    backup: Path | None = None
                    if swap_config is not None:
                        staged = staged_config.path
                        live = config.path
                        backup = live.with_name(live.name + ".bak-" + _datetime.datetime.now(
                            _datetime.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ"))
                        os.replace(live, backup)
                        try:
                            os.replace(staged, live)
                        except BaseException:
                            os.replace(backup, live)
                            backup = None
                            raise
                    label = f"gui/{os.getuid()}/com.goalflight.remote-ci.{config.repo}"
                    # Keep the restart bounded too: callers hold LOCK_EX across
                    # kickstart, so the subprocess timeout bounds their wait.
                    try:
                        runner(
                            ["launchctl", "kickstart", "-k", label],
                            check=True, timeout=DRAIN_KICKSTART_TIMEOUT_SECONDS,
                        )
                        _verify_daemon_successor(
                            config, old_pid,
                            deadline=time.monotonic() + DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS,
                            sleeper=sleeper,
                            expected_config_identity=(staged_config.config_identity
                                                      if staged_config else None),
                        )
                    except BaseException as restart_error:
                        if isinstance(restart_error, SystemExit):
                            if backup is not None:
                                os.replace(backup, live)
                                backup = None
                            raise
                        if (isinstance(restart_error, subprocess.TimeoutExpired)
                                or (isinstance(restart_error, RemoteCIError)
                                    and "timeout" in str(restart_error).casefold())):
                            if backup is not None or isinstance(restart_error, RemoteCIError):
                                restart_error = RemoteCIError(timeout_detail(str(restart_error)))
                        if backup is not None:
                            os.replace(backup, live)
                            backup = None
                            try:
                                running = _daemon_record(config)
                                restored_identity = config.config_identity
                                running_pid = running.get("pid")
                                running_token = running.get("start_token")
                                restored_runtime_live = (
                                    isinstance(running_pid, int) and not isinstance(running_pid, bool)
                                    and running_pid > 0
                                    and isinstance(running_token, str) and running_token
                                    and running.get("status") == "running"
                                    and running.get("config_identity") == restored_identity.__dict__
                                    and goalflight_compat.process_identity_matches(
                                        running_pid, running_token,
                                    ) is True
                                )
                                if restored_runtime_live:
                                    sleeper(DRAIN_SUCCESSOR_STABILITY_SECONDS)
                                    stable = _daemon_record(config)
                                    restored_runtime_live = (
                                        stable.get("pid") == running_pid
                                        and stable.get("start_token") == running_token
                                        and stable.get("status") == "running"
                                        and stable.get("config_identity") == restored_identity.__dict__
                                        and goalflight_compat.process_identity_matches(
                                            running_pid, running_token,
                                        ) is True
                                    )
                                if not restored_runtime_live:
                                    rollback_pid = _daemon_pid(config)
                                    runner(
                                        ["launchctl", "kickstart", "-k", label],
                                        check=True, timeout=DRAIN_KICKSTART_TIMEOUT_SECONDS,
                                    )
                                    _verify_daemon_successor(
                                        config, rollback_pid,
                                        deadline=min(
                                            deadline,
                                            time.monotonic() + DRAIN_SUCCESSOR_VERIFICATION_BUDGET_SECONDS,
                                        ),
                                        sleeper=sleeper,
                                        expected_config_identity=restored_identity,
                                    )
                            except BaseException as rollback_error:
                                if (isinstance(rollback_error, subprocess.TimeoutExpired)
                                        or (isinstance(rollback_error, RemoteCIError)
                                            and "timeout" in str(rollback_error).casefold())):
                                    rollback_error = RemoteCIError(timeout_detail(str(rollback_error)))
                                rollback_failure = (restart_error, rollback_error)
                        if rollback_failure is None:
                            raise restart_error
            if rollback_failure is not None:
                restart_error, rollback_error = rollback_failure
                _hold_drain_flag_until_deadline(
                    flag_path, nonce, deadline, sleeper,
                )
                raise RemoteCIError(
                    f"restart failed ({restart_error}); config was restored, "
                    f"but rollback reconciliation failed ({rollback_error})"
                ) from rollback_error
            if not retry_wait:
                break
    finally:
        try:
            if heartbeat_thread.ident is not None:
                heartbeat_stop.set()
                heartbeat_thread.join()
            with _drain_file_lock(
                config, exclusive=True,
                deadline=time.monotonic() + DRAIN_CLEANUP_LOCK_TIMEOUT_SECONDS,
                timeout_message=timeout_detail("drain timed out waiting to clear owned drain flag"),
            ):
                try:
                    current = json.loads(flag_path.read_text(encoding="utf-8"))
                except (OSError, UnicodeError, json.JSONDecodeError):
                    current = None
                if isinstance(current, Mapping) and current.get("nonce") == nonce:
                    flag_path.unlink(missing_ok=True)
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)


def _refresh_drain_heartbeat(
    config: DaemonConfig, nonce: str, *, deadline: float,
    timeout_message: str = "drain timed out waiting to refresh drain flag",
) -> None:
    path = _drain_flag_path(config)
    with _drain_file_lock(
        config, exclusive=True, deadline=deadline,
        timeout_message=timeout_message,
    ):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise RemoteCIError(f"drain flag became unreadable: {exc}") from exc
        if not isinstance(value, Mapping) or value.get("nonce") != nonce:
            raise RemoteCIError("drain flag ownership changed while waiting")
        refreshed = dict(value)
        refreshed["heartbeat_at"] = _utc_now()
        _atomic_write_json(path, refreshed)


def _drain_heartbeat_loop(
    config: DaemonConfig, nonce: str, stop_event: threading.Event,
) -> None:
    # This heartbeat says the drain process is alive, not that its census is
    # progressing; clients need to preserve queued requests while a live drain
    # finishes slow health/list calls.
    interval = DRAIN_CHECK_INTERVAL_SECONDS
    if interval <= 0:
        return
    while not stop_event.wait(interval):
        if stop_event.is_set():
            return
        try:
            _refresh_drain_heartbeat(
                config, nonce,
                deadline=time.monotonic() + interval,
                timeout_message="drain heartbeat refresh timed out",
            )
        except RemoteCIError as exc:
            if "ownership changed" in str(exc):
                return
            if "drain heartbeat refresh timed out" in str(exc):
                continue
            return
        except OSError:
            return


def _daemon_pid(config: DaemonConfig) -> int | None:
    pid = _daemon_record(config).get("pid")
    return pid if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 else None


def _daemon_record(config: DaemonConfig) -> dict[str, Any]:
    candidates = [config.pid_file, config.state_dir / "daemon.status.json"]
    record: dict[str, Any] = {}
    for path in candidates:
        if path is None:
            continue
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if isinstance(value, Mapping):
            record.update(value)
    return record


def _daemon_config_identity_mismatch(
    config: DaemonConfig,
) -> tuple[ConfigIdentity, Mapping[str, Any]] | None:
    file_identity = _read_config_identity(config.path)
    daemon_identity = _daemon_record(config).get("config_identity")
    if (not isinstance(daemon_identity, Mapping)
            or file_identity.__dict__ == daemon_identity):
        return None
    return file_identity, daemon_identity


def _wait_for_daemon_config_identity(
    config: DaemonConfig, *, timeout_seconds: float,
    sleeper: Callable[[float], None] | None = None,
    on_mismatch: Callable[[ConfigIdentity, Any], None],
) -> bool:
    with _client_drain_hold(config):
        deadline = time.monotonic() + timeout_seconds
        reported = False
        while True:
            mismatch = _daemon_config_identity_mismatch(config)
            if mismatch is None:
                return True
            file_identity, daemon_identity = mismatch
            if not reported:
                on_mismatch(file_identity, daemon_identity)
                reported = True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            (sleeper or time.sleep)(min(max(0.05, config.poll_seconds), 0.2, remaining))


def _request_cancel_path(config: DaemonConfig, request_id: str) -> Path:
    return config.queue_dir / f".{request_id}.cancel"


def _request_abandon_path(config: DaemonConfig, request_id: str) -> Path:
    return config.queue_dir / f".{request_id}.abandon"


def _mark_request_cancelled(config: DaemonConfig, request_id: str, reason: str) -> None:
    _atomic_write_json(_request_cancel_path(config, request_id), {
        "request_id": request_id, "reason": reason, "cancelled_at": _utc_now(),
    })


def _request_abandonment(
    config: DaemonConfig, request_path: Path,
    request: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    if request is None:
        try:
            loaded = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return None
        if not isinstance(loaded, Mapping):
            return None
        request = loaded
    try:
        marker = json.loads(
            _request_abandon_path(config, request_path.stem).read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    if (not isinstance(marker, Mapping)
            or marker.get("request_id") != request_path.stem
            or marker.get("status") != "ABANDONED"):
        return None
    request_attempt = request.get("attempt_id")
    marker_attempt = marker.get("attempt_id")
    if request_attempt is not None and marker_attempt is not None:
        if request_attempt != marker_attempt:
            return None
    return dict(marker)


def _request_is_abandoned(
    config: DaemonConfig, request_path: Path,
    request: Mapping[str, Any] | None = None,
) -> bool:
    return _request_abandonment(config, request_path, request) is not None


def _mark_request_abandoned(
    config: DaemonConfig, request_path: Path, reason: str,
) -> None:
    _publish_request_result(config, request_path, abandon_reason=reason)


def _publish_request_result(
    config: DaemonConfig, request_path: Path,
    result: Mapping[str, Any] | None = None, *,
    abandon_reason: str | None = None,
    cancel_confirmed_box: str | None = None,
    operator_risk_boxes: Sequence[str] = (),
    deadline: float | None = None,
) -> bool:
    """Publish request state under the lock shared with client abandonment."""
    request_id = request_path.stem
    with _drain_file_lock(config, exclusive=True, deadline=deadline):
        try:
            loaded = json.loads(request_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            loaded = None
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            if abandon_reason is not None:
                raise RemoteCIError(f"cannot read request before abandonment: {exc}") from exc
            return False
        if (loaded is None
                and _request_abandon_path(config, request_id).exists()):
            return False
        if (loaded is not None and isinstance(loaded, Mapping)
                and loaded.get("request_id") != request_id):
            if abandon_reason is not None:
                raise RemoteCIError("cannot abandon a malformed or mismatched request")
            if _request_abandon_path(config, request_id).exists():
                return False
            loaded = None
        if loaded is not None and not isinstance(loaded, Mapping):
            if abandon_reason is not None:
                raise RemoteCIError("cannot abandon a malformed or mismatched request")
            if _request_abandon_path(config, request_id).exists():
                return False
            loaded = None
        request = loaded if isinstance(loaded, Mapping) else None
        if request is not None:
            request = _ensure_request_attempt_id(request_path, request)
            attempt_id = request["attempt_id"]
            abandonment = _request_abandonment(config, request_path, request)
        else:
            attempt_id = (
                result.get("attempt_id")
                if isinstance(result, Mapping)
                and isinstance(result.get("attempt_id"), str)
                else uuid.uuid4().hex
            )
            abandonment = None

        first_abandonment = False
        if abandon_reason is not None:
            if request is None:
                if result is None:
                    raise RemoteCIError("cannot abandon a request that is no longer in the spool")
                # The daemon already consumed this row, so there is nothing left
                # to cancel. Persist the terminal result below without marking
                # the running request abandoned.
            else:
                if abandonment is None:
                    abandonment = {
                        "schema": "goalflight.remote-ci.abandon.v1",
                        "request_id": request_id,
                        "status": "ABANDONED",
                        "reason": abandon_reason,
                        "abandoned_at": _utc_now(),
                        "attempt_id": attempt_id,
                    }
                    first_abandonment = True
                _atomic_write_json(_request_cancel_path(config, request_id), {
                    "request_id": request_id,
                    "attempt_id": attempt_id,
                    "reason": abandon_reason,
                    "cancelled_at": _utc_now(),
                })
                _atomic_write_json(_request_abandon_path(config, request_id), abandonment)

        if operator_risk_boxes:
            if request is None:
                raise RemoteCIError("cannot accept unreachable-box risk without a queued request")
            if abandonment is None:
                abandonment = {
                    "schema": "goalflight.remote-ci.abandon.v1",
                    "request_id": request_id,
                    "status": "ABANDONED",
                    "reason": "unreachable-box-operator-acceptance",
                    "abandoned_at": _utc_now(),
                    "attempt_id": attempt_id,
                }
                first_abandonment = True
            prior = abandonment.get("operator_risk_acceptance")
            prior_boxes = (
                prior.get("boxes", [])
                if isinstance(prior, Mapping) and isinstance(prior.get("boxes"), list)
                else []
            )
            abandonment["operator_risk_acceptance"] = {
                "who": getpass.getuser(),
                "when": _utc_now(),
                "boxes": sorted({
                    box for box in (*prior_boxes, *operator_risk_boxes)
                    if isinstance(box, str) and box
                }),
            }
            _atomic_write_json(_request_cancel_path(config, request_id), {
                "request_id": request_id,
                "attempt_id": attempt_id,
                "reason": abandonment["reason"],
                "cancelled_at": _utc_now(),
            })
            _atomic_write_json(_request_abandon_path(config, request_id), abandonment)

        if cancel_confirmed_box is not None:
            if not isinstance(abandonment, Mapping):
                return False
            confirmed = abandonment.get("cancel_confirmed_boxes")
            confirmed_boxes = {
                value for value in confirmed if isinstance(value, str)
            } if isinstance(confirmed, list) else set()
            confirmed_boxes.add(cancel_confirmed_box)
            abandonment["cancel_confirmed_boxes"] = sorted(confirmed_boxes)
            _atomic_write_json(_request_abandon_path(config, request_id), abandonment)

        if result is None:
            return False
        if abandonment is not None and not first_abandonment:
            if abandon_reason is None:
                return False
            try:
                current = json.loads(
                    (config.result_dir / f"{request_id}.json").read_text(encoding="utf-8")
                )
            except (OSError, UnicodeError, json.JSONDecodeError):
                current = None
            if (isinstance(current, Mapping)
                    and current.get("status") == "REMOTE_UNAVAILABLE"
                    and request is not None
                    and _request_result_matches(config, request_path, request, current)):
                _remove_request_spool_bundles(config, request_id)
                return True
        published = dict(result)
        published["request_id"] = request_id
        published["attempt_id"] = attempt_id
        _atomic_write_json(config.result_dir / f"{request_id}.json", published)
        if str(published.get("status", "")).upper() in _FINAL_REQUEST_RESULT_STATUSES:
            _remove_request_spool_bundles(config, request_id)
        return True


def _accept_unreachable_abandonment(
    config: DaemonConfig, request_path: Path, boxes: Sequence[str],
) -> None:
    _publish_request_result(
        config, request_path,
        abandon_reason="unreachable-box-operator-acceptance",
        operator_risk_boxes=boxes,
    )


def _request_unconfirmed_resident_boxes(
    request: Mapping[str, Any],
) -> set[str]:
    resident = request.get("_resident")
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    if not isinstance(arms, Mapping):
        return set()
    boxes: set[str] = set()
    request_box = request.get("box")
    for arm in arms.values():
        if (not isinstance(arm, Mapping)
                or arm.get("phase") not in {"submitting", "accepted", "collecting"}
                or arm.get("cancel_acknowledged") is True):
            continue
        box = arm.get("box") or request_box
        if isinstance(box, str) and box:
            boxes.add(box)
    return boxes


def _request_has_unconfirmed_resident_ticket(request: Mapping[str, Any]) -> bool:
    resident = request.get("_resident")
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    return isinstance(arms, Mapping) and any(
        isinstance(arm, Mapping)
        and arm.get("phase") in {"submitting", "accepted", "collecting"}
        and arm.get("cancel_acknowledged") is not True
        for arm in arms.values()
    )


def _request_unconfirmed_abandoned_boxes(
    request: Mapping[str, Any], abandonment: Mapping[str, Any],
) -> set[str]:
    confirmed = abandonment.get("cancel_confirmed_boxes")
    confirmed_boxes = {
        item for item in confirmed if isinstance(item, str)
    } if isinstance(confirmed, list) else set()
    if _request_has_resident_ticket_checkpoint(request):
        possible = _request_unconfirmed_resident_boxes(request)
    else:
        box = request.get("box")
        possible = {box} if isinstance(box, str) and box else set()
    return possible - confirmed_boxes


def _unreachable_abandoned_requests(
    config: DaemonConfig, box: str, *, include_accepted: bool = False,
) -> list[str]:
    request_ids: list[str] = []
    try:
        paths = sorted(
            path for path in config.queue_dir.iterdir()
            if path.is_file() and path.name.endswith(".json")
            and not path.name.endswith(".local.json") and not path.name.startswith(".")
        )
    except OSError:
        return request_ids
    for path in paths:
        try:
            request = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            continue
        if not isinstance(request, Mapping):
            continue
        abandonment = _request_abandonment(config, path, request)
        risk = abandonment.get("operator_risk_acceptance") if abandonment else None
        accepted_boxes = (
            {item for item in risk["boxes"] if isinstance(item, str)}
            if isinstance(risk, Mapping)
            and isinstance(risk.get("who"), str)
            and isinstance(risk.get("boxes"), list)
            else set()
        )
        possible_boxes = (
            _request_unconfirmed_abandoned_boxes(request, abandonment)
            if abandonment is not None else (
                {request["box"]}
                if isinstance(request.get("box"), str) and request.get("box")
                else _request_unconfirmed_resident_boxes(request)
            )
        )
        if (box in possible_boxes
                and (include_accepted or box not in accepted_boxes)):
            request_ids.append(path.stem)
    return request_ids


def _request_blocks_drain(
    config: DaemonConfig, request_path: Path,
    request: Mapping[str, Any] | None = None,
) -> bool:
    abandonment = _request_abandonment(config, request_path, request)
    if abandonment is None:
        return True
    if request is None:
        try:
            loaded = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return True
        if not isinstance(loaded, Mapping):
            return True
        request = loaded
    unconfirmed_boxes = _request_unconfirmed_abandoned_boxes(request, abandonment)
    if (_request_has_unconfirmed_resident_ticket(request)
            and not _request_unconfirmed_resident_boxes(request)):
        return True
    risk = abandonment.get("operator_risk_acceptance")
    accepted_boxes = (
        {item for item in risk["boxes"] if isinstance(item, str)}
        if isinstance(risk, Mapping)
        and isinstance(risk.get("who"), str)
        and isinstance(risk.get("boxes"), list)
        else set()
    )
    return bool(unconfirmed_boxes - accepted_boxes)


def _daemon_future_marker_path(config: DaemonConfig, request_path: Path) -> Path:
    return config.queue_dir / f".{request_path.name}.daemon-future.json"


def _request_has_active_daemon_future(
    config: DaemonConfig, request_path: Path,
) -> bool:
    marker_path = _daemon_future_marker_path(config, request_path)
    try:
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    except (OSError, UnicodeError, json.JSONDecodeError):
        return True
    pid = marker.get("pid") if isinstance(marker, Mapping) else None
    token = marker.get("start_token") if isinstance(marker, Mapping) else None
    if (isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0
            or not isinstance(token, str) or not token):
        return True
    try:
        return goalflight_compat.process_identity_matches(pid, token) is not False
    except Exception:
        return True


def _request_blocks_restart_drain(
    config: DaemonConfig, request_path: Path,
    request: Mapping[str, Any] | None = None,
) -> bool:
    # Leases are counted separately. Restart also waits for active daemon
    # futures, resident tickets/checkpoints, and unconfirmed abandonment. A
    # spool row with only a box pin is durable for the successor to place.
    if _request_has_active_daemon_future(config, request_path):
        return True
    if request is None:
        try:
            request = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return True
    if not isinstance(request, Mapping):
        return True
    abandonment = _request_abandonment(config, request_path, request)
    if abandonment is not None:
        return _request_blocks_drain(config, request_path, request)
    try:
        if _request_abandon_path(config, request_path.stem).exists():
            return True
    except OSError:
        return True
    return _request_has_resident_ticket_checkpoint(request)


def _clear_never_started_request_box_pins(config: DaemonConfig) -> None:
    try:
        paths = sorted(
            path for path in config.queue_dir.iterdir()
            if path.is_file() and path.name.endswith(".json")
            and not path.name.startswith(".")
            and not path.name.endswith(".local.json")
        )
    except OSError as exc:
        raise RemoteCIError(f"cannot inspect queued requests before restart: {exc}") from exc
    for path in paths:
        try:
            request = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise RemoteCIError(f"cannot inspect queued request {path.name} before restart: {exc}") from exc
        if (isinstance(request, Mapping)
                and isinstance(request.get("box"), str)
                and not _request_blocks_restart_drain(config, path, request)):
            _clear_request_box(path, str(request["box"]))


def _request_cancelled(
    config: DaemonConfig, request_id: str,
    caller_identity: Any = None,
) -> bool:
    request_path = config.queue_dir / f"{request_id}.json"
    if (_request_cancel_path(config, request_id).exists()
            or _request_is_abandoned(config, request_path)):
        return True
    if not isinstance(caller_identity, Mapping):
        return False
    pid = caller_identity.get("pid")
    start_token = caller_identity.get("start_token")
    if (isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0
            or not isinstance(start_token, str) or not start_token):
        return False
    return goalflight_compat.process_identity_matches(pid, start_token) is False


def _request_path_has_resident_checkpoint(request_path: Path) -> bool:
    if not request_path.exists():
        return False
    try:
        request = json.loads(request_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return True
    if not isinstance(request, Mapping):
        return True
    return _request_has_resident_ticket_checkpoint(request)


_FINAL_REQUEST_RESULT_STATUSES = frozenset({
    "ERROR", "GREEN", "LOCAL_FALLBACK_REQUIRED", "PROJECT_MISMATCH",
    "RED", "REMOTE_UNAVAILABLE", "LOCAL_FALLBACK", "LOCAL",
})


def _request_result_matches(
    config: DaemonConfig, request_path: Path,
    request: Mapping[str, Any], result: Mapping[str, Any],
) -> bool:
    if result.get("request_id") != request_path.stem:
        return False
    request_project = request.get("project_id")
    result_project = result.get("project_id")
    if request_project not in (None, config.repo) or result_project not in (None, config.repo):
        return False
    request_attempt = request.get("attempt_id")
    result_attempt = result.get("attempt_id")
    if request_attempt is not None and result_attempt is not None:
        return request_attempt == result_attempt
    return True


def _ensure_request_attempt_id(
    request_path: Path, request: Mapping[str, Any],
) -> dict[str, Any]:
    updated = dict(request)
    attempt_id = updated.get("attempt_id")
    if isinstance(attempt_id, str) and _ID_RE.fullmatch(attempt_id):
        return updated
    updated["attempt_id"] = uuid.uuid4().hex
    _atomic_write_json(request_path, _daemon_request_for_disk(updated))
    return updated


def _resident_checkpoint_resolved(
    config: DaemonConfig, request_path: Path, request: Mapping[str, Any] | None = None,
) -> bool:
    if request is None:
        try:
            value = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeError):
            return not request_path.exists()
        if not isinstance(value, Mapping):
            return not request_path.exists()
        request = value
    resident = request.get("_resident")
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    if not isinstance(arms, Mapping):
        return True
    checkpoints = {
        arm: state for arm, state in arms.items()
        if isinstance(state, Mapping)
        and state.get("phase") in {"submitting", "accepted", "collecting"}
    }
    if not checkpoints:
        return True
    try:
        result = json.loads(
            (config.result_dir / f"{request_path.stem}.json").read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError, UnicodeError):
        result = None
    if (not isinstance(result, Mapping)
            or not _request_result_matches(config, request_path, request, result)
            or result.get("status") == "SUBMITTED"):
        return False
    for arm, state in checkpoints.items():
        if state.get("cancel_acknowledged") is True:
            continue
        outcome = result.get(str(arm))
        lease = outcome.get("lease") if isinstance(outcome, Mapping) else None
        if not isinstance(lease, Mapping) or not isinstance(lease.get("result"), Mapping):
            return False
    return True


def _delete_request_checkpoint_files(
    config: DaemonConfig, request_path: Path,
) -> bool:
    with _drain_file_lock(config, exclusive=True):
        if request_path.exists():
            try:
                request = json.loads(request_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, UnicodeError):
                return False
            if not isinstance(request, Mapping):
                return False
            if (_request_has_resident_ticket_checkpoint(request)
                    and not _resident_checkpoint_resolved(config, request_path, request)):
                return False
            abandonment = _request_abandonment(config, request_path, request)
            if abandonment is not None:
                if (_request_has_unconfirmed_resident_ticket(request)
                        or _request_unconfirmed_abandoned_boxes(
                            request, abandonment,
                        )):
                    return False
        request_path.unlink(missing_ok=True)
        _request_cancel_path(config, request_path.stem).unlink(missing_ok=True)
        _request_abandon_path(config, request_path.stem).unlink(missing_ok=True)
        return True


def _reap_orphaned_request_bundles(config: DaemonConfig) -> int:
    """Remove stale terminal bundles and old bundles with no request record."""
    if not config.queue_dir.is_dir():
        return 0
    removed = 0
    deadline = time.monotonic() + DRAIN_CLEANUP_LOCK_TIMEOUT_SECONDS
    try:
        with _drain_file_lock(config, exclusive=True, deadline=deadline):
            now = time.time()
            terminal_cutoff = now - TERMINAL_REQUEST_BUNDLE_GRACE_SECONDS
            orphan_cutoff = now - ORPHAN_REQUEST_BUNDLE_GRACE_SECONDS
            for bundle_path in config.queue_dir.iterdir():
                name = bundle_path.name
                if name.endswith("+base.bundle"):
                    request_id = name[:-len("+base.bundle")]
                elif name.endswith(".bundle"):
                    request_id = name[:-len(".bundle")]
                else:
                    continue
                try:
                    request_id = _safe_id(request_id, "request_id")
                    bundle_stat = bundle_path.lstat()
                except (ConfigError, OSError):
                    continue
                if not stat.S_ISREG(bundle_stat.st_mode):
                    continue
                request_path = config.queue_dir / f"{request_id}.json"
                result_path = config.result_dir / f"{request_id}.json"
                try:
                    request_stat = request_path.lstat()
                except FileNotFoundError:
                    request_stat = None
                except OSError:
                    continue
                if request_stat is not None and not stat.S_ISREG(request_stat.st_mode):
                    continue

                terminal_result_stat = None
                terminal = False
                try:
                    result_stat = result_path.lstat()
                    if stat.S_ISREG(result_stat.st_mode):
                        result = json.loads(result_path.read_text(encoding="utf-8"))
                        if (isinstance(result, Mapping)
                                and result.get("status") in _FINAL_REQUEST_RESULT_STATUSES):
                            if request_stat is not None:
                                request = json.loads(request_path.read_text(encoding="utf-8"))
                                terminal = (
                                    isinstance(request, Mapping)
                                    and _request_result_matches(
                                        config, request_path, request, result,
                                    )
                                )
                            else:
                                terminal = (
                                    result.get("request_id") == request_id
                                    and result.get("project_id") in (None, config.repo)
                                )
                            if terminal:
                                terminal_result_stat = result_stat
                except (OSError, UnicodeError, json.JSONDecodeError):
                    pass

                stale_terminal = (
                    terminal and terminal_result_stat is not None
                    and max(bundle_stat.st_mtime, terminal_result_stat.st_mtime)
                    <= terminal_cutoff
                )
                stale_orphan = (
                    request_stat is None and bundle_stat.st_mtime <= orphan_cutoff
                )
                if not (stale_terminal or stale_orphan):
                    continue
                if _remove_request_spool_bundle(config, bundle_path):
                    removed += 1
    except (OSError, RemoteCIError):
        return removed
    return removed


def _remove_request_spool_bundle(
    config: DaemonConfig, bundle_path: Path,
) -> bool:
    """Unlink one regular bundle only when it belongs to this request spool."""
    try:
        if (bundle_path.resolve(strict=False).parent
                != config.queue_dir.resolve(strict=False)):
            return False
        bundle_stat = bundle_path.lstat()
    except FileNotFoundError:
        return True
    except (OSError, RuntimeError, ValueError):
        return False
    if not stat.S_ISREG(bundle_stat.st_mode):
        return False
    try:
        bundle_path.unlink()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


def _remove_request_spool_bundles(
    config: DaemonConfig, request_id: str,
) -> None:
    try:
        request_id = _safe_id(request_id, "request_id")
    except ConfigError:
        return
    # "+" cannot occur in a request id, so both names belong only to this id.
    for suffix in (".bundle", "+base.bundle"):
        _remove_request_spool_bundle(
            config, config.queue_dir / f"{request_id}{suffix}",
        )


@contextlib.contextmanager
def _cancel_request_on_signals(config: DaemonConfig, request_id: str):
    previous: dict[int, Any] = {}

    def cancel(signum: int, _frame: Any) -> None:
        if signum == getattr(signal, "SIGHUP", None):
            print(
                "SIGHUP cancels this submitted request; it does not reload daemon "
                "config. Restart the daemon to load config changes.",
                file=sys.stderr,
                flush=True,
            )
        with contextlib.suppress(OSError):
            _mark_request_cancelled(
                config, request_id, f"wrapper-{signal.Signals(signum).name.lower()}",
            )
        raise SystemExit(128 + signum)

    try:
        for name in ("SIGTERM", "SIGINT", "SIGHUP"):
            signum = getattr(signal, name, None)
            if signum is None:
                continue
            try:
                previous[signum] = signal.signal(signum, cancel)
            except (OSError, ValueError):
                continue
        yield
    finally:
        for signum, handler in previous.items():
            with contextlib.suppress(OSError, ValueError):
                signal.signal(signum, handler)


class DaemonLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.handle: Any | None = None

    def __enter__(self) -> "DaemonLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open("a+")
        try:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.handle.close()
            self.handle = None
            if exc.errno in {errno.EACCES, errno.EAGAIN}:
                raise RemoteCIError(f"daemon lock is already held: {self.path}") from exc
            raise
        return self

    def __exit__(self, _type: Any, _value: Any, _traceback: Any) -> None:
        if self.handle is not None:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
            self.handle.close()
            self.handle = None


@dataclass
class _QueuedRequest:
    started_at: float
    rsync_source: bool | None = None


class GateDaemon:
    def __init__(self, config: DaemonConfig, *, runner: RemoteRunner | None = None) -> None:
        self.config = config
        self.runner = runner or RemoteRunner(config)
        self._queued_requests: dict[str, _QueuedRequest] = {}
        self._source_config = (config.config_identity, config.rsync_source)
        self._warned_invalid_rsync_source = False

    def _refresh_source_config(self) -> bool:
        """Accept a live rsync toggle while keeping the rest of the config pinned."""
        contents, identity = _read_config_snapshot(self.config.path)
        accepted_identity, accepted_rsync = self._source_config
        if identity == accepted_identity:
            return True
        if identity == self.config.config_identity:
            self._source_config = (identity, self.config.rsync_source)
            self._warned_invalid_rsync_source = False
            return True
        raw = _decode_config(contents, self.config.path)
        rsync_source = raw.get("rsync_source", False)
        if not isinstance(rsync_source, bool):
            if not self._warned_invalid_rsync_source:
                _LOG.warning(
                    "ignoring non-boolean rsync_source in %s; retaining the last good value",
                    self.config.path,
                )
                self._warned_invalid_rsync_source = True
            if _config_without_rsync(raw) == self.config.config_without_rsync:
                self._source_config = (identity, accepted_rsync)
                return True
            return False
        if _config_without_rsync(raw) == self.config.config_without_rsync:
            self._source_config = (identity, rsync_source)
            self._warned_invalid_rsync_source = False
            return True
        return False

    def _new_admission_refusal(self, request_path: Path) -> dict[str, Any] | None:
        # Only queue entries with no active future or resident ticket are
        # deferred; already admitted work continues through its existing path.
        if _request_path_has_resident_checkpoint(request_path):
            return None
        if self.config.config_identity is None:
            reason = "daemon-config-identity-missing-restart-required"
            error = (
                "daemon config identity was not captured at startup; restart the "
                "remote-CI daemon to load and pin its config"
            )
        else:
            try:
                config_matches = self._refresh_source_config()
            except ConfigError:
                # The startup config is the last known good source decision.
                # Keep admitting with it through a torn atomic replacement or
                # temporarily invalid config contents.
                return None
            else:
                if config_matches:
                    return None
                try:
                    request = json.loads(request_path.read_text(encoding="utf-8"))
                    budget = _request_admission_wait_seconds(request, self.config)
                except (OSError, ValueError, AttributeError):
                    budget = self.config.runner.timeout_seconds
                if self._queue_waited_seconds(request_path.stem) >= budget:
                    return {
                        "schema": RESULT_SCHEMA, "request_id": request_path.stem,
                        "status": "ERROR",
                        "error": "remote request timed out waiting for daemon config reload",
                        "finished_at": _utc_now(),
                    }
                return {"_deferred_for_config_mismatch": True}
        return {
            "schema": RESULT_SCHEMA,
            "request_id": request_path.stem,
            "status": "LOCAL_FALLBACK_REQUIRED",
            "fallback_reason": reason,
            "error": error,
            "finished_at": _utc_now(),
        }

    def _reconcile_abandoned_request(self, request_path: Path) -> dict[str, Any]:
        try:
            request = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return {
                "request_id": request_path.stem,
                "_abandoned_request": True,
                "pending": True,
            }
        if not isinstance(request, Mapping) or not _request_is_abandoned(
            self.config, request_path, request,
        ):
            return {"request_id": request_path.stem, "_abandoned_request": True}
        if not _request_has_resident_ticket_checkpoint(request):
            self._release_request_snapshots(request_path)
            removed = _delete_request_checkpoint_files(self.config, request_path)
            if removed:
                self._queued_requests.pop(request_path.stem, None)
            return {
                "request_id": request_path.stem,
                "_abandoned_request": True,
                "pending": not removed,
            }
        self._process_request(request_path)
        try:
            refreshed = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            refreshed = None
        resolved = (
            isinstance(refreshed, Mapping)
            and _resident_checkpoint_resolved(self.config, request_path, refreshed)
        )
        removed = False
        if resolved:
            self._release_request_snapshots(request_path)
            removed = _delete_request_checkpoint_files(self.config, request_path)
            if removed:
                self._queued_requests.pop(request_path.stem, None)
        return {
            "request_id": request_path.stem,
            "_abandoned_request": True,
            "pending": not removed,
        }

    def _external_result_is_final(self, request_id: str) -> bool:
        request_path = self.config.queue_dir / f"{request_id}.json"
        result_path = self.config.result_dir / f"{request_id}.json"
        if not result_path.exists():
            return False
        try:
            request = json.loads(request_path.read_text(encoding="utf-8"))
            result = json.loads(result_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            return False
        if (not isinstance(request, Mapping) or not isinstance(result, Mapping)
                or not _request_result_matches(self.config, request_path, request, result)
                or result.get("status") not in {
                    "GREEN", "RED", "PROJECT_MISMATCH",
                    "LOCAL_FALLBACK_REQUIRED", "ERROR",
                }):
            return False
        if _request_path_has_resident_checkpoint(request_path):
            return _resident_checkpoint_resolved(self.config, request_path)
        return not _request_cancel_path(self.config, request_id).exists()

    def _queue_waited_seconds(self, request_id: str) -> float:
        # A restart grants a fresh queue window. Never reconstruct awake time
        # from wall-clock file age, which includes laptop sleep.
        now = time.monotonic()
        queued = self._queued_requests.setdefault(request_id, _QueuedRequest(now))
        return max(0.0, now - queued.started_at)

    def pending_paths(self) -> list[Path]:
        self.config.queue_dir.mkdir(parents=True, exist_ok=True)
        return sorted(
            (path for path in self.config.queue_dir.glob("*.json")
             if not path.name.startswith(".")
             and not path.name.endswith(".local.json")),
            key=lambda path: path.name,
        )

    def _snapshot_command_request(
        self, request: dict[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        saved = {
            name: request.get(name) for name in
            ("head_sha", "snapshot_sha", "dirty", "bundle_path", "snapshot_root", "snapshot_ref")
        }
        request_id = str(request["request_id"])
        expected_bundle = self.config.queue_dir / f"{request_id}.bundle"
        expected_ref = f"refs/goalflight/remote-ci/{request_id}"
        accepted = _resident_arm_accepted(request, "candidate")
        is_pair = request.get("base_sha") is not None
        base_sha = str(request["base_sha"]).lower() if is_pair else None
        base_ref = f"refs/goalflight/remote-ci/{request_id}-base"
        base_bundle = self.config.queue_dir / f"{request_id}+base.bundle"
        accepted_base = is_pair and _resident_arm_accepted(request, "base")
        base_cache_matches = (
            is_pair
            and request.get("base_snapshot_ref") == base_ref
            and Path(str(request.get("base_bundle_path") or "")).resolve(strict=False)
            == base_bundle.resolve(strict=False)
            and str(request.get("base_snapshot_sha") or "").lower() == base_sha
        )
        if accepted_base and not base_cache_matches:
            raise RemoteCIError("accepted base checkpoint is missing its snapshot identity")
        cache_matches = (
            all(value is not None for value in saved.values())
            and Path(str(saved["bundle_path"])).resolve(strict=False)
            == expected_bundle.resolve(strict=False)
            and str(saved["snapshot_ref"]) == expected_ref
        )
        if (self.config.admission_mode == "box" and cache_matches
                and (accepted or Path(str(saved["snapshot_root"])).is_dir())):
            root = Path(str(saved["snapshot_root"]))
            if not accepted:
                try:
                    pinned = _git_output(
                        root,
                        ["rev-parse", "--verify", f"{expected_ref}^{{commit}}"],
                    ).lower()
                except RemoteCIError as exc:
                    raise RemoteCIError("cached candidate snapshot ref is missing") from exc
                if pinned != str(saved["snapshot_sha"]).lower():
                    raise RemoteCIError("cached candidate snapshot ref changed")
            if is_pair and not accepted_base:
                _pin_snapshot_commit(
                    root, base_sha, base_ref, base_bundle,
                    self.config.queue_dir, "base",
                )
            request.update(
                head_sha=str(saved["head_sha"]),
                snapshot_sha=str(saved["snapshot_sha"]),
                candidate_sha=str(saved["snapshot_sha"]),
                tip_sha=(base_sha if is_pair else str(saved["snapshot_sha"])),
                dirty=bool(saved["dirty"]),
                bundle_path=str(expected_bundle),
                snapshot_root=str(saved["snapshot_root"]),
                snapshot_ref=expected_ref,
            )
            if is_pair:
                request.update(
                    base_snapshot_sha=base_sha,
                    base_bundle_path=str(base_bundle),
                    base_snapshot_ref=base_ref,
                )
            snapshot_info = {
                "head_sha": saved["head_sha"],
                "snapshot_sha": saved["snapshot_sha"],
                "dirty": saved["dirty"],
                "bundle_path": str(expected_bundle),
                "root": saved["snapshot_root"],
                "ref": expected_ref,
            }
            if is_pair:
                snapshot_info.update(
                    base_snapshot_sha=base_sha,
                    base_bundle_path=str(base_bundle),
                    base_snapshot_ref=base_ref,
                )
            return request, snapshot_info
        setup_deadline = time.monotonic() + SNAPSHOT_SETUP_TIMEOUT_SECONDS
        root = Path(str(request["repo_root"])).resolve()
        actual_root = Path(_git_output(
            root, ["rev-parse", "--show-toplevel"], deadline=setup_deadline,
        )).resolve()
        if actual_root != root:
            raise RemoteCIError("repo_root is not the worktree root")
        snapshot = _snapshot_worktree(
            root, str(request["request_id"]), self.config.queue_dir,
            cwd_relative=str(request.get("cwd_relative", "")),
            caller_env=request.get("caller_env", {}),
            submitted_snapshot=(
                str(request["head_sha"]), str(request["snapshot_sha"]),
                bool(request["dirty"]),
            )
            if all(name in request for name in ("head_sha", "snapshot_sha", "dirty"))
            else None,
            setup_deadline=setup_deadline,
            policy_cache_dir=self.config.state_dir,
        )
        try:
            expected_head = request.get("head_sha")
            expected_tree = request.get("snapshot_sha")
            expected_dirty = request.get("dirty")
            expected_matches_snapshot = expected_tree == snapshot["tree_sha"]
            if expected_tree == snapshot["snapshot_sha"] and not expected_matches_snapshot:
                try:
                    expected_commit_tree = _git_output(
                        root, ["rev-parse", f"{expected_tree}^{{tree}}"],
                        deadline=setup_deadline,
                    ).lower()
                except RemoteCIError:
                    expected_commit_tree = None
                expected_matches_snapshot = expected_commit_tree == snapshot["tree_sha"]
            if (
                isinstance(expected_head, str)
                and (expected_head != snapshot["head_sha"]
                     or not expected_matches_snapshot
                     or expected_dirty != snapshot["dirty"])
            ):
                raise RemoteCIError(
                    "fallback-tree-changed: requested HEAD "
                    f"{expected_head} snapshot {expected_tree}; current HEAD "
                    f"{snapshot['head_sha']} snapshot {snapshot['tree_sha']}"
                )
            if is_pair and not accepted_base:
                _pin_snapshot_commit(
                    Path(snapshot["root"]), base_sha, base_ref, base_bundle,
                    self.config.queue_dir, "base", deadline=setup_deadline,
                )
            request.update(
                head_sha=snapshot["head_sha"],
                snapshot_sha=snapshot["snapshot_sha"],
                candidate_sha=snapshot["snapshot_sha"],
                tip_sha=(base_sha if is_pair else snapshot["snapshot_sha"]),
                dirty=snapshot["dirty"],
                bundle_path=str(snapshot["bundle_path"]),
                snapshot_root=str(snapshot["root"]),
                snapshot_ref=str(snapshot["ref"]),
            )
            if is_pair:
                request.update(
                    base_snapshot_sha=base_sha,
                    base_bundle_path=str(base_bundle),
                    base_snapshot_ref=base_ref,
                )
                snapshot.update(
                    base_snapshot_sha=base_sha,
                    base_bundle_path=str(base_bundle),
                    base_snapshot_ref=base_ref,
                )
            if self.config.admission_mode == "box":
                _persist_daemon_request(
                    Path(str(request["_spool_path"]))
                    if request.get("_spool_path") else None,
                    request,
                )
            return request, snapshot
        except BaseException:
            _release_snapshot(Path(snapshot["root"]), str(snapshot["ref"]),
                              str(snapshot["snapshot_sha"]), Path(snapshot["bundle_path"]))
            raise

    def _snapshot_commit_request(
        self, request: dict[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        request_id = str(request["request_id"])
        root_value = request.get("repo_root")
        if isinstance(root_value, str):
            root = Path(root_value).resolve()
        else:
            root = self.config.path.parent
            if root.name == ".goal-flight":
                root = root.parent
            root = root.resolve()
        actual_root = Path(_git_output(
            root, ["rev-parse", "--show-toplevel"],
            deadline=time.monotonic() + SNAPSHOT_SETUP_TIMEOUT_SECONDS,
        )).resolve()
        if actual_root != root:
            raise RemoteCIError("project config does not resolve to the repository root")

        candidate_sha = str(request["candidate_sha"])
        candidate_ref = f"refs/goalflight/remote-ci/{request_id}/candidate"
        candidate_bundle = self.config.queue_dir / f"{request_id}.bundle"
        base_sha = str(request["tip_sha"])
        base_ref = f"refs/goalflight/remote-ci/{request_id}/base"
        base_bundle = self.config.queue_dir / f"{request_id}+base.bundle"
        accepted_candidate = _resident_arm_accepted(request, "candidate")
        accepted_base = _resident_arm_accepted(request, "base")
        saved_root = request.get("snapshot_root")
        root_matches = (
            isinstance(saved_root, str)
            and Path(saved_root).resolve(strict=False) == root.resolve(strict=False)
        )
        candidate_cache_matches = (
            root_matches
            and request.get("snapshot_ref") == candidate_ref
            and Path(str(request.get("bundle_path") or "")).resolve(strict=False)
            == candidate_bundle.resolve(strict=False)
        )
        if accepted_candidate and not candidate_cache_matches:
            raise RemoteCIError("accepted candidate checkpoint is missing its snapshot identity")
        if not accepted_candidate:
            _pin_snapshot_commit(
                root, candidate_sha, candidate_ref, candidate_bundle,
                self.config.queue_dir, "candidate",
            )

        is_pair = request.get("kind") == "gate"
        base_cache_matches = (
            root_matches
            and request.get("base_snapshot_ref") == base_ref
            and Path(str(request.get("base_bundle_path") or "")).resolve(strict=False)
            == base_bundle.resolve(strict=False)
            and str(request.get("base_snapshot_sha") or "").lower() == base_sha.lower()
        )
        if is_pair and accepted_base and not base_cache_matches:
            raise RemoteCIError("accepted base checkpoint is missing its snapshot identity")
        if is_pair and not accepted_base:
            _pin_snapshot_commit(
                root, base_sha, base_ref, base_bundle,
                self.config.queue_dir, "base",
            )

        request.update(
            head_sha=str(request.get("head_sha") or candidate_sha),
            snapshot_sha=candidate_sha,
            dirty=False,
            bundle_path=str(candidate_bundle),
            snapshot_root=str(root),
            snapshot_ref=candidate_ref,
        )
        if is_pair:
            request.update(
                base_snapshot_sha=base_sha,
                base_bundle_path=str(base_bundle),
                base_snapshot_ref=base_ref,
            )
        else:
            request.pop("base_snapshot_sha", None)
            request.pop("base_bundle_path", None)
            request.pop("base_snapshot_ref", None)
        if self.config.admission_mode == "box":
            _persist_daemon_request(
                Path(str(request["_spool_path"]))
                if request.get("_spool_path") else None,
                request,
            )
        snapshot = {
            "head_sha": request["head_sha"], "snapshot_sha": candidate_sha,
            "dirty": False, "root": str(root), "ref": candidate_ref,
            "bundle_path": str(candidate_bundle),
        }
        if is_pair:
            snapshot.update(
                base_snapshot_sha=base_sha,
                base_bundle_path=str(base_bundle),
                base_snapshot_ref=base_ref,
            )
        return request, snapshot

    def _release_request_snapshots(self, request_path: Path) -> None:
        try:
            request = json.loads(request_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(request, Mapping):
            return
        resident_checkpointed = _request_has_resident_ticket_checkpoint(request)
        if (resident_checkpointed
                and not _resident_checkpoint_resolved(
                    self.config, request_path, request,
                )):
            return
        if self.config.admission_mode != "box" and not resident_checkpointed:
            return
        request_id = request_path.stem
        root_value = request.get("snapshot_root")
        if not isinstance(root_value, str):
            return
        root = Path(root_value)
        snapshots = (
            (request.get("snapshot_ref"), request.get("snapshot_sha"),
             request.get("bundle_path"),
             f"refs/goalflight/remote-ci/{request_id}"),
            (request.get("base_snapshot_ref"), request.get("base_snapshot_sha"),
             request.get("base_bundle_path"),
             f"refs/goalflight/remote-ci/{request_id}-base"),
        )
        for ref, sha, bundle_value, expected_ref in snapshots:
            acceptable_refs = {expected_ref}
            if expected_ref == f"refs/goalflight/remote-ci/{request_id}":
                acceptable_refs.add(f"refs/goalflight/remote-ci/{request_id}/candidate")
            elif expected_ref == f"refs/goalflight/remote-ci/{request_id}-base":
                acceptable_refs.add(f"refs/goalflight/remote-ci/{request_id}/base")
            if (ref not in acceptable_refs or not isinstance(sha, str)
                    or not isinstance(bundle_value, str)):
                continue
            bundle_path = Path(bundle_value)
            if bundle_path.resolve(strict=False).parent != self.config.queue_dir.resolve(strict=False):
                continue
            _release_snapshot(root, str(ref), sha, bundle_path)

    def _publish_final_result(self, request_path: Path, result: Mapping[str, Any]) -> None:
        if _publish_request_result(self.config, request_path, result):
            self._release_request_snapshots(request_path)

    def _publish_submitted_heartbeat(
        self, request_path: Path, result: Mapping[str, Any],
    ) -> bool:
        return _publish_request_result(self.config, request_path, result)

    def _process_request(self, request_path: Path) -> dict[str, Any]:
        request_id = request_path.stem
        snapshot: dict[str, Any] | None = None
        request_project_id: str | None = None
        request_queue_deadline: float | None = None
        admission_deadline: float | None = None
        daemon_queue_waited = False
        resident_checkpointed = False

        def finish(value: dict[str, Any]) -> dict[str, Any]:
            value.setdefault("project_id", request_project_id)
            status = str(value.get("status", "")).upper()

            def queued(item: Any) -> bool:
                if isinstance(item, Mapping):
                    return item.get("queue_waited") is True or any(
                        queued(child) for child in item.values()
                    )
                if isinstance(item, list):
                    return any(queued(child) for child in item)
                return False

            value["policy_outcome"] = (
                "queued" if status in {"GREEN", "RED"}
                and (daemon_queue_waited or queued(value))
                else "ran_remote" if status in {"GREEN", "RED"}
                else "failed"
            )
            return value

        try:
            waited = self._queue_waited_seconds(request_id)
            daemon_queue_waited = waited > self.config.poll_seconds
            raw = json.loads(request_path.read_text(encoding="utf-8"))
            resident_checkpointed = _request_has_resident_ticket_checkpoint(raw)
            resident = raw.get("_resident") if isinstance(raw, Mapping) else None
            arms = resident.get("arms") if isinstance(resident, Mapping) else None
            saved_box = raw.get("box") if isinstance(raw, Mapping) else None
            preparing_recovery = (
                isinstance(raw, Mapping) and isinstance(arms, Mapping)
                and any(
                    isinstance(value, Mapping)
                    and value.get("phase") == "preparing"
                    and value.get("box") == saved_box
                    for value in arms.values()
                )
            )
            raw_project_id = raw.get("project_id") if isinstance(raw, Mapping) else None
            if isinstance(raw_project_id, str):
                request_project_id = raw_project_id
            if resident_checkpointed:
                # Resident ticket state was reached only after validation and
                # snapshotting. Reconciliation, collection, and cancellation
                # must survive loss of the original source tree.
                if not isinstance(raw, Mapping) or raw.get("schema") != REQUEST_SCHEMA:
                    raise RemoteCIError("accepted request checkpoint has an invalid schema")
                if raw_project_id != self.config.repo:
                    raise ProjectIsolationError(
                        f"request project {raw_project_id!r} does not match daemon project "
                        f"{self.config.repo!r}"
                    )
                accepted_id = _safe_id(raw.get("request_id"), "request_id")
                if accepted_id != request_path.stem:
                    raise RemoteCIError("accepted request checkpoint id does not match its spool")
                request = _daemon_request_from_disk(raw)
                request["request_id"] = accepted_id
            else:
                validation_payload = raw
                if (preparing_recovery and isinstance(raw, Mapping)
                        and isinstance(saved_box, str)
                        and saved_box in self.config.deny_boxes):
                    validation_payload = dict(raw)
                    validation_payload.pop("box", None)
                request = validate_request(validation_payload, self.config)
            request["_spool_path"] = str(request_path)
            # Keep the same choice for both arms and across resident polls.
            queued = self._queued_requests[request_id]
            if queued.rsync_source is None:
                if resident_checkpointed or preparing_recovery:
                    persisted_source = request.get("_rsync_source")
                    queued.rsync_source = (
                        persisted_source if isinstance(persisted_source, bool)
                        else self.config.rsync_source
                    )
                else:
                    queued.rsync_source = self._source_config[1]
            request["_rsync_source"] = queued.rsync_source
            request_queue_wait = _request_admission_wait_seconds(request, self.config)
            request_queue_deadline = (
                time.monotonic() + max(0.0, request_queue_wait - waited)
            )
            request_admission_started = request_queue_deadline - request_queue_wait
            if request.get("command") is None or request.get("base_sha") is not None:
                admission_deadline = request_queue_deadline
                request["_admission_deadline"] = admission_deadline
                request["_admission_started_at"] = request_admission_started
        except ProjectIsolationError as exc:
            return finish({
                "schema": RESULT_SCHEMA, "request_id": request_id,
                "status": "PROJECT_MISMATCH", "error": str(exc),
                "project_id": request_project_id,
                "fallback_reason": exc.fallback_reason,
                "finished_at": _utc_now(),
            })
        except ProfileIneligible as exc:
            return finish({
                "schema": RESULT_SCHEMA, "request_id": request_id,
                "status": "LOCAL_FALLBACK_REQUIRED",
                "fallback_reason": exc.fallback_reason,
                "error": str(exc), "finished_at": _utc_now(),
            })
        except (OSError, json.JSONDecodeError, RemoteCIError) as exc:
            return finish({
                "schema": RESULT_SCHEMA, "request_id": request_id,
                "status": "ERROR", "error": str(exc), "finished_at": _utc_now(),
            })
        request_id = str(request["request_id"])
        if (self.config.admission_mode != "box" and not resident_checkpointed
                and request_queue_deadline is not None
                and request_queue_deadline <= time.monotonic()):
            return finish({
                "schema": RESULT_SCHEMA, "request_id": request_id,
                "status": "ERROR",
                "error": "remote request timed out waiting for Studio admission",
                "finished_at": _utc_now(),
            })
        if (self.config.admission_mode != "box" and not resident_checkpointed
                and _request_cancelled(
            self.config, request_id, request.get("caller_identity"),
        )):
            return finish({
                "schema": RESULT_SCHEMA, "request_id": request_id,
                "status": "LOCAL_FALLBACK_REQUIRED", "fallback_reason": "wrapper-cancelled",
                "finished_at": _utc_now(),
            })
        try:
            try:
                if request.get("command") is not None:
                    if not resident_checkpointed and not preparing_recovery:
                        try:
                            request, snapshot = self._snapshot_command_request(request)
                            request_queue_wait = _request_admission_wait_seconds(
                                request, self.config,
                            )
                            admission_deadline = request_queue_deadline
                            request["_admission_deadline"] = admission_deadline
                            request["_admission_started_at"] = (
                                admission_deadline - request_queue_wait
                            )
                        except (OSError, subprocess.SubprocessError, RemoteCIError, ValueError) as exc:
                            accepted = (
                                _request_resident_acceptance(request_path)
                                if self.config.admission_mode == "box"
                                or resident_checkpointed else False
                            )
                            if accepted is not False:
                                return finish({
                                    "schema": RESULT_SCHEMA, "request_id": request_id,
                                    "status": "SUBMITTED", "error": str(exc),
                                    "remote_ticket_accepted": accepted,
                                })
                            return finish({
                                "schema": RESULT_SCHEMA, "request_id": request_id,
                                "status": "LOCAL_FALLBACK_REQUIRED",
                                "fallback_reason": (
                                    "fallback-tree-changed"
                                    if str(exc).startswith("fallback-tree-changed:")
                                    else "snapshot-failed"
                                ), "error": str(exc),
                                "finished_at": _utc_now(),
                            })
                elif (self.config.admission_mode == "box"
                      or request.get("kind") == "gate"):
                    if not resident_checkpointed:
                        try:
                            request, snapshot = self._snapshot_commit_request(request)
                            if self.config.admission_mode != "box":
                                admission_deadline = (
                                    request_queue_deadline
                                )
                                request["_admission_deadline"] = admission_deadline
                                request["_admission_started_at"] = (
                                    admission_deadline
                                    - self.config.runner.timeout_seconds
                                )
                        except (OSError, subprocess.SubprocessError, RemoteCIError, ValueError) as exc:
                            accepted = (
                                _request_resident_acceptance(request_path)
                                if self.config.admission_mode == "box" else False
                            )
                            if accepted is not False:
                                return finish({
                                    "schema": RESULT_SCHEMA, "request_id": request_id,
                                    "status": "SUBMITTED", "error": str(exc),
                                    "remote_ticket_accepted": accepted,
                                })
                            return finish({
                                "schema": RESULT_SCHEMA, "request_id": request_id,
                                "status": "LOCAL_FALLBACK_REQUIRED",
                                "fallback_reason": "snapshot-failed", "error": str(exc),
                                "finished_at": _utc_now(),
                            })
                if (self.config.admission_mode != "box" and not resident_checkpointed
                        and admission_deadline is not None
                        and admission_deadline <= time.monotonic()):
                    return finish({
                        "schema": RESULT_SCHEMA, "request_id": request_id,
                        "status": "ERROR",
                        "error": "remote request timed out waiting for Studio admission",
                        "finished_at": _utc_now(),
                    })
                if (self.config.admission_mode != "box" and not resident_checkpointed
                        and _request_cancelled(
                    self.config, request_id, request.get("caller_identity"),
                )):
                    result = {
                        "schema": RESULT_SCHEMA, "request_id": request_id,
                        "status": "LOCAL_FALLBACK_REQUIRED",
                        "fallback_reason": "wrapper-cancelled", "finished_at": _utc_now(),
                    }
                elif request.get("command") is not None and request.get("base_sha") is None:
                    result = run_remote_command(request, self.runner)
                elif request["kind"] == "gate":
                    result = run_matched_pair(request, self.runner)
                else:
                    result = run_targeted(request, self.runner)
                result["request_id"] = request_id
                result["finished_at"] = _utc_now()
                if snapshot:
                    result["snapshot"] = {
                        "head_sha": snapshot["head_sha"],
                        "snapshot_sha": snapshot["snapshot_sha"],
                        "dirty": snapshot["dirty"],
                    }
            except NoHealthyBox as exc:
                accepted = (
                    _request_resident_acceptance(request_path)
                    if self.config.admission_mode == "box" or resident_checkpointed else False
                )
                result = ({
                    "schema": RESULT_SCHEMA, "request_id": request_id,
                    "status": "SUBMITTED", "error": str(exc),
                    "remote_ticket_accepted": accepted,
                } if accepted is not False else {
                    "schema": RESULT_SCHEMA,
                    "request_id": request_id,
                    "status": "ERROR" if isinstance(exc, NoCapacityAvailable)
                    else "LOCAL_FALLBACK_REQUIRED",
                    **({} if isinstance(exc, NoCapacityAvailable)
                       else {"fallback_reason": "no-healthy-box"}),
                    "error": str(exc),
                    "finished_at": _utc_now(),
                })
            except RemoteCIError as exc:
                accepted = (
                    _request_resident_acceptance(request_path)
                    if self.config.admission_mode == "box" or resident_checkpointed else False
                )
                result = ({
                    "schema": RESULT_SCHEMA, "request_id": request_id,
                    "status": "SUBMITTED", "error": str(exc),
                    "remote_ticket_accepted": accepted,
                } if accepted is not False else {
                    "schema": RESULT_SCHEMA,
                    "request_id": request_id,
                    "status": "LOCAL_FALLBACK_REQUIRED",
                    "fallback_reason": "remote-transport-or-setup-failed",
                    "error": str(exc),
                    "finished_at": _utc_now(),
                })
            except Exception as exc:
                accepted = (
                    _request_resident_acceptance(request_path)
                    if self.config.admission_mode == "box" or resident_checkpointed else False
                )
                result = ({
                    "schema": RESULT_SCHEMA, "request_id": request_id,
                    "status": "SUBMITTED", "error": str(exc),
                    "remote_ticket_accepted": accepted,
                } if accepted is not False else {
                    "schema": RESULT_SCHEMA,
                    "request_id": request_id,
                    "status": "ERROR",
                    "error": str(exc),
                    "finished_at": _utc_now(),
                })
            if snapshot:
                result["snapshot"] = {
                    "head_sha": snapshot["head_sha"],
                    "snapshot_sha": snapshot["snapshot_sha"],
                    "dirty": snapshot["dirty"],
                }
            if (_request_is_abandoned(self.config, request_path, request)
                    and not _request_has_resident_ticket_checkpoint(request)):
                def contains_ticket(value: Any) -> bool:
                    if isinstance(value, Mapping):
                        if (isinstance(value.get("lease"), Mapping)
                                or isinstance(value.get("remote_run"), Mapping)
                                or value.get("remote_ticket_accepted") is True):
                            return True
                        return any(contains_ticket(item) for item in value.values())
                    if isinstance(value, list):
                        return any(contains_ticket(item) for item in value)
                    return False

                def was_cancelled_before_ticket(value: Any) -> bool:
                    if isinstance(value, Mapping):
                        if (str(value.get("status", "")).casefold() == "cancelled"
                                or value.get("fallback_reason") == "wrapper-cancelled"):
                            return True
                        return any(
                            was_cancelled_before_ticket(item) for item in value.values()
                        )
                    if isinstance(value, list):
                        return any(was_cancelled_before_ticket(item) for item in value)
                    return False

                pinned_box = request.get("box")
                if (isinstance(pinned_box, str) and pinned_box
                        and was_cancelled_before_ticket(result)
                        and not contains_ticket(result)):
                    _publish_request_result(
                        self.config, request_path,
                        cancel_confirmed_box=pinned_box,
                    )
            return finish(result)
        finally:
            if snapshot and self.config.admission_mode != "box":
                _release_snapshot(Path(snapshot["root"]), str(snapshot["ref"]),
                                  str(snapshot["snapshot_sha"]), Path(snapshot["bundle_path"]))
                base_sha = snapshot.get("base_snapshot_sha")
                base_ref = snapshot.get("base_snapshot_ref")
                base_bundle = snapshot.get("base_bundle_path")
                if (isinstance(base_sha, str) and isinstance(base_ref, str)
                        and isinstance(base_bundle, str)):
                    _release_snapshot(
                        Path(snapshot["root"]), base_ref, base_sha, Path(base_bundle),
                    )

    def poll_once(self) -> dict[str, Any] | None:
        self._reap_orphaned()
        for request_path in self.pending_paths():
            request_id = request_path.stem
            if _request_is_abandoned(self.config, request_path):
                return self._reconcile_abandoned_request(request_path)
            result_path = self.config.result_dir / f"{request_id}.json"
            if self._external_result_is_final(request_id):
                try:
                    prior = json.loads(result_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    return None
                self._release_request_snapshots(request_path)
                if not _delete_request_checkpoint_files(self.config, request_path):
                    return None
                self._queued_requests.pop(request_id, None)
                return prior
            result = self._new_admission_refusal(request_path)
            if result is None:
                result = self._process_request_after_drain_check(request_path)
                if result.get("_deferred_for_drain") is True:
                    return None
                if result.get("_deferred_for_disk_floor") is True:
                    return None
            if result.get("_deferred_for_config_mismatch") is True:
                return None
            if result.get("status") == "SUBMITTED":
                return result
            request_id = str(result.get("request_id") or request_id)
            self._publish_final_result(request_path, result)
            deleted = _delete_request_checkpoint_files(self.config, request_path)
            if not deleted:
                return result
            self._queued_requests.pop(request_id, None)
            return result
        return None

    def _process_request_after_drain_check(
        self, request_path: Path,
    ) -> dict[str, Any]:
        """Admit no work after a client drain has been published.

        A future that has started processing publishes a census marker while
        holding the shared drain lock. A queued future that reaches this gate
        after the drain flag is published is deferred with its spool row intact.
        """
        if _request_path_has_resident_checkpoint(request_path):
            return self._process_request(request_path)
        try:
            request = json.loads(request_path.read_text(encoding="utf-8"))
            budget = _request_admission_wait_seconds(request, self.config)
        except (OSError, ValueError, AttributeError):
            return self._process_request(request_path)
        remaining = max(0.0, budget - self._queue_waited_seconds(request_path.stem))
        if remaining <= 0:
            return self._process_request(request_path)
        deadline = time.monotonic() + remaining
        marker_path = _daemon_future_marker_path(self.config, request_path)
        try:
            with _drain_file_lock(self.config, exclusive=False, deadline=deadline):
                if _read_fresh_drain_flag(_drain_flag_path(self.config)) is not None:
                    return {
                        "request_id": request_path.stem,
                        "_deferred_for_drain": True,
                    }
                identity = goalflight_compat.process_start_identity(os.getpid())
                token = identity.get("start_token") if isinstance(identity, Mapping) else ""
                _atomic_write_json(marker_path, {
                    "pid": os.getpid(), "start_token": str(token or ""),
                })
        except RemoteCIError:
            return {
                "schema": RESULT_SCHEMA, "request_id": request_path.stem,
                "status": "ERROR",
                "error": "remote request timed out waiting for project drain admission",
                "finished_at": _utc_now(),
            }
        try:
            return self._process_request(request_path)
        finally:
            marker_path.unlink(missing_ok=True)

    def _reap_orphaned(self) -> None:
        _reap_orphaned_request_bundles(self.config)
        reap = getattr(self.runner, "reap", None)
        if callable(reap):
            with contextlib.suppress(Exception):
                reap()

    def run(self, *, once: bool = False) -> None:
        self.config.state_dir.mkdir(parents=True, exist_ok=True)
        self.config.result_dir.mkdir(parents=True, exist_ok=True)
        self.config.queue_dir.mkdir(parents=True, exist_ok=True)
        drain_path = self.config.state_dir / "drain.request"
        status_path = self.config.state_dir / "daemon.status.json"
        started_at = _utc_now()
        status_started = False
        published_config_identity: ConfigIdentity | None = None
        draining_since: float | None = None
        drain_started_at: str | None = None
        drain_timeout_reported = False
        process_pid = os.getpid()

        def drain_flag_state() -> tuple[bool, int | None]:
            try:
                raw_pid = drain_path.read_text(encoding="utf-8").strip()
            except FileNotFoundError:
                return False, None
            except (OSError, UnicodeError):
                return True, None
            try:
                target_pid = int(raw_pid)
            except ValueError:
                return True, None
            return True, target_pid if target_pid > 0 else None

        def drain_requested() -> bool:
            exists, target_pid = drain_flag_state()
            return exists and (target_pid is None or target_pid == process_pid)

        def publish_status(status: str, **details: Any) -> None:
            nonlocal published_config_identity
            identity = self._source_config[0]
            _atomic_write_json(status_path, {
                "pid": os.getpid(),
                "started_at": started_at,
                "status": status,
                "config_identity": ({"sha256": identity.sha256,
                                     "mtime_ns": identity.mtime_ns,
                                     "size_bytes": identity.size_bytes}
                                    if identity is not None else None),
                **details,
            })
            published_config_identity = identity

        def begin_draining() -> None:
            nonlocal draining_since, drain_started_at
            if draining_since is not None:
                return
            draining_since = time.monotonic()
            drain_started_at = _utc_now()
            try:
                publish_status("draining", drain_started_at=drain_started_at)
            except OSError as exc:
                print(
                    f"goalflight-remote-ci: cannot publish drain status: {exc}",
                    file=sys.stderr,
                )

        with DaemonLock(self.config.lock_file):
            try:
                # Owning the daemon lock proves any markers left here belong to
                # a previous daemon generation, whose futures cannot still run.
                for marker in self.config.queue_dir.glob(".*.daemon-future.json"):
                    marker.unlink(missing_ok=True)
                drain_exists, target_pid = drain_flag_state()
                if drain_exists and target_pid != process_pid:
                    drain_path.unlink(missing_ok=True)
                if self.config.pid_file is not None:
                    identity = goalflight_compat.process_start_identity(os.getpid())
                    token = identity.get("start_token") if isinstance(identity, Mapping) else ""
                    _atomic_write_json(self.config.pid_file, {
                        "pid": os.getpid(),
                        "start_token": str(token or ""),
                        "started_at": started_at,
                    })
                publish_status("running")
                status_started = True
                if once:
                    self.poll_once()
                    return
                active: dict[str, tuple[Path, concurrent.futures.Future[dict[str, Any]]]] = {}
                poll_after: dict[str, float] = {}
                worker_count = max(
                    1, sum(box.max_concurrent_seats for box in self.config.boxes.values())
                )
                last_metadata_refresh = time.monotonic()
                with concurrent.futures.ThreadPoolExecutor(max_workers=worker_count) as pool:
                    while True:
                        now = time.monotonic()
                        if now - last_metadata_refresh >= DAEMON_METADATA_REFRESH_SECONDS:
                            last_metadata_refresh = now
                            for metadata_path in (
                                self.config.pid_file, self.config.lock_file, status_path,
                            ):
                                if metadata_path is None:
                                    continue
                                try:
                                    os.utime(metadata_path, None)
                                except OSError as exc:
                                    print(
                                        "goalflight-remote-ci: cannot refresh daemon "
                                        f"metadata timestamp for {metadata_path}: {exc}",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                        self._reap_orphaned()
                        if draining_since is None and drain_requested():
                            begin_draining()
                        if draining_since is None:
                            with contextlib.suppress(ConfigError):
                                self._refresh_source_config()
                            if self._source_config[0] != published_config_identity:
                                with contextlib.suppress(OSError):
                                    publish_status("running")
                        for request_id, (path, future) in list(active.items()):
                            if not future.done():
                                if (self.config.admission_mode != "box"
                                        and not _request_path_has_resident_checkpoint(path)
                                        and not future.running()):
                                    waited = self._queue_waited_seconds(request_id)
                                    queue_wait = self.config.admission.max_wait_seconds
                                    try:
                                        queued_request = json.loads(path.read_text(encoding="utf-8"))
                                        if isinstance(queued_request, Mapping):
                                            queue_wait = _request_admission_wait_seconds(
                                                queued_request, self.config,
                                            )
                                    except (OSError, ValueError):
                                        pass  # Normal request validation reports malformed input.
                                    if (waited >= queue_wait and future.cancel()):
                                        result = self._process_request_after_drain_check(path)
                                        if result.get("_deferred_for_drain") is True:
                                            active.pop(request_id, None)
                                            continue
                                        if result.get("_deferred_for_disk_floor") is True:
                                            active.pop(request_id, None)
                                            poll_after[request_id] = (
                                                time.monotonic() + self.config.poll_seconds
                                            )
                                            continue
                                        self._publish_final_result(path, result)
                                        if _delete_request_checkpoint_files(self.config, path):
                                            self._queued_requests.pop(request_id, None)
                                        active.pop(request_id, None)
                                continue
                            try:
                                result = future.result()
                            except Exception as exc:
                                result = {
                                    "schema": RESULT_SCHEMA, "request_id": request_id,
                                    "status": "ERROR", "error": str(exc),
                                    "finished_at": _utc_now(),
                                }
                            if result.get("_deferred_for_drain") is True:
                                active.pop(request_id, None)
                                continue
                            if result.get("_deferred_for_disk_floor") is True:
                                active.pop(request_id, None)
                                poll_after[request_id] = (
                                    time.monotonic() + self.config.poll_seconds
                                )
                                continue
                            if result.get("_abandoned_request") is True:
                                active.pop(request_id, None)
                                if result.get("pending") is True:
                                    poll_after[request_id] = (
                                        time.monotonic() + self.config.poll_seconds
                                    )
                                continue
                            if _request_is_abandoned(self.config, path):
                                active.pop(request_id, None)
                                reconciliation = self._reconcile_abandoned_request(path)
                                if reconciliation.get("pending") is True:
                                    poll_after[request_id] = (
                                        time.monotonic() + self.config.poll_seconds
                                    )
                                continue
                            if result.get("status") == "SUBMITTED":
                                lease = _remote_queue_lease(result)
                                heartbeat_at = (
                                    lease.get("heartbeat_at")
                                    if isinstance(lease, Mapping) else None
                                )
                                heartbeat_fresh = (
                                    isinstance(lease, Mapping)
                                    and lease.get("state") in {"admitted", "running"}
                                    and isinstance(heartbeat_at, (int, float))
                                    and not isinstance(heartbeat_at, bool)
                                    and -5.0 <= time.time() - heartbeat_at
                                    <= _remote_heartbeat_stale_seconds(self.config)
                                )
                                if (_request_path_has_resident_checkpoint(path)
                                        and heartbeat_fresh):
                                    self._publish_submitted_heartbeat(path, result)
                                active.pop(request_id, None)
                                poll_after[request_id] = (
                                    time.monotonic() + self.config.poll_seconds
                                )
                                continue
                            self._publish_final_result(path, result)
                            if _delete_request_checkpoint_files(self.config, path):
                                self._queued_requests.pop(request_id, None)
                            active.pop(request_id, None)
                        if draining_since is None:
                            for path in self.pending_paths():
                                if drain_requested():
                                    begin_draining()
                                    break
                                if _read_fresh_drain_flag(_drain_flag_path(self.config)) is not None:
                                    break
                                request_id = path.stem
                                self._queue_waited_seconds(request_id)
                                if request_id in active:
                                    continue
                                if time.monotonic() < poll_after.get(request_id, 0.0):
                                    continue
                                if _request_is_abandoned(self.config, path):
                                    active[request_id] = (
                                        path,
                                        pool.submit(self._reconcile_abandoned_request, path),
                                    )
                                    continue
                                result_path = self.config.result_dir / f"{request_id}.json"
                                if self._external_result_is_final(request_id):
                                    self._release_request_snapshots(path)
                                    if _delete_request_checkpoint_files(self.config, path):
                                        self._queued_requests.pop(request_id, None)
                                    else:
                                        poll_after[request_id] = (
                                            time.monotonic() + self.config.poll_seconds
                                        )
                                    continue
                                result = self._new_admission_refusal(path)
                                if result is not None:
                                    if result.get("_deferred_for_config_mismatch") is True:
                                        poll_after[request_id] = (
                                            time.monotonic() + self.config.poll_seconds
                                        )
                                        continue
                                    self._publish_final_result(path, result)
                                    if _delete_request_checkpoint_files(self.config, path):
                                        self._queued_requests.pop(request_id, None)
                                    continue
                                active[request_id] = (
                                    path,
                                    pool.submit(self._process_request_after_drain_check, path),
                                )
                        if draining_since is not None:
                            for path in self.pending_paths():
                                request_id = path.stem
                                if (request_id in active
                                        or time.monotonic() < poll_after.get(request_id, 0.0)
                                        or not _request_is_abandoned(self.config, path)
                                        or not _request_blocks_drain(self.config, path)):
                                    continue
                                active[request_id] = (
                                    path,
                                    pool.submit(self._reconcile_abandoned_request, path),
                                )
                            pending_abandoned = any(
                                _request_is_abandoned(self.config, path)
                                and _request_blocks_drain(self.config, path)
                                for path in self.pending_paths()
                            )
                            if not active and not pending_abandoned:
                                return
                            if (not drain_timeout_reported
                                    and time.monotonic() - draining_since
                                    >= DAEMON_DRAIN_TIMEOUT_SECONDS):
                                drain_timeout_reported = True
                                try:
                                    publish_status(
                                        "draining",
                                        drain_started_at=drain_started_at,
                                        drain_timeout_reported=True,
                                        active_requests=len(active),
                                    )
                                except OSError as exc:
                                    print(
                                        f"goalflight-remote-ci: cannot publish drain timeout status: {exc}",
                                        file=sys.stderr,
                                    )
                                print(
                                    "goalflight-remote-ci: drain timed out after "
                                    f"{DAEMON_DRAIN_TIMEOUT_SECONDS:g}s; still waiting for "
                                    f"{len(active)} in-flight request(s)",
                                    file=sys.stderr,
                                )
                        time.sleep(self.config.poll_seconds)
            finally:
                if status_started:
                    try:
                        publish_status(
                            "stopped",
                            **({"drain_timeout_reported": True}
                               if drain_timeout_reported else {}),
                        )
                    except OSError as exc:
                        print(
                            f"goalflight-remote-ci: cannot publish stopped status: {exc}",
                            file=sys.stderr,
                        )
                if self.config.pid_file is not None:
                    self.config.pid_file.unlink(missing_ok=True)


def daemon_is_running(config: DaemonConfig) -> bool | None:
    if config.pid_file is not None:
        try:
            value = json.loads(config.pid_file.read_text(encoding="utf-8"))
            pid = value.get("pid") if isinstance(value, Mapping) else None
            token = value.get("start_token") if isinstance(value, Mapping) else None
            if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
                if isinstance(token, str) and token:
                    if goalflight_compat.process_identity_matches(pid, token) is True:
                        return True
                else:
                    os.kill(pid, 0)
                    return True
        except (OSError, ValueError, TypeError):
            pass
    try:
        with config.lock_file.open("r") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in {errno.EACCES, errno.EAGAIN}:
                    return True
                return None
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            return False
    except OSError:
        return None


def _load_local_config(path: Path) -> DaemonConfig:
    return load_config(path)


def _local_load() -> tuple[list[float], int]:
    try:
        load = list(os.getloadavg())
    except (AttributeError, OSError):
        load = []
    return load, os.cpu_count() or 1


def _dispatch_waiting() -> bool:
    queue = goalflight_dispatch_paths.dispatch_queue_dir()
    try:
        if any(queue.glob("*.json")) or any(queue.glob("*.json.claimed-*")):
            return True
    except OSError:
        pass
    try:
        return any(record.get("state") == "waiting_capacity"
                   for record in goalflight_ledger.read_records(
                       skip_terminal=True, recent_window_days=1,
                   ))
    except (OSError, ValueError):
        return False


def _git_common_dir(root: Path) -> Path | None:
    try:
        common_dir = Path(_git_output(root, ["rev-parse", "--git-common-dir"], timeout=5))
        if not common_dir.is_absolute():
            common_dir = root / common_dir
        return common_dir.resolve()
    except (RemoteCIError, OSError, ValueError):
        return None


def _same_git_repository(first: Path, second: Path) -> bool:
    first_common = _git_common_dir(first)
    second_common = _git_common_dir(second)
    if first_common is not None and second_common is not None:
        return first_common == second_common
    try:
        return first.resolve() == second.resolve()
    except OSError:
        return False


def _git_repository_id(root: Path) -> str | None:
    config_path = root / ".goal-flight" / "remote-ci.json"
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
        if isinstance(raw, Mapping):
            configured_repo = raw.get("repo")
            if configured_repo in (None, ""):
                return "default"
            if isinstance(configured_repo, str):
                return _safe_id(configured_repo, "repo")
    except (OSError, json.JSONDecodeError, RemoteCIError, ValueError):
        pass

    try:
        remote = _git_output(root, ["config", "--get", "remote.origin.url"], timeout=5)
    except (RemoteCIError, OSError):
        remote = ""
    if remote:
        if "://" in remote:
            remote_path = remote.split("://", 1)[1].partition("/")[2]
        elif ":" in remote and not remote.startswith("/"):
            remote_path = remote.rsplit(":", 1)[-1]
        else:
            remote_path = remote
        name = posixpath.basename(remote_path.rstrip("/"))
        if name.endswith(".git"):
            name = name[:-4]
        if name:
            return name

    common_dir = _git_common_dir(root)
    if common_dir is not None:
        name = common_dir.parent.name if common_dir.name == ".git" else common_dir.name
        if name.endswith(".git"):
            name = name[:-4]
        if name:
            return name
    return None


def _path_is_within(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except (OSError, ValueError):
        return False


def _remote_config_choice_message(reason: str) -> str:
    return (
        f"{reason}; pass --config <path> or set GOALFLIGHT_REMOTE_CI_CONFIG"
    )


def _resolve_wrapper_config(
    explicit_config: Path | None, cwd: Path, repo_root: Path | None,
) -> tuple[Path, str | None]:
    skill_root = Path(__file__).resolve().parent.parent
    skill_config = skill_root / ".goal-flight" / "remote-ci.json"
    skill_repo = _git_repository_id(skill_root)

    if repo_root is None:
        if not _path_is_within(cwd, skill_root):
            raise ConfigError(_remote_config_choice_message(
                "cannot determine the caller repository"
            ))
        caller_repo = skill_repo
    else:
        caller_repo = _git_repository_id(repo_root)

    is_skill_repository = (
        _path_is_within(cwd, skill_root) if repo_root is None
        else _same_git_repository(repo_root, skill_root)
    )
    if caller_repo is None and not is_skill_repository:
        raise ConfigError(_remote_config_choice_message(
            "cannot determine the caller repository"
        ))

    if explicit_config is not None:
        return explicit_config, caller_repo
    env_config = os.environ.get("GOALFLIGHT_REMOTE_CI_CONFIG")
    if env_config is not None:
        return Path(env_config), caller_repo

    if is_skill_repository:
        return skill_config, caller_repo

    caller_config = (
        repo_root / ".goal-flight" / "remote-ci.json" if repo_root is not None else None
    )
    detail = f"no implicit remote-CI config is selected for caller repository {caller_repo!r}"
    if caller_config is not None and caller_config.is_file():
        detail += f" (found {caller_config})"
    raise ConfigError(_remote_config_choice_message(detail))


_SECRET_OUTPUT_KEY = re.compile(
    r"(?:[\w-]*[_-])?(?:token|secret|credentials?|password|passwd)", re.IGNORECASE,
)


def _redact_secrets(value: Any, source: Any = None) -> Any:
    """Collect credentials before projecting or printing any part of a result."""
    secrets: set[str] = set()

    def collect(record: Any) -> None:
        if isinstance(record, Mapping):
            for key, child in record.items():
                if (isinstance(key, str) and _SECRET_OUTPUT_KEY.fullmatch(key)
                        and isinstance(child, str) and len(child) >= 8):
                    secrets.add(child)
                else:
                    collect(child)
        elif isinstance(record, (list, tuple)):
            for child in record:
                collect(child)

    collect(value)
    collect(source)
    ordered = sorted(secrets, key=len, reverse=True)

    def scrub(item: Any) -> Any:
        if isinstance(item, str):
            for secret in ordered:
                item = item.replace(secret, "<redacted>")
            return item
        if isinstance(item, (list, tuple)):
            return [scrub(child) for child in item]
        if isinstance(item, Mapping):
            safe = {scrub(key): scrub(child) for key, child in item.items()
                    if key != "bytes_base64"}
            # The display text may have lost invalid UTF-8 or contained a credential.
            if "bytes_base64" in item and isinstance(safe.get("text"), str):
                safe["bytes_base64"] = base64.b64encode(safe["text"].encode()).decode("ascii")
            tail = safe.get("tail")
            if "sha256" in safe and isinstance(tail, Mapping) and "bytes_base64" in tail:
                safe["sha256"] = hashlib.sha256(tail["text"].encode()).hexdigest()
            return safe
        return item

    return scrub(value)


def _print_remote_result(result: Mapping[str, Any], *, include_result: bool = True) -> None:
    safe_result = _redact_secrets(result)

    def walk(value: Any) -> None:
        if isinstance(value, Mapping):
            streams = value.get("streams")
            if isinstance(streams, Mapping):
                for name in ("stdout", "stderr"):
                    stream = streams.get(name)
                    tail = stream.get("tail") if isinstance(stream, Mapping) else None
                    text = tail.get("text") if isinstance(tail, Mapping) else None
                    if isinstance(text, str) and text:
                        target = sys.stderr if name == "stderr" else sys.stdout
                        print(text, end="" if text.endswith("\n") else "\n", file=target)
            for key, child in value.items():
                if key != "streams":
                    walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)
    walk(safe_result)
    memory_result = _find_memory_limit_result(result)
    if memory_result is not None:
        peak = memory_result.get("peak_footprint_bytes")
        cap = memory_result.get("memory_cap_bytes")
        peak_text = str(peak) if isinstance(peak, int) and not isinstance(peak, bool) else "unknown"
        cap_text = str(cap) if isinstance(cap, int) and not isinstance(cap, bool) else "unknown"
        print(
            f"goalflight-remote-run: memory limit: peak={peak_text} bytes "
            f"cap={cap_text} bytes",
            file=sys.stderr, flush=True,
        )
    if include_result:
        print(json.dumps(safe_result, sort_keys=True), flush=True)


def _remote_queue_lease(value: Any) -> Mapping[str, Any] | None:
    if not isinstance(value, Mapping):
        return None
    for name in ("candidate", "base"):
        outcome = value.get(name)
        lease = outcome.get("lease") if isinstance(outcome, Mapping) else None
        if isinstance(lease, Mapping):
            return lease
    return None


def _print_remote_run_progress(
    result_path: Path, request_id: str, arm_names: Sequence[str],
    elapsed_seconds: float,
) -> None:
    result: Mapping[str, Any] = {}
    try:
        loaded = json.loads(result_path.read_text(encoding="utf-8"))
        if isinstance(loaded, Mapping) and loaded.get("request_id") == request_id:
            result = loaded
    except (OSError, UnicodeError, json.JSONDecodeError):
        pass
    elapsed = f"{max(0.0, elapsed_seconds):g}s"
    for arm_name in arm_names:
        outcome = result.get(arm_name)
        outcome = outcome if isinstance(outcome, Mapping) else {}
        lease = outcome.get("lease")
        lease = lease if isinstance(lease, Mapping) else {}
        box = lease.get("box")
        state = lease.get("state")
        heartbeat_at = lease.get("heartbeat_at")
        if not isinstance(box, str) or not box:
            box = "unknown"
        if not isinstance(state, str) or not state:
            state = str(outcome.get("status") or "not-reported")
        if (isinstance(heartbeat_at, (int, float))
                and not isinstance(heartbeat_at, bool)):
            heartbeat_age = f"{time.time() - heartbeat_at:g}s"
        else:
            heartbeat_age = "unknown"
        print(_redact_secrets(
            f"goalflight-remote-run: request={request_id} arm={arm_name} "
            f"box={box} lease_state={state} heartbeat_age={heartbeat_age} "
            f"elapsed={elapsed}", result,
        ), file=sys.stderr, flush=True)


def _print_queue_progress(
    config: DaemonConfig, request_path: Path, request_id: str,
    waited_seconds: float, daemon_live: bool | None,
    result: Mapping[str, Any] | None, deadline: float,
) -> None:
    request: Mapping[str, Any] = {}
    try:
        loaded = json.loads(request_path.read_text(encoding="utf-8"))
        if isinstance(loaded, Mapping):
            request = loaded
    except (OSError, json.JSONDecodeError):
        pass
    resident = request.get("_resident")
    arms = resident.get("arms") if isinstance(resident, Mapping) else None
    arm = next((value for value in arms.values() if isinstance(value, Mapping)), {}) \
        if isinstance(arms, Mapping) else {}
    outcomes = [result.get(name) for name in ("candidate", "base")
                if isinstance(result, Mapping) and isinstance(result.get(name), Mapping)]
    lease = next((outcome["lease"] for outcome in outcomes
                  if isinstance(outcome.get("lease"), Mapping)), None)
    box = (
        lease.get("box") if isinstance(lease, Mapping) else None
    ) or arm.get("box") or request.get("box")
    box_name = box if isinstance(box, str) and box in config.boxes else None
    queue = sorted(
        (path for path in config.queue_dir.glob("*.json")
         if not path.name.startswith(".")
         and not path.name.endswith(".local.json")),
        key=lambda path: path.name,
    )
    index = next((position for position, path in enumerate(queue, 1)
                  if path.stem == request_id), None)
    position = f"{index}/{len(queue)}" if index is not None else "unknown"
    if isinstance(lease, Mapping):
        state = str(lease.get("state") or "submitted")
        ticket = lease.get("ticket")
        if isinstance(ticket, int) and not isinstance(ticket, bool):
            state += f" ticket={ticket}"
    else:
        state = str(arm.get("phase") or "waiting-for-daemon")
    daemon = "running" if daemon_live is True else "stopped" if daemon_live is False else "unknown"
    runner = RemoteRunner(config)
    targets = [box_name] if box_name else sorted(runner.nodes)

    def probe(name: str) -> str:
        node = runner.nodes[name]
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return f"{name}:unknown"
        try:
            measured = node.call(
                "health", _transport_timeout=min(REMOTE_HEALTH_PROBE_TIMEOUT_SECONDS, remaining),
            )
        except RemoteCIError:
            return f"{name}:unknown"
        measured = _redact_secrets(measured)
        if _health_is_cordoned(measured):
            reason = measured.get("reason")
            return (
                f"{name}:cordoned"
                + (f",reason={reason}" if isinstance(reason, str) and reason.strip() else "")
            )
        if isinstance(measured, Mapping) and measured.get("status") == "unknown":
            return f"{name}:unknown"
        if isinstance(measured, Mapping) and measured.get("status") == "unhealthy":
            reason = measured.get("reason")
            details = ["unhealthy"]
            if isinstance(reason, str) and reason.strip():
                details.append(f"reason={reason}")
            return f"{name}:" + ",".join(details)
        load = measured.get("load") if isinstance(measured, Mapping) else None
        hostname = load.get("hostname") if isinstance(load, Mapping) else None
        expected = node.box.expected_hostname
        healthy = (
            isinstance(hostname, str) and bool(hostname.strip())
            and RemoteRunner._normalize_hostname(hostname)
            == RemoteRunner._normalize_hostname(expected)
        )
        status = "healthy" if healthy else "identity-mismatch"
        load1 = load.get("load1") if isinstance(load, Mapping) else None
        tokens = measured.get("tokens") if isinstance(measured, Mapping) else None
        free = tokens.get("free") if isinstance(tokens, Mapping) else None
        details = [status]
        if isinstance(hostname, str):
            details.append(f"host={hostname}")
        if isinstance(load1, (int, float)) and not isinstance(load1, bool):
            details.append(f"load1={load1:g}")
        if isinstance(free, int) and not isinstance(free, bool):
            details.append(f"free={free}")
        return f"{name}:" + ",".join(details)

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, len(targets)), thread_name_prefix="remote-ci-progress",
    ) as probes:
        health = ";".join(probes.map(probe, targets))
    destination = box_name or "unassigned"
    health_label = f"box_health={health or 'unknown'}" if box_name else f"pool_health={health or 'unknown'}"
    print(_redact_secrets(
        f"goalflight-remote-run: request={request_id} state={state} "
        f"age={waited_seconds:.0f}s controller_queue={position} daemon={daemon} "
        f"box={destination} {health_label}", (request, result),
    ), file=sys.stderr, flush=True)


def _expired_queue_without_execution(value: Any) -> bool:
    if isinstance(value, Mapping):
        candidate = value.get("candidate")
        lease = candidate.get("lease") if isinstance(candidate, Mapping) else None
        completed = lease.get("result") if isinstance(lease, Mapping) else None
        if (isinstance(completed, Mapping)
                and completed.get("status") == "expired"
                and completed.get("command_started") is not True):
            return True
    return False


def _find_memory_limit_result(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        if value.get("status") == "MEMORY_LIMIT":
            return value
        for child in value.values():
            found = _find_memory_limit_result(child)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _find_memory_limit_result(child)
            if found is not None:
                return found
    return None


def _remote_returncode(result: Mapping[str, Any], *, exit_only: bool = False) -> int:
    status = str(result.get("status", "")).upper()
    hostnames = []
    for name in ("base", "candidate"):
        arm = result.get(name)
        receipt = arm.get("receipt") if isinstance(arm, Mapping) else None
        hostname = receipt.get("hostname") if isinstance(receipt, Mapping) else None
        hostnames.append(hostname if isinstance(hostname, str) and hostname else None)
    if (hostnames[0] is not None and hostnames[1] is not None
            and hostnames[0] != hostnames[1]):
        return REMOTE_UNAVAILABLE_EXIT
    if status == "INVALID_EVIDENCE":
        return REMOTE_UNAVAILABLE_EXIT
    if status == "MEMORY_LIMIT" or _find_memory_limit_result(result) is not None:
        return 1
    if result.get("fallback_reason") == "missing-output" or _result_has_missing_output(result):
        return REMOTE_UNAVAILABLE_EXIT
    codes: list[int] = []
    red_receipt = False
    found_receipt = False
    for key in ("candidate", "base"):
        value = result.get(key)
        if not isinstance(value, Mapping):
            continue
        arm_status = str(value.get("status", "")).lower()
        if arm_status and arm_status not in {"green", "pass", "passed"}:
            red_receipt = True
        receipt_value = value.get("receipt")
        if isinstance(receipt_value, Mapping):
            found_receipt = True
            try:
                receipt = parse_receipt(receipt_value)
            except ReceiptError:
                red_receipt = True
            else:
                red_receipt = red_receipt or not _receipt_is_green(receipt, exit_only=exit_only)
        elif status == "GREEN":
            red_receipt = True
        code = value.get("returncode")
        if isinstance(code, int) and not isinstance(code, bool):
            codes.append(code)
        nested = value.get("candidate")
        if isinstance(nested, Mapping):
            code = nested.get("returncode")
            if isinstance(code, int) and not isinstance(code, bool):
                codes.append(code)
    if status == "GREEN" and not found_receipt:
        red_receipt = True
    if status == "RED" or red_receipt:
        return next((code for code in codes if code != 0), 1)
    if status == "GREEN" and codes:
        return codes[0]
    value = result.get("returncode")
    return value if isinstance(value, int) and not isinstance(value, bool) else 2


def _zero_test_node_arms(result: Mapping[str, Any]) -> list[str]:
    empty: list[str] = []
    for name in ("candidate", "base"):
        outcome = result.get(name)
        receipt_value = outcome.get("receipt") if isinstance(outcome, Mapping) else None
        if not isinstance(receipt_value, Mapping):
            continue
        try:
            receipt = parse_receipt(receipt_value)
        except ReceiptError:
            continue
        if receipt.has_test_counts and not _receipt_has_test_nodes(receipt):
            empty.append(name)
    return empty


def _zero_test_node_failure_message(result: Mapping[str, Any], arms: Sequence[str]) -> str:
    details: list[str] = []
    for name in arms:
        outcome = result.get(name)
        receipt_value = outcome.get("receipt") if isinstance(outcome, Mapping) else None
        if not isinstance(receipt_value, Mapping):
            continue
        try:
            receipt = parse_receipt(receipt_value)
        except ReceiptError:
            continue
        details.append(
            f"{name}: status={receipt.status} returncode={receipt.returncode} "
            f"passed={receipt.passed} failed={receipt.failed} skipped={receipt.skipped} "
            f"errors={receipt.errors}"
        )
    return (
        "goalflight-remote-run: harness failure: no verified pytest test-node count was recorded for "
        f"{', '.join(arms)} "
        f"({'; '.join(details) or ', '.join(arms)})"
    )


def _matched_pair_summary(result: Mapping[str, Any], result_path: Path) -> dict[str, Any]:
    arms: dict[str, Any] = {}
    measured_hostnames: dict[str, str | None] = {}
    for name in ("base", "candidate", "base_recheck"):
        arm = result.get(name)
        if name == "base_recheck" and not isinstance(arm, Mapping):
            continue
        arm = arm if isinstance(arm, Mapping) else {}
        receipt = arm.get("receipt")
        receipt = receipt if isinstance(receipt, Mapping) else {}
        lease = arm.get("lease")
        lease = lease if isinstance(lease, Mapping) else {}
        hostname = receipt.get("hostname")
        measured_hostnames[name] = (
            hostname if isinstance(hostname, str) and hostname else None
        )
        try:
            has_test_counts = parse_receipt(receipt).has_test_counts
        except ReceiptError:
            has_test_counts = False
        summary = {
            "status": arm.get("status"),
            "returncode": arm.get("returncode"),
            "box_id": receipt.get("box_id") or lease.get("box") or lease.get("box_id"),
        }
        if has_test_counts:
            summary["counts"] = {
                key: int(receipt.get(key, 0))
                for key in ("passed", "failed", "skipped")
                if isinstance(receipt.get(key, 0), int)
            }
        if receipt:
            summary["receipt"] = dict(receipt)
        if arm.get("recorded_request_id"):
            summary["recorded_request_id"] = arm["recorded_request_id"]
        missing_reason = _missing_output_reason(arm)
        if missing_reason is not None:
            summary["missing_output_reason"] = missing_reason
        elif isinstance(arm.get("error"), str):
            summary["error"] = arm["error"]
        arms[name] = summary
    base_hostname = measured_hostnames["base"]
    candidate_hostname = measured_hostnames["candidate"]
    hostname_mismatch = (
        base_hostname is not None and candidate_hostname is not None
        and base_hostname != candidate_hostname
    )
    invalid_evidence_reason = (
        f"matched-pair hostnames differ: base={base_hostname}, "
        f"candidate={candidate_hostname}"
        if hostname_mismatch else None
    )
    box_id = result.get("box_id")
    if not isinstance(box_id, str) or not box_id:
        base_box = arms["base"].get("box_id")
        candidate_box = arms["candidate"].get("box_id")
        box_id = base_box if isinstance(base_box, str) and base_box == candidate_box else None
    if hostname_mismatch:
        box_id = None
    return {
        "status": (
            "INVALID_EVIDENCE" if hostname_mismatch else result.get("status")
        ),
        "box_id": box_id,
        "base": arms["base"],
        "candidate": arms["candidate"],
        "measured_hostnames": measured_hostnames,
        "new_failure_node_ids": sorted(str(value) for value in result.get("new_failure_node_ids", [])),
        "fixed_failure_node_ids": sorted(str(value) for value in result.get("fixed_failure_node_ids", [])),
        "absent_at_base_node_ids": sorted(
            str(value) for value in result.get("absent_at_base_node_ids", [])
        ),
        "rechecks": result.get("rechecks", {}),
        **({"base_recheck": arms["base_recheck"]} if "base_recheck" in arms else {}),
        "result_path": str(result_path),
        **({"fallback_reason": result["fallback_reason"]}
           if isinstance(result.get("fallback_reason"), str) else {}),
        **({"invalid_evidence_reason": invalid_evidence_reason}
           if invalid_evidence_reason else {}),
        **({"error": result["error"]}
           if isinstance(result.get("error"), str) else
           {"error": invalid_evidence_reason} if invalid_evidence_reason else {}),
    }


def _emit_matched_pair_result(
    result: Mapping[str, Any], result_path: Path, *, json_output: bool,
) -> dict[str, Any]:
    summary = _matched_pair_summary(result, result_path)
    safe_summary = _redact_secrets(summary, result)
    if json_output:
        print(json.dumps(safe_summary, sort_keys=True), flush=True)
    else:
        _print_matched_pair_summary(safe_summary)
    return summary


def _print_matched_pair_summary(summary: Mapping[str, Any]) -> None:
    print(f"matched-pair status: {summary.get('status')}")
    print(f"matched-pair box: {summary.get('box_id')}")
    if summary.get("invalid_evidence_reason"):
        print(f"invalid evidence: {summary['invalid_evidence_reason']}")
    elif summary.get("error"):
        print(f"error: {summary['error']}")
    if summary.get("fallback_reason") == "pair-not-placed":
        print(f"result: {summary.get('result_path')}")
        return
    for name in ("base", "candidate", "base_recheck"):
        if name not in summary:
            continue
        arm = summary.get(name, {})
        arm = arm if isinstance(arm, Mapping) else {}
        detail = (
            f"{name}: status={arm.get('status')} returncode={arm.get('returncode')} "
            f"box={arm.get('box_id')}"
        )
        counts = arm.get("counts")
        if isinstance(counts, Mapping):
            detail += (
                f" pass={counts.get('passed', 0)} fail={counts.get('failed', 0)}"
                f" skipped={counts.get('skipped', 0)}"
            )
        if arm.get("recorded_request_id"):
            detail += f" recorded_request_id={arm['recorded_request_id']}"
        if arm.get("missing_output_reason"):
            detail += f" missing_output_reason={arm['missing_output_reason']}"
        elif arm.get("error"):
            detail += f" error={arm['error']}"
        print(detail)
    print(f"candidate-only failures: {', '.join(summary.get('new_failure_node_ids', [])) or '(none)'}")
    print(f"fixed failures: {', '.join(summary.get('fixed_failure_node_ids', [])) or '(none)'}")
    if summary.get("absent_at_base_node_ids"):
        print(f"absent at base: {', '.join(summary['absent_at_base_node_ids'])}")
    for node_id, value in summary.get("rechecks", {}).items():
        print(f"recheck {node_id}: {value.get('classification')}")
    print(f"result: {summary.get('result_path')}")


def wrapper_main(argv: Sequence[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    command_separator = arguments.index("--") if "--" in arguments else len(arguments)
    parser = argparse.ArgumentParser(prog="goalflight-remote-run")
    parser.add_argument("--kind", choices=("gate",), default="gate")
    parser.add_argument("--cmd-id", required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument(
        "--remote-hosts", default=os.environ.get("GOALFLIGHT_REMOTE_HOSTS"),
        help="comma-separated configured box names to allow (GOALFLIGHT_REMOTE_HOSTS)",
    )
    parser.add_argument(
        "--deny-hosts", default=os.environ.get("GOALFLIGHT_DENY_HOSTS"),
        help="comma-separated configured box names to deny (GOALFLIGHT_DENY_HOSTS)",
    )
    parser.add_argument("--pair", action="store_true")
    parser.add_argument("--base")
    parser.add_argument("--fresh-base", action="store_true")
    parser.add_argument("--recheck", type=int, default=0)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(arguments)
    local_command = list(args.command)
    if local_command and local_command[0] == "--":
        local_command = local_command[1:]
    if not local_command:
        parser.error("a local command is required after --")
    if args.pair and not args.base:
        parser.error("--pair requires --base <commit>")
    if not args.pair and (args.base is not None or args.recheck or args.json):
        parser.error("--base, --recheck, and --json require --pair")
    if not args.pair and args.fresh_base:
        parser.error("--fresh-base requires --pair")
    if args.recheck < 0:
        parser.error("--recheck must be a non-negative integer")
    if args.recheck > 5:
        parser.error("--recheck must be at most 5")
    requested_base = args.base
    if args.pair and requested_base is not None:
        if not re.fullmatch(r"[0-9a-fA-F]{4,64}", requested_base):
            parser.error(f"--base must be a hexadecimal commit SHA, got {requested_base!r}")
    if args.pair and re.fullmatch(r"[0-9a-fA-F]{4,39}", requested_base or ""):
        try:
            args.base = _git_output(
                Path.cwd().resolve(), ["rev-parse", "--verify", f"{requested_base}^{{commit}}"],
            ).lower()
        except (RemoteCIError, OSError) as exc:
            parser.error(f"cannot resolve --base {requested_base!r} to a commit: {exc}")
        if not args.base.startswith(requested_base.lower()):
            parser.error(f"resolved --base does not match requested prefix {requested_base!r}")
    try:
        command_id = _safe_id(args.cmd_id, "cmd-id")
    except ConfigError as exc:
        parser.error(str(exc))
    request_id = uuid.uuid4().hex
    attempt_id = uuid.uuid4().hex
    cwd = Path.cwd().resolve()
    dirty: bool | None = None
    repo_root: Path | None = None
    snapshot_deadline = time.monotonic() + SNAPSHOT_SETUP_TIMEOUT_SECONDS
    try:
        repo_root = Path(_git_output(
            cwd, ["rev-parse", "--show-toplevel"], deadline=snapshot_deadline,
        )).resolve()
        cwd_relative = cwd.relative_to(repo_root).as_posix()
    except (RemoteCIError, OSError, ValueError) as exc:
        if repo_root is None and not _path_is_within(
            cwd, Path(__file__).resolve().parent.parent,
        ):
            print(
                "goalflight-remote-run: "
                + _remote_config_choice_message("cannot determine the caller repository"),
                file=sys.stderr,
            )
            return 2
        print(f"goalflight-remote-run: {exc}", file=sys.stderr)
        return 2
    snapshot_budget_remaining = max(0.0, snapshot_deadline - time.monotonic())
    try:
        config_path, caller_repo = _resolve_wrapper_config(args.config, cwd, repo_root)
    except ConfigError as exc:
        print(f"goalflight-remote-run: {exc}", file=sys.stderr)
        return 2
    spool_raw = str(os.environ.get("GOALFLIGHT_REMOTE_CI_SPOOL_DIR") or "").strip()
    spool_error = (
        os.environ.get("GOALFLIGHT_REMOTE_CI_SPOOL_ERROR") == "spool-unavailable"
    )
    spool = Path(spool_raw).expanduser() if spool_raw else goalflight_dispatch_paths.remote_ci_spool_dir()
    request_dir = spool / "requests"
    result_dir = spool / "results"
    config: DaemonConfig | None = None
    config_error: str | None = None
    route_reason = "configuration-unavailable"
    try:
        config = _load_local_config(config_path)
        if caller_repo is not None and config.repo != caller_repo:
            print(
                "goalflight-remote-run: "
                + _remote_config_choice_message(
                    f"config repo {config.repo!r} does not match caller repository "
                    f"{caller_repo!r}"
                ),
                file=sys.stderr,
            )
            return 2
        if spool_raw and (
            config.queue_dir.resolve(strict=False) != request_dir.resolve(strict=False)
            or config.result_dir.resolve(strict=False) != result_dir.resolve(strict=False)
        ):
            raise ConfigError("invalid-spool-layout")
        request_dir = config.queue_dir
        result_dir = config.result_dir
    except (OSError, RemoteCIError, ValueError) as exc:
        config_error = str(exc)

    snapshot_deadline = time.monotonic() + snapshot_budget_remaining
    try:
        head_sha, expected_snapshot_sha, dirty = _worktree_snapshot_identity(
            repo_root, deadline=snapshot_deadline,
            policy_cache_dir=config.state_dir if config is not None else None,
        )
        candidate_sha = head_sha
    except (RemoteCIError, OSError, ValueError) as exc:
        if dirty is not True:
            try:
                dirty = bool(_worktree_status(
                    repo_root, deadline=snapshot_deadline,
                )) or _worktree_index_hides_changes(
                    repo_root, deadline=snapshot_deadline,
                )
            except (RemoteCIError, OSError):
                pass
        denied_write = isinstance(exc, PermissionError) or any(
            message in str(exc).casefold()
            for message in ("operation not permitted", "permission denied", "read-only file system")
        )
        if dirty is True and denied_write:
            print(
                "goalflight-remote-run: read-only dispatch with uncommitted changes cannot submit; "
                "commit or run from a writable worker",
                file=sys.stderr,
            )
            return 2
        print(f"goalflight-remote-run: {exc}", file=sys.stderr)
        return 2

    queued_request: Path | None = None

    def remote_unavailable(
        reason: str, *, error: str | None = None,
        snapshot_info: Mapping[str, Any] | None = None,
    ) -> int:
        metadata = snapshot_info if isinstance(snapshot_info, Mapping) else {}
        error_text = error.strip() if isinstance(error, str) and error.strip() else reason
        retry_guidance = "retry remotely; do not run tests locally on the laptop"
        if retry_guidance not in error_text.casefold():
            error_text = f"{error_text}; {retry_guidance}"
        receipt = {
            "schema": RECEIPT_SCHEMA,
            "request_id": request_id,
            "hostname": socket.gethostname(),
            "status": "fail",
            "returncode": REMOTE_UNAVAILABLE_EXIT,
            "passed": 0,
            "failed": 0,
            "errors": 0,
            "failing_node_ids": [],
            "collection_import_errors": [],
            "first_error_lines": [],
            "project_id": config.repo if config else None,
            "policy_outcome": "failed",
            "route": "remote-unavailable",
            "route_reason": route_reason,
            "fallback_reason": reason,
            "error": error_text,
            "head_sha": metadata.get("head_sha", head_sha),
            "snapshot_sha": metadata.get("snapshot_sha", candidate_sha if not dirty else None),
            "dirty": metadata.get("dirty", dirty),
            "command_id": command_id,
        }
        print(json.dumps(_redact_secrets(receipt), sort_keys=True), flush=True)
        return REMOTE_UNAVAILABLE_EXIT

    def fallback_remote(
        reason: str, *, error: str | None = None,
        snapshot_info: Mapping[str, Any] | None = None,
        remote_ticket_accepted: bool | None = None,
    ) -> int:
        nonlocal queued_request
        if args.pair:
            return remote_unavailable(reason, error=error, snapshot_info=snapshot_info)
        if queued_request is not None:
            if (remote_ticket_accepted is True
                    and reason in {
                        "candidate-killed-by-deadline", "base-killed-by-deadline",
                        "remote-result-deadline",
                    }):
                return remote_unavailable(
                    reason,
                    error=(f"request {request_id}: {error or reason}; "
                           "the remote node had accepted ownership"),
                    snapshot_info=snapshot_info,
                )
            return remote_unavailable(
                "remote-ownership-unresolved",
                error=f"request {request_id}: {error or reason}; local execution refused after submission",
                snapshot_info=snapshot_info,
            )
        if (config is None and config_error
                and config_error.startswith(f"{PROFILE_ENV_UNAVAILABLE_REASON}:")):
            return remote_unavailable(
                PROFILE_ENV_UNAVAILABLE_REASON,
                error=config_error,
                snapshot_info=snapshot_info,
            )
        return remote_unavailable(reason, error=error, snapshot_info=snapshot_info)

    def report_validation_refusal(exc: Exception) -> int:
        print(f"goalflight-remote-run: {exc}", file=sys.stderr)
        if (isinstance(exc, ProfileIneligible)
                and exc.fallback_reason == "command-outside-profile-grammar"):
            print(
                f"Accepted profiled command grammar: {_PROFILE_COMMAND_GRAMMAR}",
                file=sys.stderr,
            )
        return 2

    force_local = os.environ.get("GOALFLIGHT_REMOTE_CPU_ROUTE", "").strip().lower() == "local"
    load, cores = _local_load()
    waiting = _dispatch_waiting()
    heavy = config is not None and command_id in config.runner.heavy_command_ids
    pressure_reason = (
        "dispatch-queue-pressure" if waiting
        else "laptop-load-pressure" if load and load[0] > cores
        else None
    )
    if force_local:
        route_reason = "forced-local"
    elif heavy:
        route_reason = "heavy-command-allowlist"
    elif pressure_reason:
        route_reason = pressure_reason
    else:
        route_reason = "laptop-idle"
    if force_local:
        route_reason = "policy-requires-remote"
    if args.pair and force_local:
        return remote_unavailable(
            "forced-local", error="matched-pair requests require a remote Studio",
        )
    if config_error and (config is not None or config_path.exists()):
        if config_error.startswith(f"{PROFILE_ENV_UNAVAILABLE_REASON}:"):
            return remote_unavailable(PROFILE_ENV_UNAVAILABLE_REASON, error=config_error)
        print(f"goalflight-remote-run: invalid remote-CI config: {config_error}", file=sys.stderr)
        return 2
    if config is None and config_error:
        return remote_unavailable("configuration-unavailable", error=config_error)
    command_override = (
        config.runner.command_overrides.get(command_id) if config is not None else None
    )
    caller_pytest_reason = (
        "pytest-addopts-set" if os.environ.get("PYTEST_ADDOPTS")
        else "pytest-plugins-set" if os.environ.get("PYTEST_PLUGINS")
        else None
    )
    if (config is not None and config.profile_enabled and caller_pytest_reason
            and command_id not in config.runner.command_profiles
            and not (command_override and command_override.command is not None)):
        return fallback_remote(caller_pytest_reason)
    remote_command = list(local_command)
    exit_only = bool(command_override and command_override.exit_only)
    if (config is not None and config.profile_enabled
            and config.runner.pytest_workers_cap is not None
            and not (command_override and (
                command_override.whole_suite or command_override.command is not None
            ))):
        try:
            remote_command = list(_cap_profile_pytest_workers(
                remote_command, config.runner.pytest_workers_cap,
                label="profiled command", config=False,
            ))
        except ProfileIneligible as exc:
            return report_validation_refusal(exc)
    payload = {
        "schema": REQUEST_SCHEMA,
        "request_id": request_id,
        "attempt_id": attempt_id,
        "project_id": config.repo,
        "kind": "gate",
        "command_id": command_id,
        "command": remote_command,
        **({"base_sha": args.base, "recheck": args.recheck} if args.pair else {}),
        **({"fresh_base": True} if args.fresh_base else {}),
        "repo_root": str(repo_root),
        "cwd_relative": "" if cwd_relative == "." else cwd_relative,
        "caller_env": {name: os.environ[name] for name in REMOTE_ENV_ALLOWLIST if name in os.environ},
        "receipt_metadata": {
            target: os.environ[source]
            for source, target in (
                ("GOALFLIGHT_DISPATCH_ID", "dispatch_id"),
                ("GOALFLIGHT_CONTROLLER_LABEL", "controller_label"),
            )
            if os.environ.get(source)
        },
        "caller_identity": goalflight_compat.process_start_identity(os.getpid()),
        "head_sha": head_sha,
        "snapshot_sha": expected_snapshot_sha,
        "dirty": dirty,
    }
    if args.remote_hosts:
        payload["box_set"] = [name.strip() for name in args.remote_hosts.split(",")]
    if args.deny_hosts:
        payload["deny_hosts"] = [name.strip() for name in args.deny_hosts.split(",")]
    try:
        validated_request = validate_request(payload, config)
    except (OSError, RemoteCIError) as exc:
        return report_validation_refusal(exc)

    box_set = validated_request.get("box_set", ())
    pinned_pair_box = box_set[0] if args.pair and len(box_set) == 1 else None
    if spool_error:
        return fallback_remote("spool-unavailable")

    client_budget_started = time.monotonic()
    executions = 2 if args.pair else 1
    result_deadline = client_budget_started + _remote_result_budget_seconds(
        config, executions=executions, command_id=command_id,
    )
    queue_deadline = min(
        result_deadline,
        client_budget_started + _command_queue_wait_seconds(config, command_id),
    )
    initial_daemon_state = daemon_is_running(config)
    if initial_daemon_state is False:
        return fallback_remote(
            "daemon-unavailable" if not config_error else config_error,
        )
    if initial_daemon_state is None:
        last_daemon_state = initial_daemon_state
        while time.monotonic() < queue_deadline:
            last_daemon_state = daemon_is_running(config)
            if last_daemon_state is True:
                break
            time.sleep(min(config.poll_seconds, 0.2, max(0.0, queue_deadline - time.monotonic())))
        else:
            if last_daemon_state is False:
                return remote_unavailable("daemon-unavailable")
            return remote_unavailable(
                "daemon-liveness-unknown",
                error="could not verify daemon liveness from the PID file or daemon lock",
            )

    def report_config_identity_mismatch(
        file_identity: ConfigIdentity, daemon_identity: Any,
    ) -> None:
        daemon_fields = daemon_identity if isinstance(daemon_identity, Mapping) else {}
        print(
            "goalflight-remote-run: waiting for daemon config reload; "
            f"file sha={file_identity.sha256} mtime_ns={file_identity.mtime_ns} "
            f"size={file_identity.size_bytes}; daemon "
            f"sha={daemon_fields.get('sha256')} "
            f"mtime_ns={daemon_fields.get('mtime_ns')} "
            f"size={daemon_fields.get('size_bytes')}",
            file=sys.stderr, flush=True,
        )

    try:
        config_identity_ready = _wait_for_daemon_config_identity(
            config, timeout_seconds=max(0.0, queue_deadline - time.monotonic()),
            on_mismatch=report_config_identity_mismatch,
        )
    except ConfigError as exc:
        return report_validation_refusal(exc)
    if not config_identity_ready:
        return remote_unavailable(
            "daemon-config-changed-restart-required",
            error="daemon config identity still differs from the file at the request deadline",
        )

    source_name: str | None = None
    try:
        payload["_admission_deadline"] = queue_deadline
        source_path = _create_client_request_source(payload, config)
        source_name = str(source_path)
        # Publication may succeed before submit_request raises (for example,
        # directory fsync can fail). Treat the entire submission as ambiguous.
        queued_request = config.queue_dir / f"{request_id}.json"
        queued_request = submit_request(Path(source_name), config)
    except (OSError, RemoteCIError) as exc:
        if pinned_pair_box is not None and isinstance(exc, DrainWaitExpired):
            print(f"goalflight-remote-run: {pinned_pair_box}: {exc}", file=sys.stderr)
            return 75
        return fallback_remote(f"spool-unavailable: {exc}")
    finally:
        if source_name:
            Path(source_name).unlink(missing_ok=True)
    result_wait_started = client_budget_started
    heartbeat_result_deadline = result_deadline
    counted_rechecks = 0
    deadline = result_deadline
    next_run_progress_at = (
        result_wait_started + REMOTE_RUN_VISIBILITY_INTERVAL_SECONDS
    )
    next_progress_at = (result_wait_started + 30.0
                        if config.admission_mode == "box" else float("inf"))
    remote_ticket_accepted: bool | None = None
    config_identity_mismatch_reported = False
    terminal_statuses = frozenset({
        "ERROR", "GREEN", "LOCAL_FALLBACK_REQUIRED", "PROJECT_MISMATCH",
        "RED", "REMOTE_UNAVAILABLE",
    })
    last_result_issue: str | None = None

    with _cancel_request_on_signals(config, request_id):
        result_path = result_dir / f"{request_id}.json"
        print(
            f"goalflight-remote-run: spooled request={request_id} "
            f"result={result_path}",
            file=sys.stderr, flush=True,
        )
        while True:
            now = time.monotonic()
            if queued_request is not None:
                try:
                    identity_mismatch = _daemon_config_identity_mismatch(config)
                except ConfigError as exc:
                    return report_validation_refusal(exc)
                if identity_mismatch is None:
                    config_identity_mismatch_reported = False
                else:
                    file_identity, daemon_identity = identity_mismatch
                    if not config_identity_mismatch_reported:
                        report_config_identity_mismatch(file_identity, daemon_identity)
                        config_identity_mismatch_reported = True
            result: Mapping[str, Any] | None = None
            if result_path.is_file():
                try:
                    candidate_result = json.loads(result_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    candidate_result = None
                issue = None
                if not isinstance(candidate_result, Mapping):
                    issue = "result is not an object"
                elif candidate_result.get("request_id") != request_id:
                    issue = f"result request id {candidate_result.get('request_id')!r} does not match"
                else:
                    result_attempt = candidate_result.get("attempt_id")
                    if (attempt_id is not None and result_attempt is not None
                            and result_attempt != attempt_id):
                        issue = "result attempt id does not match this request"
                    if (candidate_result.get("project_id") is not None
                            and candidate_result.get("project_id") != config.repo
                            and issue is None):
                        issue = f"result project {candidate_result.get('project_id')!r} does not match"
                    for field, expected_sha in (
                        ("base_sha", args.base if args.pair else None),
                        ("candidate_sha", candidate_sha),
                    ):
                        actual_sha = candidate_result.get(field)
                        if (issue is None and expected_sha is not None and actual_sha is not None
                                and (not isinstance(actual_sha, str)
                                     or actual_sha.casefold() != expected_sha.casefold())):
                            issue = f"result {field} does not match this request"
                    for arm_name, expected_sha in (
                        ("base", args.base if args.pair else None),
                        ("candidate", candidate_sha),
                    ):
                        arm_result = candidate_result.get(arm_name)
                        if issue is not None or not isinstance(arm_result, Mapping):
                            continue
                        if arm_result.get("arm") not in (None, arm_name):
                            issue = f"result {arm_name} arm identity does not match"
                            continue
                        for field, arm_sha in (
                            ("sha", expected_sha),
                            ("candidate_sha", candidate_sha),
                        ):
                            actual_sha = arm_result.get(field)
                            if (arm_sha is not None and actual_sha is not None
                                    and (not isinstance(actual_sha, str)
                                         or actual_sha.casefold() != arm_sha.casefold())):
                                issue = f"result {arm_name} {field} does not match this request"
                                break
                if issue is not None:
                    if issue != last_result_issue:
                        print(_redact_secrets(
                            f"goalflight-remote-run: request={request_id} ignoring foreign result: {issue}", candidate_result,
                        ), file=sys.stderr, flush=True)
                    last_result_issue = issue
                else:
                    result = candidate_result
            if result is not None and _find_memory_limit_result(result) is not None:
                _print_remote_result(result)
                return 1
            status = result.get("status") if result is not None else None
            if isinstance(status, str) and status in terminal_statuses:
                if status == "PROJECT_MISMATCH":
                    if args.pair:
                        _emit_matched_pair_result(
                            result, result_path, json_output=args.json,
                        )
                        return REMOTE_UNAVAILABLE_EXIT
                    _print_remote_result(result)
                    return _remote_returncode(result)
                if status == "LOCAL_FALLBACK_REQUIRED":
                    reason = str(result.get("fallback_reason") or "remote-capacity-unavailable")
                    error = result.get("error")
                    if args.pair:
                        _emit_matched_pair_result(
                            result, result_path, json_output=args.json,
                        )
                        if reason == "missing-output":
                            detail = f": {error}" if isinstance(error, str) and error else ""
                            print(_redact_secrets(
                                f"goalflight-remote-run: missing-output{detail}; "
                                "retry remotely; do not run tests locally on the laptop", result,
                            ), file=sys.stderr, flush=True)
                        elif isinstance(error, str) and error:
                            print(_redact_secrets(
                                f"goalflight-remote-run: {reason}: {error}; "
                                "retry remotely; do not run tests locally on the laptop", result,
                            ), file=sys.stderr, flush=True)
                        return REMOTE_UNAVAILABLE_EXIT
                    _print_remote_result(result)
                    if reason == "missing-output":
                        detail = f": {error}" if isinstance(error, str) and error else ""
                        print(_redact_secrets(
                            f"goalflight-remote-run: missing-output{detail}; "
                            "retry remotely; do not run tests locally on the laptop", result,
                        ), file=sys.stderr, flush=True)
                        return REMOTE_UNAVAILABLE_EXIT
                    remote_ticket_accepted = result.get("remote_ticket_accepted")
                    if (reason == "candidate-timeout"
                            and remote_ticket_accepted is False
                            and _expired_queue_without_execution(result)):
                        print(
                            "goalflight-remote-run: remote ticket expired before the command started; "
                            "retry remotely; do not run tests locally on the laptop",
                            file=sys.stderr, flush=True,
                        )
                        return REMOTE_UNAVAILABLE_EXIT
                    if reason in {
                        "health-unknown", "studios-saturated",
                        "token-wait-expired", "remote-admission-deadline",
                    }:
                        detail = f": {error}" if isinstance(error, str) and error else ""
                        print(_redact_secrets(
                            f"goalflight-remote-run: {reason}{detail}; retry remotely; "
                            "do not run tests locally on the laptop", result,
                        ), file=sys.stderr, flush=True)
                        return REMOTE_UNAVAILABLE_EXIT
                    return _remote_returncode(result)
                if status not in {"GREEN", "RED"}:
                    error = result.get("error")
                    if args.pair:
                        _emit_matched_pair_result(
                            result, result_path, json_output=args.json,
                        )
                        if (status == "ERROR" and isinstance(error, str)
                                and error.startswith("no healthy Studio")):
                            print(_redact_secrets(f"goalflight-remote-run: {error}", result), file=sys.stderr)
                            return 2
                        if isinstance(error, str) and error:
                            print(_redact_secrets(f"goalflight-remote-run: {error}", result), file=sys.stderr)
                        if status == "ERROR" and result.get("returncode") == 75:
                            return 75
                        return REMOTE_UNAVAILABLE_EXIT
                    if (status == "ERROR" and isinstance(error, str)
                            and error.startswith("no healthy Studio")):
                        _print_remote_result(result)
                        print(_redact_secrets(f"goalflight-remote-run: {error}", result), file=sys.stderr)
                        return 2
                    _print_remote_result(result)
                    if isinstance(error, str) and error:
                        print(_redact_secrets(f"goalflight-remote-run: {error}", result), file=sys.stderr)
                    return _remote_returncode(result)
                if isinstance(status, str) and status in {"GREEN", "RED"}:
                    if args.pair:
                        missing_pair_parts: list[str] = []
                        for name in ("base", "candidate"):
                            arm = result.get(name)
                            if not isinstance(arm, Mapping):
                                missing_pair_parts.append(f"{name} arm")
                                continue
                            if not str(arm.get("status", "")).strip():
                                missing_pair_parts.append(f"{name} status")
                            if (not isinstance(arm.get("receipt"), Mapping)
                                    and _missing_output_reason(arm) is None):
                                missing_pair_parts.append(f"{name} receipt")
                        if missing_pair_parts:
                            _emit_matched_pair_result(
                                result, result_path, json_output=args.json,
                            )
                            print(
                                "goalflight-remote-run: harness failure: incomplete matched-pair result; "
                                f"missing {', '.join(missing_pair_parts)}",
                                file=sys.stderr,
                            )
                            return 1
                        empty_arms = [] if exit_only else _zero_test_node_arms(result)
                        if empty_arms:
                            _emit_matched_pair_result(
                                result, result_path, json_output=args.json,
                            )
                            print(
                                _redact_secrets(
                                    _zero_test_node_failure_message(result, empty_arms), result,
                                ),
                                file=sys.stderr,
                            )
                            return 1
                        result_returncode = _remote_returncode(result, exit_only=exit_only)
                        if _result_has_missing_output(result):
                            result = {
                                **result, "status": "LOCAL_FALLBACK_REQUIRED",
                                "fallback_reason": "missing-output",
                            }
                            _emit_matched_pair_result(
                                result, result_path, json_output=args.json,
                            )
                            print(
                                "goalflight-remote-run: missing-output; retry remotely; "
                                "do not run tests locally on the laptop",
                                file=sys.stderr, flush=True,
                            )
                            return REMOTE_UNAVAILABLE_EXIT
                        if result_returncode and status == "GREEN":
                            result = {**result, "status": "RED"}
                        _emit_matched_pair_result(
                            result, result_path, json_output=args.json,
                        )
                        return result_returncode
                    empty_arms = [] if exit_only else _zero_test_node_arms(result)
                    if empty_arms:
                        _print_remote_result(result, include_result=False)
                        print(
                            _redact_secrets(
                                _zero_test_node_failure_message(result, empty_arms), result,
                            ),
                            file=sys.stderr,
                        )
                        return 1
                    result_returncode = _remote_returncode(result, exit_only=exit_only)
                    if _result_has_missing_output(result):
                        retry_result = {
                            **result, "status": "LOCAL_FALLBACK_REQUIRED",
                            "fallback_reason": "missing-output",
                        }
                        _print_remote_result(retry_result)
                        print(
                            "goalflight-remote-run: missing-output; retry remotely; "
                            "do not run tests locally on the laptop",
                            file=sys.stderr, flush=True,
                        )
                        return REMOTE_UNAVAILABLE_EXIT
                    if result_returncode and status == "GREEN":
                        _print_remote_result(result, include_result=False)
                        print(
                            "goalflight-remote-run: result declared GREEN but its receipt records "
                            "a red outcome; refusing GREEN",
                            file=sys.stderr,
                        )
                        return result_returncode
                    _print_remote_result(result)
                    return result_returncode
            if args.pair and args.recheck and queued_request.is_file():
                try:
                    queued = json.loads(queued_request.read_text(encoding="utf-8"))
                    rechecked_ids = queued.get("_pair_rechecked_ids", 0)
                except (OSError, json.JSONDecodeError):
                    rechecked_ids = 0
                if (isinstance(rechecked_ids, int) and not isinstance(rechecked_ids, bool)
                        and rechecked_ids > counted_rechecks):
                    counted_rechecks = rechecked_ids
                    executions = 2 + 2 * args.recheck * counted_rechecks
                    result_deadline = client_budget_started + _remote_result_budget_seconds(
                        config, executions=executions, command_id=command_id,
                    )
                    deadline = result_deadline
            now = time.monotonic()
            lease = _remote_queue_lease(result)
            placement_error = (
                result.get("error") if result is not None and status == "SUBMITTED"
                and pinned_pair_box is not None and result.get("box_id") == pinned_pair_box
                and result.get("remote_ticket_accepted") is False else None
            )
            waiting_for_admission = (
                lease is not None and lease.get("state") in {"queued", "uploading", "submitting"}
            ) or (lease is None and (
                remote_ticket_accepted is not True or isinstance(placement_error, str)
            ))
            if lease is not None and lease.get("state") == "running":
                heartbeat_at = lease.get("heartbeat_at")
                if isinstance(heartbeat_at, (int, float)) and not isinstance(heartbeat_at, bool):
                    age = time.time() - heartbeat_at
                    stale_after = _remote_heartbeat_stale_seconds(config)
                    if -5.0 <= age <= stale_after:
                        heartbeat_result_deadline = max(
                            heartbeat_result_deadline,
                            now + stale_after - age + REMOTE_FINALIZATION_TIMEOUT_SECONDS,
                        )
            deadline = (min(result_deadline, queue_deadline) if waiting_for_admission
                        else max(result_deadline, heartbeat_result_deadline))
            if deadline - now <= 0:
                if waiting_for_admission and pinned_pair_box is not None:
                    detail = (placement_error if isinstance(placement_error, str)
                              and placement_error else "no placement decision reported")
                    print(
                        f"goalflight-remote-run: request {request_id} remote-admission-deadline: "
                        f"{pinned_pair_box}: {detail}; retry remotely",
                        file=sys.stderr, flush=True,
                    )
                    return 75
                reason = (
                    "remote-admission-deadline"
                    if waiting_for_admission else "remote-result-deadline"
                )
                print(
                    f"goalflight-remote-run: request {request_id} {reason}: still waiting; "
                    "retry remotely; do not run tests locally on the laptop",
                    file=sys.stderr, flush=True,
                )
                return REMOTE_UNAVAILABLE_EXIT
            if now >= next_run_progress_at:
                _print_remote_run_progress(
                    result_path, request_id,
                    ("base", "candidate") if args.pair else ("candidate",),
                    now - result_wait_started,
                )
                next_run_progress_at = now + REMOTE_RUN_VISIBILITY_INTERVAL_SECONDS
            if now >= next_progress_at:
                progress_daemon_state = daemon_is_running(config)
                _print_queue_progress(
                    config, queued_request, request_id,
                    now - result_wait_started, progress_daemon_state, result, deadline,
                )
                next_progress_at = time.monotonic() + 30.0
                continue
            if result is not None and status == "SUBMITTED":
                last_result_issue = None
                if result.get("remote_ticket_accepted") is True:
                    remote_ticket_accepted = True
                elif result.get("remote_ticket_accepted") is False:
                    remote_ticket_accepted = result["remote_ticket_accepted"]
                time.sleep(min(config.poll_seconds, 0.2, max(0.0, deadline - time.monotonic())))
                continue
            if result is not None:
                issue = str(_redact_secrets(f"unrecognized result status {status!r}", result))
                if issue != last_result_issue:
                    print(
                        f"goalflight-remote-run: request={request_id} {issue}; continuing to wait",
                        file=sys.stderr, flush=True,
                    )
                last_result_issue = issue
            time.sleep(min(config.poll_seconds, 0.2, max(0.0, deadline - time.monotonic())))


def _resolve_commit(
    value: str | None, cwd: Path, *, deadline: float | None = None,
) -> str:
    if value is None:
        raise RemoteCIError("missing commit")
    sha = _git_output(
        cwd, ["rev-parse", "--verify", f"{value}^{{commit}}"],
        timeout=15, deadline=deadline,
    ).lower()
    if not _SHA_RE.fullmatch(sha):
        raise RemoteCIError(f"cannot resolve commit {value!r}")
    return sha


def _snapshot_git_environment(env: Mapping[str, str] | None = None) -> dict[str, str]:
    values = dict(os.environ if env is None else env)
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_NAMESPACE"):
        values.pop(name, None)
    if env is None or "GIT_INDEX_FILE" not in env:
        values.pop("GIT_INDEX_FILE", None)
    return values


def _run_git_process(
    cwd: Path, argv: Sequence[str], *, env: Mapping[str, str] | None = None,
    timeout: float, text: bool = True,
) -> subprocess.CompletedProcess[str] | subprocess.CompletedProcess[bytes]:
    command = ["git", "-C", str(cwd), *argv]
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=text,
        env=_snapshot_git_environment(env), start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        # Git bundle create waits for pack-objects, but a timeout of the Git
        # parent alone can leave that writer holding the .lock file open.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.communicate()
        raise
    return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)


def _git_output(
    cwd: Path, argv: Sequence[str], *, env: Mapping[str, str] | None = None,
    timeout: float = 120, deadline: float | None = None,
) -> str:
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RemoteCIError("snapshot setup deadline exceeded")
        timeout = min(timeout, remaining)
    try:
        result = _run_git_process(cwd, argv, env=env, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        if deadline is not None and time.monotonic() >= deadline:
            raise RemoteCIError("snapshot setup deadline exceeded") from exc
        raise RemoteCIError(f"git {' '.join(argv)} exceeded {timeout:g}s") from exc
    if result.returncode != 0:
        raise RemoteCIError(
            (result.stderr or result.stdout or "git command failed").strip()
        )
    return result.stdout.rstrip("\n")


def _snapshot_timeout(deadline: float | None, default: float = 30) -> float:
    if deadline is None:
        return default
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RemoteCIError("snapshot setup deadline exceeded")
    return min(default, remaining)


_SNAPSHOT_POLICY_CACHE_NAME = "snapshot-policy-cache.json"
_SNAPSHOT_POLICY_CACHE_LIMIT = 2000
_SNAPSHOT_POLICY_CACHE_KEY_RE = re.compile(
    r"^([0-9a-f]{40}|[0-9a-f]{64}):[0-9a-f]{64}$"
)


def _snapshot_delta(
    root: Path, basis: str, tree: str, *, deadline: float | None,
) -> tuple[list[bytes], list[bytes], list[bytes], bool]:
    """List literal paths and candidate blobs, splitting renames into delete/add."""
    result = _run_git_process(
        root, ["diff-tree", "--raw", "-r", "-z", "--no-renames",
               "--no-commit-id", "--no-abbrev", basis, tree],
        env=_snapshot_git_environment(), timeout=_snapshot_timeout(deadline), text=False,
    )
    if result.returncode:
        raise RemoteCIError("could not inspect snapshot changes")
    rows = iter(result.stdout.split(b"\0")[:-1])
    changed, deleted, blobs = [], [], []
    links_changed = False
    for header, path in zip(rows, rows):
        old_mode, mode, _old, blob, status = header.split()
        modes = (old_mode.lstrip(b":"), mode)
        if b"160000" in modes:
            raise RemoteCIError("repository contains submodules (gitlinks)")
        if b"120000" in modes:
            links_changed = True
        if status == b"D":
            deleted.append(path)
        elif mode in (b"100644", b"100755", b"120000"):
            changed.append(path)
            blobs.append(blob)
        else:
            raise RemoteCIError("snapshot contains a non-file Git entry")
    return changed, deleted, blobs, links_changed


def _compute_snapshot_policy_version() -> str:
    policy_functions = (
        _snapshot_delta,
        _unsupported_snapshot_reason,
        _git_output,
        _snapshot_timeout,
        _read_snapshot_policy_cache,
        _write_snapshot_policy_cache,
        _cat_file_batch,
        _inspect_worktree_paths,
        _inspect_worktree_paths_bounded,
        _is_git_lfs_pointer,
        _symlink_target_escapes_snapshot,
        _snapshot_git_environment,
    )
    return hashlib.sha256(b"\0".join(
        function.__qualname__.encode("utf-8") + b"\0"
        + marshal.dumps(function.__code__)
        for function in policy_functions
    )).hexdigest()


def _read_snapshot_policy_cache(path: Path) -> dict[str, str]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    values: dict[str, str] = {}
    for key, value in raw.items():
        if (not isinstance(key, str) or not _SNAPSHOT_POLICY_CACHE_KEY_RE.fullmatch(key)
                or not isinstance(value, str) or not value):
            return {}
        values[key.lower()] = value
    return values


def _write_snapshot_policy_cache(path: Path, values: Mapping[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    bounded = dict(list(values.items())[-_SNAPSHOT_POLICY_CACHE_LIMIT:])
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent,
    )
    temporary = Path(temporary_name)
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(bounded, stream, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _cat_file_batch(
    root: Path, object_ids: Sequence[str], *, deadline: float | None,
) -> dict[str, bytes]:
    if not object_ids:
        return {}
    object_input = ("\n".join(object_ids) + "\n").encode("ascii")
    read_fd, write_fd = os.pipe()
    write_errors: list[OSError] = []

    def write_object_ids() -> None:
        try:
            with os.fdopen(write_fd, "wb") as object_list:
                object_list.write(object_input)
        except BrokenPipeError:
            # Git may stop reading early when the repository is damaged.
            pass
        except OSError as exc:
            write_errors.append(exc)

    writer = threading.Thread(
        target=write_object_ids, name="remote-ci-cat-file-writer", daemon=True,
    )
    object_list = os.fdopen(read_fd, "rb")
    try:
        writer.start()
        result = subprocess.run(
            ["git", "-C", str(root), "cat-file", "--batch"],
            stdin=object_list, capture_output=True,
            env=_snapshot_git_environment(),
            timeout=_snapshot_timeout(deadline),
        )
    finally:
        object_list.close()
        writer.join()
    if result.returncode != 0:
        raise RemoteCIError("could not inspect Git LFS pointers")
    if write_errors:
        raise RemoteCIError("could not inspect Git LFS pointers") from write_errors[0]
    output = result.stdout
    contents: dict[str, bytes] = {}
    offset = 0
    for expected in object_ids:
        header_end = output.find(b"\n", offset)
        if header_end < 0:
            raise RemoteCIError("could not inspect Git LFS pointers")
        fields = output[offset:header_end].split()
        if len(fields) != 3 or fields[1] != b"blob":
            raise RemoteCIError("could not inspect Git LFS pointers")
        try:
            object_id = fields[0].decode("ascii").lower()
            size = int(fields[2])
        except (UnicodeDecodeError, ValueError) as exc:
            raise RemoteCIError("could not inspect Git LFS pointers") from exc
        content_start = header_end + 1
        content_end = content_start + size
        if (object_id != expected.lower() or content_end >= len(output)
                or output[content_end:content_end + 1] != b"\n"):
            raise RemoteCIError("could not inspect Git LFS pointers")
        contents[object_id] = output[content_start:content_end]
        offset = content_end + 1
    if offset != len(output):
        raise RemoteCIError("could not inspect Git LFS pointers")
    return contents


def _is_git_lfs_pointer(content: bytes) -> bool:
    lines = content.splitlines()
    if len(lines) < 3 or lines[0] != b"version https://git-lfs.github.com/spec/v1":
        return False
    index = 1
    while index < len(lines) and lines[index].startswith(b"ext-"):
        index += 1
    return (
        index + 1 < len(lines)
        and re.fullmatch(rb"oid sha256:[0-9a-f]{64}", lines[index]) is not None
        and re.fullmatch(rb"size [0-9]+", lines[index + 1]) is not None
    )


def _symlink_target_escapes_snapshot(
    relative: str, target: str, symlinks: Mapping[str, str] | None = None,
    *, root: Path | None = None,
) -> bool:
    if target.startswith("/"):
        return True
    if root is not None:
        link = root.joinpath(*PurePosixPath(relative).parts)
        try:
            if link.is_symlink() and os.readlink(link) == target:
                resolved = link.resolve(strict=False)
                root_stat = root.stat()
                candidate = resolved
                while True:
                    try:
                        info = candidate.stat()
                    except FileNotFoundError:
                        pass
                    except OSError:
                        return True
                    else:
                        if (info.st_dev, info.st_ino) == (root_stat.st_dev, root_stat.st_ino):
                            return False
                    if candidate == candidate.parent:
                        return True
                    candidate = candidate.parent
        except (OSError, RuntimeError):
            return True
    links = symlinks or {}
    parts = [part for part in posixpath.dirname(relative).split("/") if part]
    pending = target.split("/")
    expansions = 0
    while pending:
        part = pending.pop(0)
        if part in {"", "."}:
            continue
        if part == "..":
            if not parts:
                return True
            parts.pop()
            continue
        parts.append(part)
        chained = links.get("/".join(parts))
        if chained is not None:
            expansions += 1
            if expansions > 40:
                return False
            parts.pop()
            if chained.startswith("/"):
                return True
            pending = chained.split("/") + pending
    return False


def _inspect_worktree_paths(
    root: Path, paths: Sequence[str], ignored_dirs: Sequence[str],
    tracked_paths: Sequence[str] = (),
) -> dict[str, Any]:
    symlinks: dict[str, str] = {}
    for relative in paths:
        path = root / relative
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        except NotADirectoryError:
            return {"reason": "repository changed during snapshot inspection"}
        if stat.S_ISLNK(info.st_mode):
            target = os.readlink(path)
            if len(os.fsencode(target)) > 4096:
                return {"reason": "repository contains an oversized symlink target"}
            symlinks[relative] = target
            continue
        if stat.S_ISDIR(info.st_mode):
            continue
        if not stat.S_ISREG(info.st_mode):
            return {"reason": "repository contains unsupported special files"}
        flags = (os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                 | getattr(os, "O_NONBLOCK", 0))
        descriptor = os.open(path, flags)
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode):
                return {"reason": "repository contains unsupported special files"}
            if path.name == ".gitattributes":
                if info.st_size > 1024 * 1024:
                    return {"reason": "repository has oversized .gitattributes that cannot be inspected safely"}
                content = os.read(descriptor, 1024 * 1024 + 1)
                if re.search(rb"(?:^|\s)filter\s*=\s*lfs(?:\s|$)", content, re.MULTILINE):
                    return {"reason": "repository uses Git LFS"}
            elif _is_git_lfs_pointer(os.read(descriptor, 4096)):
                return {"reason": "repository contains Git LFS pointer files"}
        finally:
            os.close(descriptor)
    ignored = {value.rstrip("/") for value in ignored_dirs}
    known_paths = set(paths)
    tracked = set(tracked_paths)
    untracked_nested_repositories: list[str] = []

    walk_changed = False

    def fail_walk(error: OSError) -> None:
        nonlocal walk_changed
        if isinstance(error, (FileNotFoundError, NotADirectoryError)):
            walk_changed = True
            return
        raise error

    for directory, subdirectories, filenames in os.walk(
        root, topdown=True, followlinks=False, onerror=fail_walk,
    ):
        relative_dir = Path(directory).relative_to(root).as_posix()
        prefix = "" if relative_dir == "." else relative_dir + "/"
        if prefix and (".git" in subdirectories or ".git" in filenames):
            tracked_here = any(
                path == relative_dir or path.startswith(relative_dir + "/")
                for path in tracked
            )
            if not tracked_here:
                untracked_nested_repositories.append(relative_dir)
                subdirectories[:] = []
                continue
        subdirectories[:] = [name for name in subdirectories
                             if name != ".git"
                             and (prefix + name) not in ignored]
        for name in filenames:
            relative = prefix + name
            if relative in ignored or relative in known_paths:
                continue
            try:
                mode = (Path(directory) / name).lstat().st_mode
            except FileNotFoundError:
                continue
            if not (stat.S_ISREG(mode) or stat.S_ISLNK(mode)):
                return {"reason": "repository contains unsupported special files"}
    if walk_changed:
        return {"reason": "repository changed during snapshot inspection"}
    for relative, target in symlinks.items():
        if _symlink_target_escapes_snapshot(relative, target, symlinks, root=root):
            reason = ("repository contains absolute symlink targets"
                      if target.startswith("/") else
                      "repository contains relative symlink targets outside the snapshot")
            return {"reason": reason}
    return {"untracked_nested_repositories": untracked_nested_repositories}


def _inspect_worktree_paths_bounded(
    root: Path, paths: Sequence[str], ignored_dirs: Sequence[str],
    *, tracked_paths: Sequence[str] = (), deadline: float | None,
) -> dict[str, Any]:
    script = (
        "import json,sys; from pathlib import Path; "
        f"sys.path.insert(0, {str(Path(__file__).resolve().parent)!r}); "
        "import goalflight_remote_ci as ci; "
        "data=json.load(sys.stdin); "
        "print(json.dumps(ci._inspect_worktree_paths(Path(sys.argv[1]), "
        "data['paths'], data['ignored_dirs'], data['tracked_paths'])))"
    )
    timeout = _snapshot_timeout(deadline, SNAPSHOT_SETUP_TIMEOUT_SECONDS)
    if timeout < 1.0:
        raise RemoteCIError(
            "snapshot setup deadline exceeded while inspecting worktree"
        )
    try:
        inspected = subprocess.run(
            [sys.executable, "-c", script, str(root)],
            input=json.dumps({
                "paths": list(paths), "ignored_dirs": list(ignored_dirs),
                "tracked_paths": list(tracked_paths),
            }),
            capture_output=True, text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        if deadline is not None and time.monotonic() >= deadline:
            raise RemoteCIError(
                "snapshot setup deadline exceeded while inspecting worktree"
            ) from exc
        raise RemoteCIError("worktree inspection command timed out") from exc
    if inspected.returncode != 0:
        raise RemoteCIError("could not inspect worktree snapshot content")
    try:
        result = json.loads(inspected.stdout)
    except json.JSONDecodeError as exc:
        raise RemoteCIError("could not inspect worktree snapshot content") from exc
    if not isinstance(result, dict):
        raise RemoteCIError("could not inspect worktree snapshot content")
    return result


def _unsupported_snapshot_reason(
    root: Path, *, deadline: float | None = None,
    policy_cache_dir: Path | None = None,
    excluded_nested_repositories: list[str] | None = None,
    snapshot_tree_sha: str | None = None,
    basis_commit: str | None = None,
) -> str | None:
    git_env = _snapshot_git_environment()

    def inspect_git(
        argv: Sequence[str], *, default_timeout: float = 30,
    ) -> subprocess.CompletedProcess[bytes]:
        try:
            return subprocess.run(
                ["git", "-C", str(root), *argv], capture_output=True,
                env=git_env, timeout=_snapshot_timeout(deadline, default_timeout),
            )
        except subprocess.TimeoutExpired as exc:
            if deadline is not None and time.monotonic() >= deadline:
                raise RemoteCIError(
                    "snapshot setup deadline exceeded while inspecting worktree"
                ) from exc
            raise

    tree_sha = (
        snapshot_tree_sha.lower() if snapshot_tree_sha is not None else
        _git_output(
            root, ["rev-parse", "--verify", "HEAD^{tree}"], deadline=deadline,
        ).lower()
    )
    if not _SHA_RE.fullmatch(tree_sha):
        raise RemoteCIError("could not identify snapshot policy tree")
    cache_path = (
        policy_cache_dir / _SNAPSHOT_POLICY_CACHE_NAME
        if policy_cache_dir is not None else None
    )
    policy_version = _snapshot_policy_version() if cache_path is not None else None
    cache_key = f"{tree_sha}:{policy_version}" if policy_version else None
    cached = _read_snapshot_policy_cache(cache_path) if cache_path is not None else {}
    if cache_key is not None and cache_key in cached:
        cached_verdict = cached[cache_key]
        tree_reason = None if cached_verdict == "ok" else cached_verdict
    else:
        changed = None
        if basis_commit and policy_version:
            basis_tree = _git_output(
                root, ["rev-parse", f"{basis_commit}^{{tree}}"], deadline=deadline,
            ).lower()
            if cached.get(f"{basis_tree}:{policy_version}") == "ok":
                paths, _deleted, _blobs, links_changed = _snapshot_delta(
                    root, basis_tree, tree_sha, deadline=deadline,
                )
                # A changed link can redirect an unchanged link elsewhere.
                if not links_changed:
                    changed = list(map(os.fsdecode, paths))
        listing = bytearray()
        batches = [()] if changed is None else (
            changed[offset:offset + 128] for offset in range(0, len(changed), 128)
        )
        for batch in batches:
            args = ["ls-tree", "-r", "-l", "-z", tree_sha]
            if batch:
                args = ["--literal-pathspecs", *args, "--", *batch]
            tree = inspect_git(args, default_timeout=120)
            if tree.returncode != 0:
                raise RemoteCIError("could not inspect Git tree")
            listing.extend(tree.stdout)
        entries: list[tuple[str, str, str, int | None, bytes]] = []
        for entry in bytes(listing).split(b"\0"):
            if not entry:
                continue
            metadata, separator, relative = entry.partition(b"\t")
            fields = metadata.split()
            if not separator or len(fields) != 4:
                raise RemoteCIError("could not inspect Git tree")
            try:
                mode, kind, object_id = (
                    fields[0].decode("ascii"), fields[1].decode("ascii"),
                    fields[2].decode("ascii"),
                )
                size = int(fields[3]) if fields[3].isdigit() else None
            except (UnicodeDecodeError, ValueError) as exc:
                raise RemoteCIError("could not inspect Git tree") from exc
            entries.append((mode, kind, object_id, size, relative))

        if any(mode == "160000" for mode, _kind, _oid, _size, _path in entries):
            tree_reason = "repository contains submodules"
        else:
            symlink_entries = [
                (object_id, size, os.fsdecode(relative))
                for mode, _kind, object_id, size, relative in entries
                if mode == "120000"
            ]
            if any(size is None for _oid, size, _path in symlink_entries):
                raise RemoteCIError("could not inspect symlink targets")
            if any(size is not None and size > 4096
                   for _oid, size, _path in symlink_entries):
                tree_reason = "repository contains an oversized symlink target"
            else:
                small_blob_ids = list(dict.fromkeys(
                    object_id
                    for _mode, kind, object_id, size, _path in entries
                    if kind == "blob" and size is not None and size <= 4096
                ))
                try:
                    small_blobs = _cat_file_batch(
                        root, small_blob_ids, deadline=deadline,
                    )
                except (OSError, subprocess.TimeoutExpired, RemoteCIError) as exc:
                    if any(size is not None and size <= 4096
                           for _oid, size, _path in symlink_entries):
                        raise RemoteCIError("could not inspect symlink targets") from exc
                    raise

                symlinks: dict[str, str] = {}
                for object_id, size, relative in symlink_entries:
                    _snapshot_timeout(deadline)
                    if size is not None and size <= 4096:
                        target = small_blobs.get(object_id)
                        if target is None:
                            raise RemoteCIError("could not inspect symlink targets")
                    else:
                        try:
                            target_result = inspect_git(["cat-file", "blob", object_id])
                        except (OSError, subprocess.TimeoutExpired) as exc:
                            raise RemoteCIError("could not inspect symlink targets") from exc
                        if target_result.returncode != 0:
                            raise RemoteCIError("could not inspect symlink targets")
                        target = target_result.stdout
                    symlinks[relative] = os.fsdecode(target)
                for relative, target in symlinks.items():
                    if _symlink_target_escapes_snapshot(relative, target, symlinks):
                        tree_reason = (
                            "repository contains absolute symlink targets"
                            if target.startswith("/") else
                            "repository contains relative symlink targets outside the snapshot"
                        )
                        break
                else:
                    attributes = [
                        os.fsdecode(relative)
                        for _mode, _kind, _oid, _size, relative in entries
                        if relative.endswith(b".gitattributes")
                    ]
                    tree_reason = None
                    for relative in attributes:
                        _snapshot_timeout(deadline)
                        found = inspect_git(
                            ["grep", "-I", "-E", "-e",
                             r"(^|[[:space:]])filter[[:space:]]*=[[:space:]]*lfs([[:space:]]|$)",
                             tree_sha, "--", relative],
                        )
                        if found.returncode == 0:
                            tree_reason = "repository uses Git LFS"
                            break
                        if found.returncode != 1:
                            raise RemoteCIError("could not inspect Git LFS attributes")
                    if tree_reason is None:
                        for object_id in small_blob_ids:
                            content = small_blobs[object_id]
                            if (b"\0" not in content
                                    and _is_git_lfs_pointer(content)):
                                tree_reason = "repository contains Git LFS pointer files"
                                break
        if cache_path is not None and cache_key is not None:
            cached[cache_key] = tree_reason or "ok"
            try:
                _write_snapshot_policy_cache(cache_path, cached)
            except OSError:
                pass
    if tree_reason:
        return tree_reason
    # A submitted tree is pinned. The wrapper inspected the live worktree
    # at capture time, and subsequent edits are outside this snapshot.
    if snapshot_tree_sha is not None:
        return None
    staged = _git_output(root, ["ls-files", "--stage", "-z"], deadline=deadline)
    tracked_paths = [
        entry.partition("\t")[2] for entry in staged.split("\0") if entry
    ]
    if any(entry.split(" ", 1)[0] == "160000"
           for entry in staged.split("\0") if entry):
        return "repository contains submodules"
    paths = _git_output(
        root, ["ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        deadline=deadline,
    )
    ignored_dirs = _git_output(
        root, ["ls-files", "--others", "--ignored", "--exclude-standard",
              "--directory", "-z"],
        deadline=deadline,
    )
    worktree = _inspect_worktree_paths_bounded(
        root, [path for path in paths.split("\0") if path],
        [path for path in ignored_dirs.split("\0") if path],
        tracked_paths=tracked_paths, deadline=deadline,
    )
    if excluded_nested_repositories is not None:
        excluded_nested_repositories.extend(
            str(path) for path in worktree.get("untracked_nested_repositories", [])
        )
    if worktree.get("reason"):
        return str(worktree["reason"])
    return None


_SNAPSHOT_POLICY_VERSION = _compute_snapshot_policy_version()


def _snapshot_policy_version() -> str:
    return _SNAPSHOT_POLICY_VERSION


def _snapshot_tree_sha(
    root: Path, head_sha: str, excluded_nested_repositories: Sequence[str] = (),
    *, deadline: float | None = None,
) -> str:
    """Return the Git tree identity used by remote snapshots without touching the caller index."""
    with tempfile.TemporaryDirectory(
        prefix="goalflight-remote-ci-tree-", dir=os.environ.get("TMPDIR") or None,
    ) as scratch:
        index_path = Path(scratch) / "index"
        git_env = {**os.environ, "GIT_INDEX_FILE": str(index_path)}
        # Seed the scratch index from a COPY of the caller's index, then single-tree-merge HEAD into it
        # (`read-tree -m`): the content is exactly HEAD's tree, as before, but entries unchanged between the
        # caller's index and HEAD keep their cached stat data. `add -A` then hashes only files that changed,
        # instead of re-reading every file of the checkout (an empty index loaded from HEAD has no stat data,
        # so `add -A` used to read the whole tree on every remote run: ~1 GB per sample-tool submit).
        seeded = False
        try:
            real_index = Path(_git_output(
                root, ["rev-parse", "--path-format=absolute", "--git-path", "index"], deadline=deadline,
            ).strip())
            if real_index.is_file():
                # copy2 keeps the index mtime, so git's racy-entry checks still see same-second edits.
                shutil.copy2(real_index, index_path)
                _git_output(root, ["read-tree", "-m", head_sha], env=git_env, deadline=deadline)
                # assume-unchanged (lowercase tag) and skip-worktree ('S') entries survive read-tree -m and would hide
                # edits from add -A; any such flag means use the unseeded path (index-only listing, cheap).
                flags = _git_output(root, ["ls-files", "-v", "-z"], env=git_env, deadline=deadline)
                hidden = any(
                    entry and (entry[0].islower() or entry[0] == "S")
                    for entry in flags.split("\0")
                )
                seeded = not hidden
        except (OSError, RemoteCIError):
            seeded = False
        if not seeded:
            index_path.unlink(missing_ok=True)
            _git_output(root, ["read-tree", head_sha], env=git_env, deadline=deadline)
        pathspecs = [".", *(
            f":(top,exclude,literal){path}" for path in excluded_nested_repositories
        )]
        _git_output(root, ["-c", "core.filemode=true", "add", "-A", "--", *pathspecs],
                    env=git_env, deadline=deadline)
        tree_sha = _git_output(root, ["write-tree"], env=git_env, deadline=deadline)
    if not _SHA_RE.fullmatch(tree_sha):
        raise RemoteCIError("cannot identify worktree snapshot tree")
    return tree_sha.lower()


def _worktree_status(root: Path, *, deadline: float | None = None) -> str:
    return _git_output(
        root,
        ["-c", "core.filemode=true", "status", "--porcelain", "--untracked-files=all"],
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
        deadline=deadline,
    )


def _worktree_index_hides_changes(root: Path, *, deadline: float | None = None) -> bool:
    entries = _git_output(
        root, ["ls-files", "-v", "-z"],
        env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
        deadline=deadline,
    )
    return any(
        entry and (entry[0].islower() or entry[0].upper() == "S")
        for entry in entries.split("\0")
    )


def _worktree_snapshot_tree_sha(
    root: Path, head_sha: str, *, dirty: bool | None = None,
    deadline: float | None = None, policy_cache_dir: Path | None = None,
) -> str:
    excluded_nested_repositories: list[str] = []
    unsupported = _unsupported_snapshot_reason(
        root, deadline=deadline, policy_cache_dir=policy_cache_dir,
        excluded_nested_repositories=excluded_nested_repositories,
    )
    if unsupported:
        raise RemoteCIError(unsupported)
    if dirty is None:
        dirty = bool(_worktree_status(root, deadline=deadline)) or _worktree_index_hides_changes(
            root, deadline=deadline,
        )
    elif not dirty:
        dirty = _worktree_index_hides_changes(root, deadline=deadline)
    if not dirty:
        tree_sha = _git_output(
            root, ["rev-parse", f"{head_sha}^{{tree}}"], deadline=deadline,
        )
        if not _SHA_RE.fullmatch(tree_sha):
            raise RemoteCIError("cannot identify worktree snapshot tree")
        return tree_sha.lower()
    return _snapshot_tree_sha(
        root, head_sha, excluded_nested_repositories, deadline=deadline,
    )


def _worktree_snapshot_identity(
    root: Path, *, deadline: float | None = None,
    policy_cache_dir: Path | None = None,
) -> tuple[str, str, bool]:
    try:
        head_sha = _resolve_commit("HEAD", root, deadline=deadline)
        status = _worktree_status(root, deadline=deadline)
        hidden_index_state = _worktree_index_hides_changes(root, deadline=deadline)
        dirty = bool(status) or hidden_index_state
        snapshot_sha = _worktree_snapshot_tree_sha(
            root, head_sha, dirty=dirty, deadline=deadline,
            policy_cache_dir=policy_cache_dir,
        )

        confirmed_head = _resolve_commit("HEAD", root, deadline=deadline)
        confirmed_status = _worktree_status(root, deadline=deadline)
        confirmed_hidden_index_state = _worktree_index_hides_changes(root, deadline=deadline)
        if (confirmed_head != head_sha or confirmed_status != status
                or confirmed_hidden_index_state != hidden_index_state):
            # The worktree changed after the initial status check. Build its tree
            # from a temporary index, then make sure that snapshot stayed stable.
            snapshot_sha = _worktree_snapshot_tree_sha(
                root, confirmed_head, dirty=True, deadline=deadline,
                policy_cache_dir=policy_cache_dir,
            )
            final_head = _resolve_commit("HEAD", root, deadline=deadline)
            final_status = _worktree_status(root, deadline=deadline)
            final_hidden_index_state = _worktree_index_hides_changes(
                root, deadline=deadline,
            )
            if (final_head != confirmed_head or final_status != confirmed_status
                    or final_hidden_index_state != confirmed_hidden_index_state):
                raise RemoteCIError("worktree changed while identifying snapshot")
            return confirmed_head, snapshot_sha, bool(final_status) or final_hidden_index_state
        return head_sha, snapshot_sha, dirty
    except RemoteCIError as exc:
        if str(exc) == "snapshot setup deadline exceeded":
            raise RemoteCIError(
                "snapshot setup deadline exceeded while inspecting worktree"
            ) from exc
        raise


def _snapshot_worktree(
    cwd: Path, request_id: str, bundle_dir: Path, *,
    cwd_relative: str, caller_env: Mapping[str, str],
    submitted_snapshot: tuple[str, str, bool] | None = None,
    setup_deadline: float | None = None,
    policy_cache_dir: Path | None = None,
) -> dict[str, Any]:
    """Create a daemon-owned snapshot ref without touching the worker's index."""
    root = Path(_git_output(
        cwd, ["rev-parse", "--show-toplevel"], deadline=setup_deadline,
    )).resolve()
    relative_cwd = Path(cwd_relative)
    if relative_cwd.is_absolute() or ".." in relative_cwd.parts:
        raise RemoteCIError("cwd_relative must stay inside the repository")
    _snapshot_timeout(setup_deadline)
    if submitted_snapshot is None:
        workdir = (root / relative_cwd).resolve()
        if root not in workdir.parents and workdir != root:
            raise RemoteCIError("cwd_relative resolves outside the repository")
        if not workdir.is_dir():
            raise RemoteCIError("forwarded working directory does not exist in the repository")
        excluded_nested_repositories: list[str] = []
        unsupported = _unsupported_snapshot_reason(
            root, deadline=setup_deadline,
            policy_cache_dir=policy_cache_dir,
            excluded_nested_repositories=excluded_nested_repositories,
        )
        if unsupported:
            raise RemoteCIError(unsupported)
        head_sha = _git_output(
            root, ["rev-parse", "--verify", "HEAD^{commit}"], deadline=setup_deadline,
        ).lower()
        if not _SHA_RE.fullmatch(head_sha):
            raise RemoteCIError("cannot resolve HEAD commit")
        status = _worktree_status(root, deadline=setup_deadline)
        dirty = bool(status) or _worktree_index_hides_changes(root, deadline=setup_deadline)
        tree_sha = _snapshot_tree_sha(
            root, head_sha, excluded_nested_repositories, deadline=setup_deadline,
        )
    else:
        submitted_head, submitted_sha, dirty = submitted_snapshot
        head_sha = _git_output(
            root, ["rev-parse", "--verify", f"{submitted_head}^{{commit}}"],
            deadline=setup_deadline,
        ).lower()
        if head_sha != submitted_head.lower():
            raise RemoteCIError("submitted HEAD is not a commit SHA")
        submitted_kind = _git_output(
            root, ["cat-file", "-t", submitted_sha], deadline=setup_deadline,
        )
        if submitted_kind == "tree":
            tree_sha = submitted_sha.lower()
        elif submitted_kind == "commit":
            tree_sha = _git_output(
                root, ["rev-parse", f"{submitted_sha}^{{tree}}"],
                deadline=setup_deadline,
            ).lower()
        else:
            raise RemoteCIError("submitted snapshot is not a Git tree or commit")
        unsupported = _unsupported_snapshot_reason(
            root, deadline=setup_deadline,
            policy_cache_dir=policy_cache_dir,
            snapshot_tree_sha=tree_sha, basis_commit=head_sha,
        )
        if unsupported:
            raise RemoteCIError(unsupported)
        if not dirty:
            head_tree = _git_output(
                root, ["rev-parse", f"{head_sha}^{{tree}}"], deadline=setup_deadline,
            ).lower()
            if tree_sha != head_tree:
                raise RemoteCIError("submitted clean snapshot does not match HEAD")
        if relative_cwd != Path("."):
            cwd_kind = _git_output(
                root, ["cat-file", "-t", f"{tree_sha}:{relative_cwd.as_posix()}"],
                deadline=setup_deadline,
            )
            if cwd_kind != "tree":
                raise RemoteCIError(
                    "forwarded working directory does not exist in the submitted snapshot"
                )
    snapshot_sha = head_sha
    ref = f"refs/goalflight/remote-ci/{request_id}"
    if dirty:
        if any(
            entry.split(" ", 1)[0] == "160000"
            for entry in _git_output(
                root, ["ls-tree", "-r", "-z", tree_sha], deadline=setup_deadline,
            ).split("\0") if entry
        ):
            raise RemoteCIError("snapshot contains submodules")
        commit_env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "Goal Flight Remote CI",
            "GIT_AUTHOR_EMAIL": "goalflight-remote-ci@localhost",
            "GIT_COMMITTER_NAME": "Goal Flight Remote CI",
            "GIT_COMMITTER_EMAIL": "goalflight-remote-ci@localhost",
        }
        snapshot_sha = _git_output(
            root, ["commit-tree", tree_sha, "-p", head_sha, "-m", "Remote CI worktree snapshot"],
            env=commit_env, deadline=setup_deadline,
        )

    def reuse_existing(candidate: str) -> str | None:
        try:
            existing = _git_output(
                root, ["rev-parse", "--verify", f"{ref}^{{commit}}"],
                deadline=setup_deadline,
            ).lower()
        except RemoteCIError:
            return None
        if existing == candidate.lower():
            return existing
        details = _git_output(
            root, ["show", "-s", "--format=%T%n%P", existing], deadline=setup_deadline,
        ).splitlines()
        existing_tree = details[0].lower() if details else ""
        existing_parents = details[1].lower().split() if len(details) > 1 else []
        if (dirty and existing_tree == tree_sha.lower()
                and existing_parents == [head_sha.lower()]):
            return existing
        raise RemoteCIError(f"snapshot ref already points at a different commit: {ref}")

    existing_snapshot = reuse_existing(snapshot_sha)
    if existing_snapshot is not None:
        snapshot_sha = existing_snapshot
    else:
        zero = "0" * len(head_sha)
        try:
            _git_output(
                root, ["update-ref", ref, snapshot_sha, zero], deadline=setup_deadline,
            )
        except RemoteCIError as create_error:
            # Another admission may have created the request ref after the
            # initial lookup. Reuse it only when it proves the same snapshot.
            try:
                existing_snapshot = reuse_existing(snapshot_sha)
            except RemoteCIError:
                raise
            if existing_snapshot is None:
                raise create_error
            snapshot_sha = existing_snapshot
    bundle_path = bundle_dir / f"{request_id}.bundle"
    return {
        "root": root,
        "head_sha": head_sha,
        "snapshot_sha": snapshot_sha,
        "tree_sha": tree_sha,
        "dirty": dirty,
        "ref": ref,
        "bundle_path": bundle_path,
        "cwd_relative": "" if relative_cwd == Path(".") else relative_cwd.as_posix(),
        "caller_env": dict(caller_env),
    }


def _create_snapshot_bundle(
    root: Path, ref: str, bundle_path: Path, snapshot_sha: str,
    basis_commit: str | None, *, extra_refs: Sequence[str] = (),
    deadline: float | None = None,
    basis_diagnostic: dict[str, Any] | None = None,
    expected_snapshot_parent: str | None = None, require_basis: bool = False,
) -> Path | None:
    """Build a self-contained or basis-incremental bundle for the selected node."""
    _snapshot_timeout(deadline)
    basis = None
    if isinstance(basis_commit, str) and _SHA_RE.fullmatch(basis_commit.lower()):
        basis_commit = basis_commit.lower()
        try:
            local_basis = subprocess.run(
                ["git", "-C", str(root), "cat-file", "-e",
                 f"{basis_commit}^{{commit}}"],
                capture_output=True, text=True,
                env=_snapshot_git_environment(),
                timeout=_snapshot_timeout(
                    deadline, BUNDLE_PREPARATION_TIMEOUT_SECONDS,
                ),
            )
            if local_basis.returncode == 0:
                ancestry = subprocess.run(
                    ["git", "-C", str(root), "merge-base", "--is-ancestor",
                     basis_commit, snapshot_sha],
                    capture_output=True, text=True,
                    env=_snapshot_git_environment(),
                    timeout=_snapshot_timeout(deadline),
                )
            else:
                ancestry = None
                _set_bundle_basis_diagnostic(
                    basis_diagnostic,
                    "basis-missing-locally"
                    if local_basis.returncode == 1
                    else "basis-validation-error",
                )
        except (OSError, subprocess.SubprocessError):
            ancestry = None
            _set_bundle_basis_diagnostic(
                basis_diagnostic, "basis-validation-error",
            )
        if ancestry is not None:
            if ancestry.returncode == 0:
                basis = basis_commit
                _set_bundle_basis_diagnostic(basis_diagnostic, "basis-used")
            elif ancestry.returncode == 1:
                try:
                    common = subprocess.run(
                        ["git", "-C", str(root), "merge-base",
                         basis_commit, snapshot_sha],
                        capture_output=True, text=True,
                        env=_snapshot_git_environment(),
                        timeout=_snapshot_timeout(deadline),
                    )
                except (OSError, subprocess.SubprocessError):
                    common = None
                if common is not None and common.returncode == 0:
                    merge_base = common.stdout.strip().lower()
                    if _SHA_RE.fullmatch(merge_base):
                        # The node confirmed basis_commit, so its mirror has
                        # every ancestor of that basis, including this merge
                        # base. Without confirmation, bundle verification and
                        # fetch on the node could fail on the missing prerequisite.
                        basis = merge_base
                        _set_bundle_basis_diagnostic(
                            basis_diagnostic, "basis-merge-base-used",
                        )
                    else:
                        _set_bundle_basis_diagnostic(
                            basis_diagnostic, "basis-validation-error",
                        )
                elif common is not None and common.returncode == 1:
                    parent_missing = (
                        isinstance(expected_snapshot_parent, str)
                        and expected_snapshot_parent.lower() == basis_commit
                    )
                    _set_bundle_basis_diagnostic(
                        basis_diagnostic,
                        (
                            "snapshot-metadata-missing-parent"
                            if parent_missing else "basis-not-ancestor"
                        ),
                    )
                else:
                    _set_bundle_basis_diagnostic(
                        basis_diagnostic, "basis-validation-error",
                    )
            else:
                _set_bundle_basis_diagnostic(
                    basis_diagnostic, "basis-validation-error",
                )
    if basis is not None and extra_refs:
        # A warm paired snapshot can have every advertised ref at or behind
        # the known basis. Git refuses the resulting empty incremental bundle;
        # a full bundle keeps the required refs available to the studio.
        remaining = _git_output(
            root,
            ["rev-list", "--max-count=1", ref, *extra_refs, f"^{basis}"],
            deadline=deadline,
        )
        if not remaining.strip():
            basis = None
            _set_bundle_basis_diagnostic(
                basis_diagnostic, "extra-refs-already-covered",
            )
    if require_basis and basis is None:
        raise RemoteCIError("cannot create a thin bundle without a shared mirror prerequisite")
    temporary_bundle = bundle_path.with_name(f".{bundle_path.name}.tmp")
    bundle_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_ref = None
    temporary_ref_sha = None
    try:
        bundle_ref = ref
        if basis is not None and basis == snapshot_sha.lower() and not extra_refs:
            tree_sha = _git_output(
                root, ["rev-parse", "--verify", f"{snapshot_sha}^{{tree}}"],
                deadline=deadline,
            )
            commit_env = {
                **_snapshot_git_environment(),
                "GIT_AUTHOR_NAME": "Goal Flight Remote CI",
                "GIT_AUTHOR_EMAIL": "goalflight-remote-ci@localhost",
                "GIT_COMMITTER_NAME": "Goal Flight Remote CI",
                "GIT_COMMITTER_EMAIL": "goalflight-remote-ci@localhost",
            }
            temporary_ref_sha = _git_output(
                root,
                ["commit-tree", tree_sha, "-p", basis,
                 "-m", "Remote CI bundle prerequisite"],
                env=commit_env, deadline=deadline,
            )
            prerequisite_ref = (
                "refs/goalflight/remote-ci/bundle-prerequisite/"
                + uuid.uuid4().hex
            )
            _git_output(
                root,
                ["update-ref", prerequisite_ref, temporary_ref_sha,
                 "0" * len(snapshot_sha)],
                deadline=deadline,
            )
            temporary_ref = prerequisite_ref
            bundle_ref = prerequisite_ref
        args = ["bundle", "create", str(temporary_bundle), bundle_ref, *extra_refs]
        if basis is not None:
            args.append(f"^{basis}")
        try:
            _git_output(
                root, args, timeout=BUNDLE_PREPARATION_TIMEOUT_SECONDS,
                deadline=deadline,
            )
        finally:
            if temporary_ref is not None and temporary_ref_sha is not None:
                _git_output(
                    root,
                    ["update-ref", "-d", temporary_ref, temporary_ref_sha],
                    deadline=deadline,
                )
        os.chmod(temporary_bundle, 0o600)
        os.replace(temporary_bundle, bundle_path)
    except BaseException:
        temporary_bundle.unlink(missing_ok=True)
        Path(f"{temporary_bundle}.lock").unlink(missing_ok=True)
        raise
    return bundle_path


def _set_bundle_basis_diagnostic(
    diagnostic: dict[str, Any] | None, condition: str,
) -> None:
    if diagnostic is None:
        return
    diagnostic["condition"] = condition


def _log_bundle_basis_diagnostic(
    diagnostic: Mapping[str, Any], *,
    request_id: str | None = None, arm: str | None = None,
) -> None:
    request_id = request_id or diagnostic.get("_request_id")
    arm = arm or diagnostic.get("_arm")
    if not isinstance(request_id, str) or not isinstance(arm, str):
        return
    condition = diagnostic.get("condition")
    if not isinstance(condition, str):
        return
    error_type = diagnostic.get("error_type")
    details = (
        f" error_type={error_type}"
        if isinstance(error_type, str) else ""
    )
    _LOG.warning(
        "remote-ci bundle-basis request_id=%s arm=%s condition=%s%s",
        request_id, arm, condition, details,
    )


def _release_snapshot(root: Path, ref: str, sha: str, bundle_path: Path) -> None:
    with contextlib.suppress(OSError, RemoteCIError):
        subprocess.run(
            ["git", "-C", str(root), "update-ref", "-d", ref, sha],
            capture_output=True, text=True, env=_snapshot_git_environment(), timeout=5,
        )
    bundle_path.unlink(missing_ok=True)


def _pin_snapshot_commit(
    root: Path, sha: str, ref: str, bundle_path: Path,
    artifact_dir: Path, arm: str, *, deadline: float | None = None,
) -> None:
    if bundle_path.resolve(strict=False).parent != artifact_dir.resolve(strict=False):
        raise RemoteCIError(f"{arm} bundle path is outside daemon storage")
    resolved = _git_output(
        root, ["rev-parse", "--verify", f"{sha}^{{commit}}"], deadline=deadline,
    )
    if resolved.lower() != sha.lower():
        raise RemoteCIError(f"{arm} SHA does not resolve to the requested commit")
    try:
        current = _git_output(
            root, ["rev-parse", "--verify", f"{ref}^{{commit}}"], deadline=deadline,
        ).lower()
    except RemoteCIError:
        current = None
    if current is None:
        _git_output(
            root, ["update-ref", ref, sha, "0" * len(sha)], deadline=deadline,
        )
    elif current != sha.lower():
        raise RemoteCIError(f"cached {arm} snapshot ref changed")


def health_census(config: DaemonConfig, *, executor: Any = None) -> dict[str, Any]:
    runner = RemoteRunner(config, executor=executor)
    try:
        daemon_status = json.loads(
            (config.state_dir / "daemon.status.json").read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError):
        daemon_status = {}
    if not isinstance(daemon_status, Mapping):
        daemon_status = {}
    boxes = []
    for name, node in runner.nodes.items():
        try:
            value = node.call("health")
            if (isinstance(value, Mapping)
                    and Path(node.box.remote_exec[0]).name == "ssh"):
                peer_address = _health_peer_address(value)
                if peer_address is None:
                    if value.get("status") != "unknown":
                        raise RemoteCIError(
                            "health response has missing or invalid peer address"
                        )
                else:
                    value = node.with_pinned_host(peer_address).call("health")
            if _health_is_cordoned(value):
                value = dict(value)
                value["status"] = "cordoned"
            boxes.append({"box": name, "status": "ok", **value})
        except RemoteCIError as exc:
            boxes.append({"box": name, "status": "unknown", "error": str(exc)})
    return {
        "schema": "goalflight.remote-ci.health.v1",
        "measured_at": _utc_now(),
        "daemon": {
            "status": daemon_status.get("status", "unknown"),
            "drain_timeout_reported": bool(daemon_status.get("drain_timeout_reported", False)),
            "config_identity": daemon_status.get("config_identity"),
        },
        "boxes": boxes,
    }


def _verified_control_node(node: RemoteNode) -> RemoteNode:
    health = node.call("health")
    if not isinstance(health, Mapping):
        raise RemoteCIError(f"{node.box.name} returned a malformed health response")
    if Path(node.box.remote_exec[0]).name == "ssh":
        peer_address = _health_peer_address(health)
        if peer_address is None:
            reason = health.get("reason")
            if health.get("status") == "unknown":
                detail = reason if isinstance(reason, str) and reason else "reason unavailable"
                raise RemoteCIError(f"{node.box.name} health unknown ({detail})")
            raise RemoteCIError(f"{node.box.name} health response omitted a valid peer address")
        node = node.with_pinned_host(peer_address)
        health = node.call("health")
        if not isinstance(health, Mapping):
            raise RemoteCIError(f"{node.box.name} returned a malformed pinned health response")
        try:
            peer = ipaddress.ip_address(health.get("peer_address")).compressed
        except (TypeError, ValueError) as exc:
            raise RemoteCIError(f"{node.box.name} omitted its pinned SSH peer address") from exc
        if peer != node.pinned_host:
            raise RemoteCIError(f"{node.box.name} health response came from a different SSH peer")
    load = health.get("load")
    measured = load.get("hostname") if isinstance(load, Mapping) else None
    expected = node.box.expected_hostname
    if (not isinstance(measured, str)
            or RemoteRunner._normalize_hostname(measured)
            != RemoteRunner._normalize_hostname(expected)):
        raise RemoteCIError(
            f"{node.box.name} hostname mismatch (expected={expected!r}, measured={measured!r})"
        )
    return node


def _env_check_collection_file(config: DaemonConfig, collect: str | None) -> str:
    root = _profile_root(config)
    if collect is not None:
        return _profile_file_identity(
            collect, repo_root=root, cwd_relative="",
            label="env-check --collect",
        )
    for command in (config.runner.test_command, config.runner.command):
        try:
            files = _profile_command_files(command, label="env-check gate profile")
        except RemoteCIError:
            continue
        if len(files) == 1:
            return _profile_file_identity(
                files[0], repo_root=root, cwd_relative="",
                label="env-check gate profile",
            )
        if files:
            raise ConfigError(
                "env-check gate profile must identify one test file; use --collect"
            )
    raise ConfigError(
        "env-check needs one collection test file from the gate profile or --collect"
    )


def env_check(
    config: DaemonConfig, *, collect: str | None = None,
    boxes: Sequence[str] | None = None, executor: Any = None,
) -> list[dict[str, Any]]:
    """Build and probe the candidate profile directly on each enabled node."""
    names = (
        sorted(name for name, box in config.boxes.items()
               if box.max_concurrent_seats > 0 and name not in config.deny_boxes)
        if boxes is None else list(dict.fromkeys(boxes))
    )
    if not names:
        raise RemoteCIError("env-check has no enabled boxes to check")
    for name in names:
        box = config.boxes.get(name)
        if box is None:
            raise RemoteCIError(f"unknown configured box: {name}")
        if box.max_concurrent_seats <= 0 or name in config.deny_boxes:
            raise RemoteCIError(f"box {name!r} is disabled by the candidate config")
    test_file = _env_check_collection_file(config, collect)
    root = _profile_root(config)
    rows: list[dict[str, Any]] = []
    try:
        runner = RemoteRunner(config, executor=executor)
    except Exception as exc:
        return [{"box": name, "ok": False, "error": str(exc)} for name in names]
    snapshot = None
    try:
        with tempfile.TemporaryDirectory(
                prefix="goalflight-remote-ci-env-check-",
                dir=os.environ.get("TMPDIR") or None) as temporary:
            snapshot = _snapshot_worktree(
                root, "env-check-" + uuid.uuid4().hex,
                Path(temporary), cwd_relative="", caller_env={},
                policy_cache_dir=config.state_dir,
            )
            bundle_path = None
            for name in names:
                source_id = None
                try:
                    node = _verified_control_node(runner.nodes[name])
                    sha = snapshot["snapshot_sha"]
                    spec = ArmSpec(
                        arm="env-check", sha=sha, tip_sha=snapshot["head_sha"],
                        candidate_sha=sha, test_files=(test_file,), selection=(),
                        request_id=snapshot["ref"].rsplit("/", 1)[-1],
                        box=name, overlay=False, snapshot_root=root,
                        head_sha=snapshot["head_sha"], dirty=snapshot["dirty"],
                        rsync_source=True,
                    )
                    source_id, metrics = runner._try_rsync_source(node, spec)
                    if source_id is not None:
                        source = {"rsync_source_id": source_id, "request_id": spec.request_id,
                                  "arm": spec.arm}
                    elif runner._legacy_source_required(metrics):
                        if bundle_path is None:
                            bundle_path = _create_snapshot_bundle(
                                root, snapshot["ref"], snapshot["bundle_path"], sha, None,
                            )
                        source = {"candidate_bundle_path": str(bundle_path)}
                    else:
                        raise RemoteCIError(metrics["source_fallback_reason"])
                    response = node.call(
                        "env-check", **source,
                        candidate_sha=snapshot["snapshot_sha"],
                        repo=config.repo,
                        environment_recipe=_expanded_environment_recipe(config, node.box),
                        python_interpreter=node.box.python_interpreter,
                        test_environment=_build_command_environment(
                            {}, config.runner.env, node.box.env,
                            profile_enabled=config.profile_enabled,
                        ),
                        test_file=test_file,
                        timeout=config.runner.timeout_seconds,
                        checkout_basename=config.checkout_basename,
                        base_overlays=_expanded_base_overlays(config, node.box),
                        seat_sibling_links=_expanded_seat_sibling_links(config, node.box),
                        box_pythonpath=(
                            os.pathsep.join(
                                part for part in node.box.env.get("PYTHONPATH", "").split(os.pathsep)
                                if part
                            )
                            if config.admission_mode == "blocking"
                            else node.box.env.get("PYTHONPATH", "")
                        ),
                        runner_pythonpath=(
                            config.runner.env.get("PYTHONPATH", "")
                            if config.admission_mode == "blocking" else ""
                        ),
                        profile_enabled=config.profile_enabled,
                    )
                    if not isinstance(response, Mapping) or response.get("status") != "ok":
                        raise RemoteCIError("node returned an invalid env-check result")
                    rows.append({"box": name, "ok": True, "error": None})
                except Exception as exc:
                    rows.append({"box": name, "ok": False, "error": str(exc)})
                finally:
                    if source_id is not None:
                        runner._discard_rsync_source(node, source_id)
    except Exception as exc:
        rows = [{"box": name, "ok": False, "error": str(exc)} for name in names]
    finally:
        if snapshot is not None:
            _release_snapshot(
                snapshot["root"], snapshot["ref"], snapshot["snapshot_sha"],
                snapshot["bundle_path"],
            )
    return rows


def cordon_box(
    config: DaemonConfig, box_name: str, reason: str, *,
    executor: Any = None, by: str | None = None,
) -> dict[str, Any]:
    runner = RemoteRunner(config, executor=executor)
    node = runner.nodes.get(box_name)
    if node is None:
        raise RemoteCIError(f"unknown configured box: {box_name}")
    reason = reason.strip() if isinstance(reason, str) else ""
    if not reason:
        raise RemoteCIError("cordon requires a non-empty --reason")
    node = _verified_control_node(node)
    return {"box": box_name, **node.call(
        "cordon", reason=reason, by=by or getpass.getuser(),
        expected_hostname=node.box.expected_hostname,
    )}


def uncordon_box(
    config: DaemonConfig, box_name: str, *, executor: Any = None,
) -> dict[str, Any]:
    runner = RemoteRunner(config, executor=executor)
    node = runner.nodes.get(box_name)
    if node is None:
        raise RemoteCIError(f"unknown configured box: {box_name}")
    node = _verified_control_node(node)
    return {"box": box_name, **node.call(
        "uncordon", expected_hostname=node.box.expected_hostname,
    )}


def cordon_status(
    config: DaemonConfig, box_name: str | None = None, *, executor: Any = None,
) -> list[dict[str, Any]]:
    runner = RemoteRunner(config, executor=executor)
    names = [box_name] if box_name is not None else sorted(runner.nodes)
    reports = []
    for name in names:
        node = runner.nodes.get(name)
        if node is None:
            raise RemoteCIError(f"unknown configured box: {name}")
        node = _verified_control_node(node)
        status = node.call("cordon-status")
        if not isinstance(status, Mapping):
            raise RemoteCIError(f"{name} returned a malformed cordon-status response")
        reports.append({"box": name, **status})
    return reports


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="goalflight_remote_ci")
    parser.add_argument("--config", type=Path)
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("validate")
    submit = subparsers.add_parser("submit")
    submit.add_argument("request", type=Path)
    daemon = subparsers.add_parser("daemon")
    daemon.add_argument("--once", action="store_true")
    run_once = subparsers.add_parser("run-once")
    del run_once
    subparsers.add_parser("health")
    env_check_parser = subparsers.add_parser(
        "env-check",
        help="prepare a candidate environment and verify pytest on each enabled Studio",
    )
    env_check_parser.add_argument(
        "--config", dest="config", type=Path, default=argparse.SUPPRESS,
    )
    env_check_parser.add_argument("--box", action="append")
    env_check_parser.add_argument(
        "--collect", help="one repository-relative test file to collect",
    )
    cordon = subparsers.add_parser("cordon", help="remove a Studio from every project pool")
    cordon.add_argument("box")
    cordon.add_argument("--reason", required=True)
    uncordon = subparsers.add_parser("uncordon", help="return a Studio to the remote-CI pool")
    uncordon.add_argument("box")
    cordon_status_parser = subparsers.add_parser(
        "cordon-status", help="show cordon state and all in-flight work on a Studio",
    )
    cordon_status_parser.add_argument("box", nargs="?")
    subparsers.add_parser("list", help="list durable remote leases")
    in_flight = subparsers.add_parser("in-flight", help="count work preventing a daemon restart")
    in_flight.add_argument("--json", action="store_true")
    drain = subparsers.add_parser("drain", help="hold new submissions until the daemon is idle")
    drain.add_argument("--restart", action="store_true")
    drain.add_argument("--timeout", type=float, default=DAEMON_DRAIN_TIMEOUT_SECONDS)
    drain.add_argument("--swap-config", type=Path)
    drain.add_argument(
        "--abandon-unreachable", action="store_true",
        help="accept the risk and record unreachable resident requests before restart",
    )
    subparsers.add_parser("reap")
    clear = subparsers.add_parser("clear", help="audit and release a dead holder")
    clear.add_argument("--box", required=True)
    clear.add_argument("--run-dir", required=True)
    clear.add_argument("--lease-token", required=True)
    clear.add_argument("--pid")
    clear.add_argument("--start-token")
    gc = subparsers.add_parser("gc", help="show or delete retained run bodies")
    gc.add_argument("--apply", action="store_true")
    legacy_slots = subparsers.add_parser(
        "cleanup-legacy-slots", help="remove old full-copy slot directories after the CoW soak",
    )
    legacy_slots.add_argument("--box", required=True)
    legacy_slots.add_argument("--apply", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command == "env-check" and args.config is None:
        parser.error("env-check requires --config <candidate file>")
    try:
        config_path = args.config
        if config_path is None:
            configured_path = os.environ.get("GOALFLIGHT_REMOTE_CI_CONFIG")
            config_path = (
                Path(configured_path) if configured_path
                else Path.cwd() / ".goal-flight" / "remote-ci.json"
            )
        config = load_config(config_path)
        if args.command == "validate":
            print(f"valid: {config.path}")
        elif args.command == "submit":
            print(submit_request(args.request, config))
        elif args.command == "daemon":
            GateDaemon(config).run(once=args.once)
        elif args.command == "run-once":
            result = GateDaemon(config).poll_once()
            if result is not None:
                print(json.dumps(_redact_secrets(result), sort_keys=True))
        elif args.command == "health":
            print(json.dumps(_redact_secrets(health_census(config)), indent=2, sort_keys=True))
        elif args.command == "env-check":
            rows = env_check(config, collect=args.collect, boxes=args.box)
            for row in rows:
                if row["ok"]:
                    print(f"OK {row['box']}")
                else:
                    detail = " ".join(str(row.get("error") or "unknown failure").split())[-500:]
                    print(_redact_secrets(f"FAIL {row['box']} — {detail}", row))
            return 0 if all(row["ok"] for row in rows) else 1
        elif args.command == "cordon":
            print(json.dumps(
                _redact_secrets(cordon_box(config, args.box, args.reason)),
                indent=2, sort_keys=True,
            ))
        elif args.command == "uncordon":
            print(json.dumps(
                _redact_secrets(uncordon_box(config, args.box)), indent=2, sort_keys=True,
            ))
        elif args.command == "cordon-status":
            reports = cordon_status(config, args.box)
            print(json.dumps(
                _redact_secrets(reports[0] if args.box is not None else reports),
                indent=2, sort_keys=True,
            ))
        elif args.command == "list":
            print(json.dumps(_redact_secrets(list_remote_leases(config)), indent=2, sort_keys=True))
        elif args.command == "in-flight":
            report = in_flight_report(config)
            print(json.dumps(_redact_secrets(report), indent=2, sort_keys=True)
                  if args.json else report["count"])
        elif args.command == "drain":
            if args.timeout <= 0:
                raise RemoteCIError("drain timeout must be positive")
            if args.swap_config is not None and not args.restart:
                raise RemoteCIError("--swap-config requires --restart")
            drain_remote_ci(config, restart=args.restart, timeout=args.timeout,
                            swap_config=args.swap_config,
                            abandon_unreachable=args.abandon_unreachable)
            print(
                "drain complete; daemon_config_identity="
                + json.dumps(
                    _redact_secrets(_daemon_record(config).get("config_identity")),
                    sort_keys=True,
                )
            )
        elif args.command == "reap":
            print(json.dumps(_redact_secrets(RemoteRunner(config).reap()), indent=2, sort_keys=True))
        elif args.command == "clear":
            if bool(args.pid) != bool(args.start_token):
                raise RemoteCIError("clear requires both --pid and --start-token, or neither")
            runner = RemoteRunner(config)
            configured_node = runner.nodes[args.box]
            leases = configured_node.call(
                "list", lease_id=Path(args.run_dir).name,
            )
            matches = [record for record in leases
                       if record.get("run_directory") == args.run_dir
                       and record.get("lease_token") == args.lease_token]
            if len(matches) != 1:
                raise RemoteCIError("clear requires one matching durable lease")
            lease_node = runner._node_for_lease(configured_node, matches[0])
            identity = (
                {"pid": args.pid, "start_token": args.start_token, "run_dir": args.run_dir}
                if args.pid and args.start_token else None
            )
            print(json.dumps(_redact_secrets(lease_node.call(
                "clear",
                run_dir=args.run_dir,
                lease_token=args.lease_token,
                identity=identity,
                operator=RemoteRunner._owner(),
            ), matches), sort_keys=True))
        elif args.command == "gc":
            runner = RemoteRunner(config)
            with cleanup_progress.reporting():
                report = _gc_box_report(runner.nodes, apply=bool(args.apply))
            print(json.dumps(_redact_secrets(report), indent=2, sort_keys=True))
            return 2 if any("error" in box for box in report) else 0
        elif args.command == "cleanup-legacy-slots":
            runner = RemoteRunner(config)
            if args.box not in runner.nodes:
                raise RemoteCIError(f"unknown configured box: {args.box}")
            result = runner.nodes[args.box].call(
                "cleanup-legacy-slots", repo=config.repo, apply=bool(args.apply),
            )
            print(json.dumps(_redact_secrets({"box": args.box, **result}), indent=2, sort_keys=True))
        return 0
    except (RemoteCIError, OSError, subprocess.SubprocessError) as exc:
        print(_redact_secrets(f"goalflight-remote-ci: {exc}", vars(args)), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
