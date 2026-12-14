"""Node-side admission authority, sent through the configured remote executor.

Standard library only. One managed root identifies one physical box's pool.
A token stays held until cleanup has verified the workload tree is dead and
written released under the admission lock. Closing the token fd is not
enough: a draining lease keeps the slot and the token index.
"""
from __future__ import annotations

import base64
import builtins
import contextlib
import ctypes
import errno
import fcntl
import gzip
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import uuid


def _scrub_process_environment():
    credential_components = {
        "TOKEN", "TOKENS", "SECRET", "SECRETS", "PASSWORD", "PASSWD",
        "CREDENTIAL", "CREDENTIALS", "AUTH",
    }
    for name in tuple(os.environ):
        upper_name = name.upper()
        if upper_name.startswith("GOALFLIGHT_REMOTE_CI_"):
            continue
        components = upper_name.split("_")
        if (credential_components.intersection(components)
                or upper_name.endswith(("_KEY", "_APIKEY"))
                or upper_name == "APIKEY"):
            os.environ.pop(name, None)


# One file per machine, not per project root. The first managed root is pinned
# here; a later request that names a different root is refused so it cannot
# open a second token pool on this box.
AUTHORITY_FILE = Path.home() / ".goal-flight" / "remote-ci" / "authority.json"
SUCCESS_KEEP = 20
SUCCESS_AGE_SECONDS = 7 * 24 * 3600
FAILURE_KEEP = 50
FAILURE_AGE_SECONDS = 14 * 24 * 3600
RUN_BODY_RETENTION_FLOOR_SECONDS = 24 * 3600
MIN_RESULT_RETENTION_SECONDS = RUN_BODY_RETENTION_FLOOR_SECONDS
RELEASED_PAYLOAD_GRACE_SECONDS = 6 * 60 * 60
BASE_GENERATION_KEEP = 2
SEAT_MINT_BASE_MAX_AGE_SECONDS = 7 * 24 * 3600
MINT_BASE_FORMAT = 1
# Idle seat clones kept after a run releases. Further releases delete their
# checkout. Repos whose plain checkout is larger than 5 GiB keep one.
# GOALFLIGHT_REMOTE_CI_WARM_SEAT_CAP overrides the count before that reduction.
DEFAULT_WARM_SEATS_PER_REPO = 2
LARGE_PLAIN_SEAT_BYTES = 5 * 1024 * 1024 * 1024
LARGE_REPO_WARM_SEATS = 1
WARM_SEAT_CAP_ENV = "GOALFLIGHT_REMOTE_CI_WARM_SEAT_CAP"
GC_PASS_DEADLINE_SECONDS = 8.0
GC_OPERATOR_REPO_PASS_SECONDS = 120.0
GC_OPERATOR_STEP_SECONDS = 45.0
GC_PASS_MAX_BYTES = 2 * 1024 * 1024 * 1024
REMOTE_CI_RUN_GC_INTERVAL_SECONDS = 60
SUBMITTED_TICKET_TTL_SECONDS = 24 * 3600
UPLOAD_TTL_SECONDS = 24 * 3600
ADMIT_LOOP_INTERVAL_SECONDS = 1.0
PROTOCOL_VERSION = 5
# Owner saturation rule (2026-10-19): refuse at 2x physical cores and 95% busy.
SATURATION_LOAD_FACTOR = 2
SATURATION_BUSY_FRACTION = 0.95
# Wait a minute before publishing a recovered result so an interrupted result
# publication can settle. Keep it available for five minutes after publication
# and again after owner harvest starts, giving the owner time to fetch streams.
# Retry an unprovable tree once a minute instead of rescanning every admit pass.
WORKLOAD_LOST_RESULT_GRACE_SECONDS = 60.0
WORKLOAD_LOST_HARVEST_GRACE_SECONDS = 300.0
WORKLOAD_LOST_RELEASE_RETRY_SECONDS = 60.0
DEFAULT_RESULT_TAIL_BYTES = 16 * 1024
SETUP_TIMEOUT_SECONDS = 300
# 300 seconds is 15x the 20-second cancel wait, leaving room for process-tree
# scans while staying below the observed 30-290 minute finalization stalls.
FINALIZATION_MAX_S = 300
DEFAULT_REMOTE_RUN_TIMEOUT_SECONDS = 7200
PROCESS_REAP_TIMEOUT_SECONDS = 5.0
WORKLOAD_START_GATE_TIMEOUT_SECONDS = 60.0
# Keep these budgets aligned with the controller's bundle preparation,
# basis-status, and transfer limits. The node helper is installed separately,
# so the existing enqueue protocol carries no new command-window field.
BUNDLE_PREPARATION_TIMEOUT_SECONDS = 300.0
BUNDLE_BASIS_TIMEOUT_SECONDS = 30.0
# Match the controller's hard ceiling for size-based bundle transfers.
BUNDLE_TRANSFER_TIMEOUT_SECONDS = 30 * 60.0
# Retired basis and lease refs hold old commits for the 5-minute build budget
# + 30-minute transfer budget + 5-minute margin (40 minutes total). This is
# measured from when the ref is retired, not Git's object or pack mtime, so a
# packed basis read just before submit remains reachable for the whole window.
MIRROR_GC_PRUNE_GRACE_SECONDS = (
    BUNDLE_PREPARATION_TIMEOUT_SECONDS + BUNDLE_TRANSFER_TIMEOUT_SECONDS + 5 * 60
)
RETIRED_REF_PREFIX = "refs/goalflight/remote-ci/retired/"
JOB_SOURCE_REF_PREFIX = "refs/goalflight/jobs/"
JOB_SOURCE_REFUSED = 78
MAX_SUBMIT_BUNDLE_BYTES = 512 * 1024 * 1024
POOL_LOCK_OPERATION_TIMEOUT_SECONDS = 20.0
MIRROR_GC_TIMEOUT_SECONDS = 120.0
# Repack mirrors once the pack count is high enough to waste substantial disk.
MIRROR_PACK_REPACK_THRESHOLD = 4
MAX_RESULT_TAIL_BYTES = 64 * 1024
RESULT_INDEX_MAX_BYTES = 4 * 1024 * 1024
MAX_FETCH_BYTES = 256 * 1024
MAX_RESULT_ARTIFACT_BYTES = 128 * 1024 * 1024
RESULT_ARTIFACT_LIMIT_ENV = "GOALFLIGHT_REMOTE_CI_MAX_RESULT_ARTIFACT_BYTES"
NO_PROGRESS_TIMEOUT_ENV = "GOALFLIGHT_REMOTE_CI_NO_PROGRESS_TIMEOUT_SECONDS"
GC_TRASH_NAME = ".gc-trash"
GC_RUN_BODY_METADATA_NAMES = ("lease.json", "result.json", "exit.json")
RESIDENT_PAIR_GC_ROOT = ".resident-pair-gc"
RESIDENT_PAIR_GC_SCHEMA = "goalflight.remote-ci.resident-pair-gc.v1"
TREE_GRACE_SECONDS = 0.3
WORKLOAD_REAP_PASS_SECONDS = 5.0
WORKLOAD_REAP_PASS_RUN_LIMIT = 4
# Distinct from a dead workload. 75 is the retryable capacity refusal.
# 77 is not used: callers were treating 77 as remote death.
EXIT_CAPACITY = 75
EXIT_CANCELLED = 130
EXIT_DEADLINE = 124
EXIT_ARTIFACT_LIMIT = 125
MEMORY_SAMPLE_INTERVAL_SECONDS = 5.0
UNMARKED_MARKER_CACHE_SECONDS = 25.0
CENSUS_PRELEASE_MARGIN_S = 300
UNREADABLE_ANCESTRY_MAX_HOPS = 32
# LP64 macOS SDK layout: offsetof(struct kinfo_proc, kp_eproc.e_ppid)
# and offsetof(struct kinfo_proc, kp_eproc.e_ucred.cr_uid).
_KINFO_PROC_E_PPID_OFFSET = 560
_KINFO_PROC_E_UID_OFFSET = 420
PINNED_REQUIREMENT = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9._-]*(?:\[[A-Za-z0-9._,-]+\])?=="
    r"[A-Za-z0-9][A-Za-z0-9.!+_-]*"
)
PROJECT_VENV_SCHEME_VERSION = 'private-editable-v1'
PROC_PIDTBSDINFO = 3
_LEASE_ENV_MARKER = "GOALFLIGHT_REMOTE_CI_LEASE"
_KERN_PROCARGS2 = 49
_MAX_PROCARGS2_BYTES = 4 * 1024 * 1024
# Not in the public SDK header. The kernel accepts flavor 20 and returns
# 40 bytes: two coalition ids, then three reserved uint64s. The first id is
# the resource coalition. proc_listcoalitions is not in libproc; members are
# found by scanning proc_listallpids.
PROC_PIDCOALITIONINFO = 20


class _CoalInfo(ctypes.Structure):
    _fields_ = [("ids", ctypes.c_uint64 * 2), ("reserved", ctypes.c_uint64 * 3)]


class _RUsageInfoV2(ctypes.Structure):
    # Field order and widths match xnu bsd/sys/resource.h struct rusage_info_v2.
    _fields_ = [
        ("ri_uuid", ctypes.c_uint8 * 16),
        ("ri_user_time", ctypes.c_uint64),
        ("ri_system_time", ctypes.c_uint64),
        ("ri_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_interrupt_wkups", ctypes.c_uint64),
        ("ri_pageins", ctypes.c_uint64),
        ("ri_wired_size", ctypes.c_uint64),
        ("ri_resident_size", ctypes.c_uint64),
        ("ri_phys_footprint", ctypes.c_uint64),
        ("ri_proc_start_abstime", ctypes.c_uint64),
        ("ri_proc_exit_abstime", ctypes.c_uint64),
        ("ri_child_user_time", ctypes.c_uint64),
        ("ri_child_system_time", ctypes.c_uint64),
        ("ri_child_pkg_idle_wkups", ctypes.c_uint64),
        ("ri_child_interrupt_wkups", ctypes.c_uint64),
        ("ri_child_pageins", ctypes.c_uint64),
        ("ri_child_elapsed_abstime", ctypes.c_uint64),
        ("ri_diskio_bytesread", ctypes.c_uint64),
        ("ri_diskio_byteswritten", ctypes.c_uint64),
    ]


class _ProcBsdInfo(ctypes.Structure):
    _fields_ = [
        ("pbi_flags", ctypes.c_uint32),
        ("pbi_status", ctypes.c_uint32),
        ("pbi_xstatus", ctypes.c_uint32),
        ("pbi_pid", ctypes.c_uint32),
        ("pbi_ppid", ctypes.c_uint32),
        ("pbi_uid", ctypes.c_uint32),
        ("pbi_gid", ctypes.c_uint32),
        ("pbi_ruid", ctypes.c_uint32),
        ("pbi_rgid", ctypes.c_uint32),
        ("pbi_svuid", ctypes.c_uint32),
        ("pbi_svgid", ctypes.c_uint32),
        ("rfu_1", ctypes.c_uint32),
        ("pbi_comm", ctypes.c_char * 16),
        ("pbi_name", ctypes.c_char * 32),
        ("pbi_nfiles", ctypes.c_uint32),
        ("pbi_pgid", ctypes.c_uint32),
        ("pbi_pjobc", ctypes.c_uint32),
        ("e_tdev", ctypes.c_uint32),
        ("e_tpgid", ctypes.c_uint32),
        ("pbi_nice", ctypes.c_int32),
        ("pbi_start_tvsec", ctypes.c_uint64),
        ("pbi_start_tvusec", ctypes.c_uint64),
    ]


def _libproc():
    lib = getattr(_libproc, "handle", None)
    if lib is not None:
        return lib
    lib = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    lib.proc_listallpids.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.proc_listallpids.restype = ctypes.c_int
    lib.proc_pidinfo.argtypes = [
        ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    lib.proc_pidinfo.restype = ctypes.c_int
    _libproc.handle = lib
    return lib


def _stage_json(path, value):
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex)
    temporary.write_text(json.dumps(value))
    return temporary


def _publish_staged_json(temporary, path):
    Path(temporary).replace(Path(path))


def write_json(path, value):
    path = Path(path)
    if path.name == "result.json" and isinstance(value, dict):
        value = dict(value)
        if "peak_footprint_bytes" not in value:
            try:
                lease = json.loads((path.parent / "lease.json").read_text(encoding="utf-8"))
            except (OSError, UnicodeError, ValueError, TypeError):
                lease = {}
            peak = lease.get("peak_footprint_bytes") if isinstance(lease, dict) else None
            value["peak_footprint_bytes"] = peak
    temporary = _stage_json(path, value)
    _publish_staged_json(temporary, path)


def _fsync_file(path):
    """Fsync a file and its directory. False if that proof cannot be made."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        dirfd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    except OSError:
        return False
    return True


def read_json(path):
    return json.loads(path.read_text())


_TIMING_RECORD = None
_CWD_SNAPSHOT_UNSET = object()
_CPU_TICK_SAMPLE = None
_BOOT_SESSION_UNSET = object()
_BOOT_SESSION_CACHE = _BOOT_SESSION_UNSET
_JOB_LIST_UNSET = object()


class _HostCpuLoadInfo(ctypes.Structure):
    _fields_ = [("ticks", ctypes.c_uint32 * 4)]


def _host_cpu_ticks():
    """Return mach CPU ticks in user, system, idle, and nice order."""
    if sys.platform != "darwin":
        return None
    try:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        host_self = lib.mach_host_self
        host_self.restype = ctypes.c_uint
        statistics = lib.host_statistics64
        statistics.argtypes = [ctypes.c_uint, ctypes.c_int,
                               ctypes.POINTER(_HostCpuLoadInfo),
                               ctypes.POINTER(ctypes.c_uint)]
        statistics.restype = ctypes.c_int
        info = _HostCpuLoadInfo()
        count = ctypes.c_uint(ctypes.sizeof(info) // ctypes.sizeof(ctypes.c_int))
        host = host_self()
        try:
            if statistics(host, 3, ctypes.byref(info), ctypes.byref(count)) != 0:
                return None
            if count.value != 4:
                return None
            return tuple(int(value) for value in info.ticks)
        finally:
            try:
                deallocate = lib.mach_port_deallocate
                deallocate.argtypes = [ctypes.c_uint, ctypes.c_uint]
                deallocate.restype = ctypes.c_int
                task_self = getattr(lib, "mach_task_self", None)
                task = (task_self() if task_self is not None
                        else ctypes.c_uint.in_dll(lib, "mach_task_self_").value)
                deallocate(task, host)
            except (AttributeError, OSError, TypeError, ValueError):
                # Port cleanup is best effort; never discard a valid CPU sample.
                pass
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def _cpu_idle_fraction(before, after):
    """Convert mach tick deltas to idle fraction (idle ticks / all CPU ticks)."""
    if (not isinstance(before, (tuple, list)) or len(before) != 4
            or not isinstance(after, (tuple, list)) or len(after) != 4):
        return None
    # mach returns uint32 tick counters. Modulo deltas handle their wrap; the
    # unit check is ticks / ticks, so the result is a dimensionless fraction.
    if any(type(value) is not int or not 0 <= value <= 0xffffffff
           for value in (*before, *after)):
        return None
    deltas = [((b - a) & 0xffffffff) for a, b in zip(before, after)]
    total = sum(deltas)
    if total <= 0:
        return None
    idle = deltas[2]
    if idle > total:
        return None
    return idle / total


def _native_cpu_busy_fraction(root=None):
    global _CPU_TICK_SAMPLE
    current = _host_cpu_ticks()
    if current is None:
        # Recover one missing initial read by taking a new baseline and a
        # longer in-process interval before declaring CPU utilization unknown.
        time.sleep(0.5)
        before = _host_cpu_ticks()
        if before is None:
            raise ValueError("unknown node CPU utilization")
        time.sleep(0.5)
        current = _host_cpu_ticks()
        if current is None:
            raise ValueError("unknown node CPU utilization")
        idle = _cpu_idle_fraction(before, current)
        if idle is None:
            raise ValueError("unknown node CPU utilization")
        sampled_at = time.time()
        _CPU_TICK_SAMPLE = current
        cache_path = Path(root).parent / ".cpu-load-sample.json" if root is not None else None
        if cache_path is not None:
            write_json(cache_path, {"ticks": list(current), "wall_time": sampled_at,
                                    "boot_session": _boot_session_id()})
        return 1.0 - idle
    sampled_at = time.time()
    previous = _CPU_TICK_SAMPLE
    cache_path = Path(root).parent / ".cpu-load-sample.json" if root is not None else None
    if previous is None and cache_path is not None:
        try:
            cached = read_json(cache_path)
            ticks = cached.get("ticks")
            cached_at = cached.get("wall_time")
            cached_boot = cached.get("boot_session")
            valid_ticks = (isinstance(ticks, list) and len(ticks) == 4
                           and all(type(value) is int and 0 <= value <= 0xffffffff
                                   for value in ticks))
            if (valid_ticks
                    and isinstance(cached_at, (int, float))
                    and not isinstance(cached_at, bool)
                    and 0 <= sampled_at - cached_at <= 10.0
                    and cached_boot == _boot_session_id()):
                previous = tuple(ticks)
        except (OSError, ValueError, TypeError, AttributeError):
            pass
    if previous is not None and _cpu_idle_fraction(previous, current) is None:
        # CPU ticks are cumulative per CPU. Two helpers can read and publish the
        # same cache value, so identical samples have a zero delta and no ratio.
        previous = None
    # A missing or rejected cross-call baseline is normal: each remote helper
    # invocation is a fresh process. Measure a short interval in this process.
    if previous is None:
        before = current
        time.sleep(0.225)
        after = _host_cpu_ticks()
        previous = before
        if after is None or _cpu_idle_fraction(previous, after) is None:
            # A second helper may have sampled the same tick boundary; widen
            # once if the read failed or had no delta, so only a persistently
            # unusable probe is reported as unknown.
            time.sleep(0.5)
            after = _host_cpu_ticks()
            if after is None:
                raise ValueError("unknown node CPU utilization")
        current = after
        sampled_at = time.time()
    # Refresh even a rejected baseline so the next process has a fast path.
    _CPU_TICK_SAMPLE = current
    if cache_path is not None:
        write_json(cache_path, {"ticks": list(current), "wall_time": sampled_at,
                                "boot_session": _boot_session_id()})
    idle = _cpu_idle_fraction(previous, current) if previous is not None else None
    if idle is None:
        raise ValueError("unknown node CPU utilization")
    return 1.0 - idle


def _prime_cpu_tick_sample(managed):
    """Seed the cross-invocation tick baseline once, without spawning a tool."""
    if sys.platform != "darwin" or not managed.is_dir():
        return
    cache_path = managed / ".cpu-load-sample.json"
    if cache_path.exists():
        return
    ticks = _host_cpu_ticks()
    if ticks is not None:
        write_json(cache_path, {"ticks": list(ticks), "wall_time": time.time(),
                                "boot_session": _boot_session_id()})

# This helper is copied to remote nodes as a standalone script. Keep the
# narrow stderr allowlist here instead of adding a runtime import dependency.
_LSOF_MOUNT_STAT_WARNING = re.compile(
    r"lsof: WARNING: can't stat\(\) \S+ file system .+"
)
_LSOF_MOUNT_STAT_CONTINUATIONS = (
    re.compile(r"Output information may be incomplete\."),
    re.compile(r'assuming "dev=[0-9A-Fa-f]+" from mount table'),
)


def _lsof_stderr_is_mount_stat_warnings_only(stderr):
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", "replace")
    in_group = False
    for raw in (stderr or "").splitlines():
        line = raw.strip()
        if not line:
            continue
        if _LSOF_MOUNT_STAT_WARNING.fullmatch(line):
            in_group = True
            continue
        if in_group and any(
            pattern.fullmatch(line) for pattern in _LSOF_MOUNT_STAT_CONTINUATIONS
        ):
            continue
        return False
    return True


def _timing_mark(step):
    if _TIMING_RECORD is not None:
        _TIMING_RECORD["events"].append({
            "step": step,
            "monotonic_ns": time.monotonic_ns(),
        })


def _begin_timing_record(request):
    global _TIMING_RECORD
    timing_dir = os.environ.get("GOALFLIGHT_REMOTE_CI_TIMING_DIR")
    if not timing_dir:
        return
    directory = Path(timing_dir).expanduser()
    try:
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    except OSError:
        # Opt-in diagnostics must never stop the request they would measure.
        return
    try:
        load_average = list(os.getloadavg())
    except (AttributeError, OSError):
        load_average = None
    call_id = f"{os.getpid()}-{uuid.uuid4().hex}"
    _TIMING_RECORD = {
        "call_id": call_id,
        "operation": request.get("operation"),
        "request_id": request.get("request_id"),
        "hostname": socket.gethostname(),
        "load_average": load_average,
        "events": [],
        "path": directory / f"{call_id}.json",
    }


def _write_timing_record():
    global _TIMING_RECORD
    record = _TIMING_RECORD
    _TIMING_RECORD = None
    if record is None:
        return
    path = record.pop("path")
    try:
        write_json(path, record)
    except OSError:
        # Diagnostics must not turn a completed non-idempotent request into a
        # lost response that a caller might mistake for an unexecuted call.
        pass


def try_lock(path):
    handle = path.open('a+')
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return handle
    except BlockingIOError:
        handle.close()
        return None


def locked(path):
    handle = try_lock(path)
    if handle is None:
        return True
    handle.close()
    return False


def locked_existing(path):
    """Check a retained lock without creating a new lock file."""
    try:
        handle = path.open('r+')
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return False
        except BlockingIOError:
            return True
    finally:
        handle.close()


def _gc_holder_unlocked(run):
    """True only when an existing holder lock can be acquired without creating it."""
    path = Path(run) / "holder.lock"
    try:
        handle = path.open("r+")
    except OSError:
        return False
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False
    finally:
        handle.close()


def limits(root, *, fallback_policy=None):
    try:
        policy = read_json(root / 'policy.json')
    except FileNotFoundError:
        if fallback_policy is None:
            raise
        policy = dict(fallback_policy)
    caps = root / 'caps.json'
    if caps.exists():
        for key, value in read_json(caps).items():
            if key not in {'p_cores', 'token_pool_size', 'self_cap'}:
                raise ValueError('unknown live cap: ' + key)
            if type(value) is not int or value <= 0:
                raise ValueError('live caps must be positive integers')
            # A live cap can lower the shared budget, never enlarge it.
            policy[key] = min(value, policy[key]) if key in policy else value
    return policy


def sample(root, python_interpreter, *, fallback_policy=None):
    policy = limits(root, fallback_policy=fallback_policy)
    tools = {
        'python': bool(python_interpreter and os.path.isabs(python_interpreter)
                       and os.access(python_interpreter, os.X_OK)),
        'node': shutil.which('node') is not None,
        'git': shutil.which('git') is not None,
    }
    missing = [name for name, available in tools.items() if not available]
    if missing:
        raise ValueError('required tool unavailable: ' + ', '.join(missing))
    try:
        sampled_load = tuple(os.getloadavg())
        if (len(sampled_load) != 3
                or any(not math.isfinite(value) or value < 0 for value in sampled_load)):
            sampled_load = None
    except (AttributeError, OSError, TypeError, ValueError):
        sampled_load = None
    try:
        busy = _native_cpu_busy_fraction(root)
    except (OSError, ValueError):
        busy = None
    if (not isinstance(busy, (int, float)) or not math.isfinite(busy)
            or not 0 <= busy <= 1):
        busy = None
    load = sampled_load[0] if sampled_load is not None else None
    return {'hostname': socket.gethostname(), 'load1': load,
            'load_average': list(sampled_load) if sampled_load is not None else None,
            'cpu_busy_fraction': busy, 'tools': tools, **policy}


def ssh_peer_address():
    """Return the address this SSH session reached, never a re-resolved name."""
    connection = os.environ.get('SSH_CONNECTION', '').split()
    if len(connection) != 4:
        raise ValueError('SSH_CONNECTION does not identify the remote peer address')
    try:
        return ipaddress.ip_address(connection[2]).compressed
    except ValueError as exc:
        raise ValueError('SSH_CONNECTION has an invalid remote peer address') from exc


_LEASE_ABSENT = object()
_LEASE_CORRUPT = object()


def _read_run_lease(run):
    """Read lease.json as a dict, or return the absent/corrupt state."""
    try:
        value = read_json(Path(run) / "lease.json")
    except FileNotFoundError:
        return _LEASE_ABSENT
    except (OSError, ValueError):
        return _LEASE_CORRUPT
    return value if isinstance(value, dict) else _LEASE_CORRUPT


def record(run):
    value = _read_run_lease(run)
    if value is _LEASE_ABSENT:
        raise FileNotFoundError(run / "lease.json")
    if not isinstance(value, dict):
        raise ValueError("run lease is unreadable")
    value.update(read_json(run / 'owner.json'))
    return value


def stream_receipt(path, tail_bytes):
    """Hash only the retained tail of a completed capture."""
    digest = hashlib.sha256()
    tail = bytearray()
    try:
        stream = path.open('rb')
    except FileNotFoundError:
        return {
            'available': False,
            'size_bytes': 0,
            'sha256': hashlib.sha256(b'').hexdigest(),
            'tail': {
                'text': '', 'bytes_base64': '', 'truncated': False,
                'omitted_bytes': 0,
            },
        }
    with stream:
        before = os.fstat(stream.fileno())
        size = before.st_size
        tail_start = max(0, size - tail_bytes)
        stream.seek(tail_start)
        remaining = size - tail_start
        while remaining:
            chunk = stream.read(min(1024 * 1024, remaining))
            if not chunk:
                raise OSError(f'{path.name} capture changed while its receipt was read')
            digest.update(chunk)
            tail.extend(chunk)
            remaining -= len(chunk)
        after = os.fstat(stream.fileno())
        if before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
            raise OSError(f'{path.name} capture changed while its receipt was read')
    tail_bytes_value = bytes(tail)
    omitted = size - len(tail_bytes_value)
    return {
        'available': True,
        'size_bytes': size,
        # sha256 is the digest of the retained tail, not the whole capture.
        'sha256': digest.hexdigest(),
        'tail': {
            'text': tail_bytes_value.decode('utf-8', errors='replace'),
            'bytes_base64': base64.b64encode(tail_bytes_value).decode('ascii'),
            'truncated': omitted > 0,
            'omitted_bytes': omitted,
        },
    }


def fetch_stream(run, request, *, original_stream_size=None):
    name = request.get('stream')
    if name not in ('stdout', 'stderr'):
        raise ValueError('stream must be stdout or stderr')
    last_kb = request.get('last_kb')
    if isinstance(last_kb, bool) or not isinstance(last_kb, int) or last_kb < 1:
        raise ValueError('last_kb must be a positive integer')
    requested = last_kb * 1024
    path = run / name
    initial = path.stat()
    stream_size = initial.st_size
    if requested > MAX_FETCH_BYTES:
        return {
            'status': 'refused',
            'stream': name,
            'stream_size_bytes': stream_size,
            'requested_bytes': requested,
            'cap_bytes': MAX_FETCH_BYTES,
            'error': (
                f'{name} stream is {stream_size} bytes; requested tail is {requested} '
                f'bytes, above fetch cap {MAX_FETCH_BYTES} bytes'
            ),
        }
    with path.open('rb') as stream:
        before = os.fstat(stream.fileno())
        if (initial.st_size != before.st_size
                or initial.st_mtime_ns != before.st_mtime_ns):
            raise OSError(f'{name} capture changed after completion')
        returned = min(before.st_size, requested)
        stream.seek(stream_size - returned)
        body = stream.read(returned)
        after = os.fstat(stream.fileno())
        if (before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns):
            raise OSError(f'{name} capture changed after completion')
    if len(body) != returned:
        raise OSError(f'{name} capture changed after completion')
    compressed = gzip.compress(body, mtime=0)
    if (isinstance(original_stream_size, bool)
            or not isinstance(original_stream_size, int)
            or original_stream_size < stream_size):
        original_stream_size = stream_size
    omitted = original_stream_size - len(body)
    return {
        'status': 'ok',
        'stream': name,
        'compression': 'gzip',
        'stream_size_bytes': original_stream_size,
        'requested_bytes': requested,
        'size_bytes': len(body),
        'truncated': omitted > 0,
        'omitted_bytes': omitted,
        'sha256': hashlib.sha256(body).hexdigest(),
        'body_gzip_base64': base64.b64encode(compressed).decode('ascii'),
    }


def fetch_artifact(run, request):
    name = request.get('artifact')
    paths = {
        'junitxml': 'pytest-results.xml',
        'report_log': 'pytest-report.jsonl',
    }
    if not isinstance(name, str) or name not in paths:
        raise ValueError('artifact must be junitxml or report_log')
    try:
        command = read_json(Path(run) / 'command.json')
    except FileNotFoundError:
        command = None
    command_env = command.get('env') if isinstance(command, dict) else None
    cap_bytes = _result_artifact_limit_bytes(command_env)
    path = Path(run) / paths[name]
    try:
        info = path.lstat()
    except FileNotFoundError:
        return {'status': 'missing', 'artifact': name}
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f'{name} result artifact is not a regular file')
    if info.st_size > cap_bytes:
        return {
            'status': 'refused', 'artifact': name,
            'size_bytes': info.st_size,
            'cap_bytes': cap_bytes,
            'error': (
                f'{name} result artifact is {info.st_size} bytes; '
                f'cap is {cap_bytes} bytes'
            ),
        }
    descriptor = os.open(
        path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0),
    )
    try:
        before = os.fstat(descriptor)
        if not stat.S_ISREG(before.st_mode) or before.st_size > cap_bytes:
            raise ValueError(f'{name} result artifact changed while it was opened')
        chunks = []
        remaining = before.st_size
        while remaining:
            chunk = os.read(descriptor, min(1024 * 1024, remaining))
            if not chunk:
                raise OSError(f'{name} result artifact changed while it was read')
            chunks.append(chunk)
            remaining -= len(chunk)
        after = os.fstat(descriptor)
        if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns)):
            raise OSError(f'{name} result artifact changed while it was read')
    finally:
        os.close(descriptor)
    body = b''.join(chunks)
    compressed = gzip.compress(body, mtime=0)
    return {
        'status': 'ok', 'artifact': name, 'compression': 'gzip',
        'size_bytes': len(body), 'sha256': hashlib.sha256(body).hexdigest(),
        'truncated': False,
        'body_gzip_base64': base64.b64encode(compressed).decode('ascii'),
    }


def _result_artifact_limit_bytes(command_env):
    raw = command_env.get(RESULT_ARTIFACT_LIMIT_ENV) if isinstance(command_env, dict) else None
    if raw is None:
        return MAX_RESULT_ARTIFACT_BYTES
    if not isinstance(raw, str) or not re.fullmatch(r'[1-9][0-9]*', raw):
        raise ValueError(f'{RESULT_ARTIFACT_LIMIT_ENV} must be a positive integer')
    return int(raw)


def _oversized_result_artifact(run, cap_bytes):
    for name, filename in (
        ('junitxml', 'pytest-results.xml'),
        ('report_log', 'pytest-report.jsonl'),
    ):
        try:
            info = (Path(run) / filename).lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISREG(info.st_mode) and info.st_size > cap_bytes:
            return name, info.st_size
    return None


def identity_matches(run, identity):
    current = record(run).get('remote_run', {})
    return all(current.get(key) == identity.get(key) and current.get(key)
               for key in ('pid', 'start_token', 'run_dir'))


def authority_file():
    override = getattr(builtins, "_GOALFLIGHT_REMOTE_CI_AUTHORITY", None)
    if override:
        return Path(override)
    return AUTHORITY_FILE


def cordon_marker_file():
    override = getattr(builtins, "_GOALFLIGHT_REMOTE_CI_CORDON_FILE", None)
    if override:
        return Path(override)
    return Path.home() / ".goal-flight" / "remote-ci-cordon.json"


def _hostname_key(value):
    normalized = str(value or "").strip().lower()
    return normalized[:-6] if normalized.endswith(".local") else normalized


def _read_cordon_marker():
    marker = cordon_marker_file()
    try:
        value = read_json(marker)
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {"reason": "cordon-marker-unreadable", "by": None, "at": None}
    if not isinstance(value, dict):
        return {"reason": "cordon-marker-unreadable", "by": None, "at": None}
    return value


def _write_cordon_marker(value):
    marker = cordon_marker_file()
    marker.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = _stage_json(marker, value)
    try:
        os.chmod(temporary, 0o600)
        if not _fsync_file(temporary):
            raise ValueError("cordon marker could not be made durable")
        _publish_staged_json(temporary, marker)
        if not _fsync_file(marker):
            raise ValueError("cordon marker replacement could not be made durable")
    finally:
        Path(temporary).unlink(missing_ok=True)


def _remove_cordon_marker():
    marker = cordon_marker_file()
    try:
        marker.unlink()
    except FileNotFoundError:
        return
    directory = os.open(str(marker.parent), os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _verify_cordon_hostname(request):
    expected = request.get("expected_hostname")
    measured = socket.gethostname()
    if (not isinstance(expected, str) or not expected.strip()
            or _hostname_key(expected) != _hostname_key(measured)):
        raise ValueError(
            f"hostname mismatch (expected={expected!r}, measured={measured!r})"
        )
    return measured


def pin_managed_root(managed):
    """Return the one managed root for this box, or refuse a second one."""
    managed = Path(managed).expanduser()
    path = authority_file()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    handle = path.open("a+")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.seek(0)
        raw = handle.read()
        wanted = os.path.normpath(str(managed))
        if raw.strip():
            pinned = os.path.normpath(json.loads(raw)["managed_root"])
            if pinned != wanted:
                raise ValueError("this box already has one admission authority at " + pinned)
            _prime_cpu_tick_sample(Path(pinned))
            return Path(pinned)
        handle.seek(0)
        handle.truncate()
        handle.write(json.dumps({"managed_root": wanted}))
        handle.flush()
        _prime_cpu_tick_sample(managed)
        return Path(wanted)
    finally:
        handle.close()


def safe_repo(value):
    if isinstance(value, str) and len(value) > 64:
        raise ValueError('repo must be at most 64 characters')
    if not isinstance(value, str) or not value or not value[0].isalnum():
        return "default"
    if not all(ch.isalnum() or ch in "_.-" for ch in value):
        return "default"
    return value


def directory_bytes(path):
    total = 0
    if not path.is_dir():
        return 0
    for child in path.rglob("*"):
        try:
            if child.is_file() and not child.is_symlink():
                total += child.stat().st_size
        except OSError:
            continue
    return total


def _gc_tree_bytes(path, deadline):
    """Count regular-file bytes without following links or outliving this pass."""
    path = Path(path)
    if path.is_symlink():
        return 0
    if path.is_file():
        try:
            return path.stat(follow_symlinks=False).st_size
        except OSError:
            return None
    if not path.is_dir():
        return 0
    total = 0
    pending = [path]
    while pending:
        if time.monotonic() >= deadline:
            return None
        current = pending.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    if time.monotonic() >= deadline:
                        return None
                    if entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        pending.append(Path(entry.path))
                    elif entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
        except OSError:
            return None
    return total


def _gc_prune_tree(path, *, apply, budget, deadline, preserve_root_names=()):
    """Delete regular files up to the shared byte/deadline budget."""
    path = Path(path)
    if time.monotonic() >= deadline or path.is_symlink():
        return 0, False
    if not path.is_dir():
        try:
            size = path.stat(follow_symlinks=False).st_size if path.is_file() else 0
        except OSError:
            return 0, False
        if size > budget[0]:
            return 0, False
        if apply:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                return 0, False
        budget[0] -= size
        return size, not path.exists() if apply else True

    pending = [path]
    directories = []
    bytes_used = 0
    complete = True
    while pending:
        if time.monotonic() >= deadline:
            complete = False
            break
        current = pending.pop()
        directories.append(current)
        try:
            with os.scandir(current) as entries:
                children = sorted(entries, key=lambda entry: entry.name)
        except OSError:
            complete = False
            continue
        for entry in children:
            if time.monotonic() >= deadline:
                complete = False
                break
            child = Path(entry.path)
            if current == path and entry.name in preserve_root_names:
                complete = False
                continue
            try:
                if entry.is_symlink():
                    if apply:
                        child.unlink(missing_ok=True)
                elif entry.is_dir(follow_symlinks=False):
                    pending.append(child)
                elif entry.is_file(follow_symlinks=False):
                    size = entry.stat(follow_symlinks=False).st_size
                    if size > budget[0]:
                        complete = False
                        continue
                    if apply:
                        child.unlink(missing_ok=True)
                        if child.exists():
                            complete = False
                            continue
                    budget[0] -= size
                    bytes_used += size
            except OSError:
                complete = False
    if apply:
        for current in reversed(directories):
            if time.monotonic() >= deadline:
                complete = False
                break
            try:
                current.rmdir()
            except OSError:
                complete = False
    if apply:
        if time.monotonic() >= deadline:
            complete = False
        else:
            complete = complete and not path.exists()
    return bytes_used, complete


def _gc_trash_parent(path):
    return Path(path) / GC_TRASH_NAME


def _gc_move_to_trash(path, *, deadline):
    """Atomically remove a live path from service before incremental pruning."""
    path = Path(path)
    if (time.monotonic() >= deadline or path.is_symlink()
            or not path.exists()):
        return None
    parent = path.parent
    trash_root = _gc_trash_parent(parent)
    if trash_root.is_symlink():
        return None
    try:
        trash_root.mkdir(mode=0o700, exist_ok=True)
        if not trash_root.is_dir():
            return None
        trash = trash_root / f"{path.name}.{uuid.uuid4().hex}"
        os.rename(path, trash)
        with contextlib.suppress(OSError):
            _fsync_file(parent)
            _fsync_file(trash_root)
        return trash
    except OSError:
        return None


def _move_seat_checkout_to_trash(slot, checkout_basename, *, deadline):
    """Retire a seat checkout with renames while preserving its seat shell."""
    slot = Path(slot)
    if slot.is_symlink():
        return False
    if not slot.exists():
        return True
    if not slot.is_dir():
        return False

    def move(path):
        path = Path(path)
        if not path.is_symlink():
            return _gc_move_to_trash(path, deadline=deadline) is not None
        if time.monotonic() >= deadline:
            return False
        trash_root = _gc_trash_parent(path.parent)
        if trash_root.is_symlink():
            return False
        try:
            trash_root.mkdir(mode=0o700, exist_ok=True)
            os.rename(path, trash_root / f"{path.name}.{uuid.uuid4().hex}")
            with contextlib.suppress(OSError):
                _fsync_file(path.parent)
                _fsync_file(trash_root)
            return True
        except OSError:
            return False

    if checkout_basename:
        if (not isinstance(checkout_basename, str)
                or checkout_basename in {".", ".."}
                or "/" in checkout_basename or "\\" in checkout_basename):
            return False
        checkout = slot / checkout_basename
        return (not checkout.exists() and not checkout.is_symlink()) or move(checkout)

    # Empty checkout names use the seat directory itself as the worktree.
    for child in slot.iterdir():
        if child.name in {"retained", GC_TRASH_NAME}:
            continue
        if not move(child):
            return False
    return True


def _move_setup_staging_to_trash(path):
    """Leave failed setup trees for the bounded seat-staging GC pass."""
    path = Path(path)
    if not path.exists() and not path.is_symlink():
        return
    moved = _gc_move_to_trash(path, deadline=time.monotonic() + 1.0)
    if moved is None:
        raise OSError(f"could not move failed setup staging to trash: {path.name}")


def _gc_restore_from_trash(staged, live):
    staged, live = Path(staged), Path(live)
    if not staged.exists() or live.exists() or live.is_symlink():
        return False
    try:
        os.rename(staged, live)
        with contextlib.suppress(OSError):
            _fsync_file(live.parent)
            _fsync_file(staged.parent)
        with contextlib.suppress(OSError):
            staged.parent.rmdir()
        return True
    except OSError:
        return False


def _gc_remove_empty_trash_root(path):
    try:
        Path(path).rmdir()
    except OSError:
        pass


def _gc_prune_staged_tree(path, *, apply, budget, deadline,
                          preserve_root_names=()):
    path = Path(path)
    preserved = tuple(preserve_root_names)
    freed, complete = _gc_prune_tree(
        path, apply=apply, budget=budget, deadline=deadline,
        preserve_root_names=preserved,
    )
    if not preserved or not path.is_dir():
        return freed, complete
    try:
        remaining = {entry.name for entry in path.iterdir()}
    except OSError:
        return freed, False
    if remaining and remaining.issubset(preserved):
        extra, complete = _gc_prune_tree(
            path, apply=apply, budget=budget, deadline=deadline,
        )
        freed += extra
    return freed, complete


def _gc_prune_trash(trash_root, *, gc_class, apply, budget, deadline,
                    preserve_root_names=()):
    trash_root = Path(trash_root)
    if (not trash_root.is_dir() or trash_root.is_symlink()
            or time.monotonic() >= deadline):
        return []
    rows = []
    try:
        entries = sorted(trash_root.iterdir())
    except OSError:
        return [{"class": "UNKNOWN", "gc_class": gc_class,
                 "bytes": 0, "path": str(trash_root)}]
    for entry in entries:
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        if entry.is_symlink():
            continue
        freed, complete = _gc_prune_staged_tree(
            entry, apply=apply, budget=budget, deadline=deadline,
            preserve_root_names=preserve_root_names,
        )
        if freed or not complete:
            rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                         "gc_class": gc_class, "bytes": freed,
                         "path": str(entry)})
    if apply:
        try:
            empty = (time.monotonic() < deadline
                     and next(trash_root.iterdir(), None) is None)
        except OSError:
            empty = False
        if empty:
            with contextlib.suppress(OSError):
                trash_root.rmdir()
    return rows


def _gc_prune_target(path, *, apply, budget, deadline,
                     preserve_root_names=(), preserve_staged_names=()):
    """Prune a target only after its live name has been atomically moved away."""
    path = Path(path)
    if not apply:
        if preserve_root_names:
            return _gc_prune_tree(
                path, apply=False, budget=budget, deadline=deadline,
                preserve_root_names=preserve_root_names,
            )
        return _gc_prune_staged_tree(
            path, apply=False, budget=budget, deadline=deadline,
            preserve_root_names=preserve_staged_names,
        )
    if preserve_root_names:
        freed = 0
        complete = True
        if time.monotonic() >= deadline:
            return freed, False
        try:
            children = sorted(path.iterdir())
        except OSError:
            return 0, False
        for child in children:
            if time.monotonic() >= deadline:
                complete = False
                break
            if child.name in preserve_root_names or child.name == GC_TRASH_NAME:
                complete = False
                continue
            moved = _gc_move_to_trash(child, deadline=deadline)
            if moved is None:
                complete = False
                continue
            amount, pruned = _gc_prune_tree(
                moved, apply=True, budget=budget, deadline=deadline,
            )
            freed += amount
            complete = complete and pruned
            if pruned:
                _gc_remove_empty_trash_root(moved.parent)
        return freed, complete
    moved = _gc_move_to_trash(path, deadline=deadline)
    if moved is None:
        return 0, not path.exists()
    freed, complete = _gc_prune_staged_tree(
        moved, apply=True, budget=budget, deadline=deadline,
        preserve_root_names=preserve_staged_names,
    )
    if complete:
        _gc_remove_empty_trash_root(moved.parent)
    return freed, complete


def _gc_keep_stream_tail(path, tail_bytes, *, apply, budget, deadline):
    """Keep the result-tail window in a capture while preserving its last bytes."""
    path = Path(path)
    if time.monotonic() >= deadline or path.is_symlink() or not path.is_file():
        return 0, False
    try:
        stat_result = path.stat(follow_symlinks=False)
        size = stat_result.st_size
    except OSError:
        return 0, False
    freed = max(0, size - tail_bytes)
    if not freed:
        return 0, True
    if freed > budget[0]:
        return 0, False
    if apply:
        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.gc")
        try:
            with path.open("rb") as source:
                source.seek(size - tail_bytes)
                tail = source.read(tail_bytes)
            if len(tail) != min(size, tail_bytes):
                return 0, False
            with temporary.open("xb") as output:
                os.fchmod(output.fileno(), stat_result.st_mode & 0o777)
                output.write(tail)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, path)
            if not _fsync_file(path.parent):
                return 0, False
        except OSError:
            with contextlib.suppress(OSError):
                temporary.unlink(missing_ok=True)
            return 0, False
    budget[0] -= freed
    return freed, True


def _result_index_paths(managed):
    index = Path(managed) / "results" / "index.jsonl"
    return index, index.with_name(index.name + ".1")


def append_result(managed, state, run, *, body_path=None):
    """One durable line. Callers must do this before deleting the body."""
    exit_code = None
    outcome = None
    result_path = run / "result.json"
    if result_path.exists():
        try:
            outcome = read_json(result_path)
            exit_code = outcome.get("returncode")
            tail_bytes = min(
                MAX_RESULT_TAIL_BYTES,
                max(1, int(state.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES))),
            )
            streams = {}
            for name in ("stdout", "stderr"):
                receipt = stream_receipt(run / name, tail_bytes)
                streams[name] = receipt
            outcome["streams"] = streams
        except (OSError, ValueError):
            exit_code = None
    line = {
        "run_id": state.get("lease_id"),
        "request_id": state.get("request_id"),
        "arm": state.get("arm"),
        "repo": state.get("repo") or "default",
        "sha": state.get("sha") or "",
        "slot": state.get("slot") or "",
        "host": (state.get("remote_run") or {}).get("host") or socket.gethostname(),
        "start": state.get("started_at"),
        "status": state.get("release_reason") or state.get("state"),
        "exit_code": exit_code,
        "body_path": str(body_path or run),
        "run_directory": str(state.get("run_directory") or run),
        "bytes": directory_bytes(run),
        "lease_token": state.get("lease_token"),
        "box": state.get("box"),
        "measured_hostname": state.get("measured_hostname"),
        "destination_address": state.get("destination_address"),
        "result": outcome,
    }
    path, previous = _result_index_paths(managed)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    while True:
        fd = os.open(str(path), os.O_APPEND | os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                current = path.stat()
            except FileNotFoundError:
                continue
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino) != (current.st_dev, current.st_ino):
                continue

            finish = time.time()
            line["finish"] = finish
            payload = (json.dumps(line, sort_keys=True) + "\n").encode()
            size = os.lseek(fd, 0, os.SEEK_END)
            needs_separator = False
            if size:
                os.lseek(fd, size - 1, os.SEEK_SET)
                needs_separator = os.read(fd, 1) != b"\n"
                os.lseek(fd, 0, os.SEEK_END)
            if (size and size + int(needs_separator) + len(payload)
                    > RESULT_INDEX_MAX_BYTES):
                path.replace(previous)
                try:
                    fresh_fd = os.open(
                        str(path), os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644,
                    )
                except FileExistsError:
                    pass
                else:
                    try:
                        os.fsync(fresh_fd)
                    finally:
                        os.close(fresh_fd)
                dirfd = os.open(str(path.parent), os.O_RDONLY)
                try:
                    os.fsync(dirfd)
                finally:
                    os.close(dirfd)
                continue

            if needs_separator and os.write(fd, b"\n") != 1:
                raise OSError("could not separate a torn result row")
            remaining = memoryview(payload)
            while remaining:
                written = os.write(fd, remaining)
                if written <= 0:
                    raise OSError("could not finish writing result row")
                remaining = remaining[written:]
            os.fsync(fd)
            dirfd = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)
            return finish
        finally:
            os.close(fd)


def _result_row(raw):
    try:
        row = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    return row if isinstance(row, dict) else None


def archived_run(managed, lease_id):
    managed = Path(managed)
    for path in _result_index_paths(managed):
        try:
            with path.open("rb") as source:
                end = source.seek(0, os.SEEK_END)
                floor = max(0, end - RESULT_INDEX_MAX_BYTES)
                position = end
                partial = b""
                while position > floor:
                    start = max(floor, position - 65536)
                    source.seek(start)
                    parts = (source.read(position - start) + partial).split(b"\n")
                    position = start
                    partial = parts[0]
                    for raw in reversed(parts[1:]):
                        row = _result_row(raw)
                        if row is not None and row.get("run_id") == lease_id:
                            return row
                    if start == 0:
                        row = _result_row(partial)
                        if row is not None and row.get("run_id") == lease_id:
                            return row
                        break
                    if start == floor:
                        break
        except FileNotFoundError:
            continue
        except OSError:
            continue

    if (not isinstance(lease_id, str) or lease_id in {"", ".", ".."}
            or "/" in lease_id or "\\" in lease_id):
        return None
    for body in (
            managed / "runs" / lease_id,
            managed / "admission" / "runs" / lease_id,
            managed / "resident-results" / lease_id):
        if body.is_symlink() or not body.is_dir():
            continue
        try:
            lease = read_json(body / "lease.json")
            result = read_json(body / "result.json")
            if (not isinstance(lease, dict) or lease.get("lease_id") != lease_id
                    or lease.get("state") != "released"
                    or not isinstance(result, dict)):
                continue
            finish = lease.get("released_at")
            if (isinstance(finish, bool) or not isinstance(finish, (int, float))):
                finish = (body / "result.json").stat().st_mtime
            tail_bytes = min(
                MAX_RESULT_TAIL_BYTES,
                max(1, int(lease.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES))),
            )
            result["streams"] = {
                name: stream_receipt(body / name, tail_bytes)
                for name in ("stdout", "stderr")
            }
            return {
                "run_id": lease_id,
                "request_id": lease.get("request_id"),
                "arm": lease.get("arm"),
                "repo": lease.get("repo") or "default",
                "sha": lease.get("sha") or "",
                "slot": lease.get("slot") or "",
                "host": (lease.get("remote_run") or {}).get("host") or socket.gethostname(),
                "start": lease.get("started_at"),
                "status": lease.get("release_reason") or lease.get("state"),
                "exit_code": result.get("returncode"),
                "body_path": str(body),
                "run_directory": str(lease.get("run_directory") or body),
                "bytes": 0,
                "lease_token": lease.get("lease_token"),
                "box": lease.get("box"),
                "measured_hostname": lease.get("measured_hostname"),
                "destination_address": lease.get("destination_address"),
                "result": result,
                "finish": finish,
                "lease": lease,
            }
        except (OSError, TypeError, ValueError, OverflowError):
            continue
    return None


def _result_index_summary(managed, *, deadline=None):
    found = set()
    finished = {}
    for path in reversed(_result_index_paths(managed)):
        if deadline is not None and time.monotonic() >= deadline:
            return None, None
        try:
            with path.open("rb") as source:
                end = source.seek(0, os.SEEK_END)
                start = max(0, end - RESULT_INDEX_MAX_BYTES)
                source.seek(start)
                raw_tail = source.read(RESULT_INDEX_MAX_BYTES)
        except FileNotFoundError:
            continue
        except OSError:
            return None, None
        if deadline is not None and time.monotonic() >= deadline:
            return None, None
        lines = raw_tail.split(b"\n")
        if start:
            lines = lines[1:]
        for raw in lines:
            if deadline is not None and time.monotonic() >= deadline:
                return None, None
            row = _result_row(raw)
            if row is None:
                continue
            run_id = row.get("run_id")
            if run_id is not None:
                try:
                    found.add(run_id)
                except TypeError:
                    pass
            finish = row.get("finish")
            if (isinstance(run_id, str) and isinstance(finish, (int, float))
                    and not isinstance(finish, bool)):
                finished[run_id] = finish
    return found, finished


def result_ids(managed):
    return _result_index_summary(managed)[0]


def result_finish_times(managed):
    """Return terminal-body finish times from the durable result index."""
    return _result_index_summary(managed)[1]


def audit(root, event):
    path = root / "audit.log"
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        handle.write(json.dumps(event, sort_keys=True) + "\n")


def _operator_clear_audit_fields(request):
    identity = request.get("identity") or {}
    operator = request.get("operator")
    caller = {
        name: operator[name] for name in (
            "owner_host", "owner_pid", "owner_start_token", "owner_identity",
        )
        if isinstance(operator, dict)
        and isinstance(operator.get(name), (str, int))
        and not isinstance(operator.get(name), bool)
    } if isinstance(operator, dict) else {}
    return {
        "identity_absent": not bool(
            isinstance(identity, dict)
            and identity.get("pid") and identity.get("start_token")
        ),
        "caller": caller,
    }


def _audit_clear_refusal(managed, state, request, reason):
    event = {
        "action": "operator-clear", "result": "refused",
        "lease_id": state.get("lease_id") if isinstance(state, dict) else None,
        "reason": reason, "at": time.time(),
        **_operator_clear_audit_fields(request),
    }
    try:
        audit(Path(managed) / "admission", event)
    except OSError:
        pass


def _report_bundle_basis_pin_release_unknown(managed, lease, *, source):
    lease_id = lease.get("lease_id")
    message = (
        "remote-ci bundle-basis-pin-release=unknown "
        f"lease_id={lease_id} source={source}"
    )
    try:
        audit(Path(managed) / "admission", {
            "action": "bundle-basis-pin-release", "result": "unknown",
            "lease_id": lease_id, "source": source, "at": time.time(),
        })
    except OSError:
        # If the audit write fails, the event cannot reach its normal reader.
        # Stderr remains the fallback for callers whose standard streams live.
        with contextlib.suppress(OSError, ValueError):
            print(message, file=sys.stderr, flush=True)


def _audit_forward_cursor_at_end(root):
    """Return the audit file identity and EOF offset, or an empty-log cursor."""
    path = Path(root) / "audit.log"
    try:
        handle = path.open("rb")
    except FileNotFoundError:
        return {"device": None, "inode": None, "offset": 0}, None
    except OSError as exc:
        return {"device": None, "inode": None, "offset": 0}, exc
    with handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_SH)
            stat = os.fstat(handle.fileno())
            return {
                "device": stat.st_dev, "inode": stat.st_ino,
                "offset": stat.st_size,
            }, None
        except OSError as exc:
            return {"device": None, "inode": None, "offset": 0}, exc
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(handle, fcntl.LOCK_UN)


def _valid_audit_forward_cursor(cursor):
    if not isinstance(cursor, dict):
        return False
    device, inode, offset = (
        cursor.get("device"), cursor.get("inode"), cursor.get("offset"),
    )
    if type(offset) is not int or offset < 0:
        return False
    return (
        device is None and inode is None
        or type(device) is int and type(inode) is int
    )


def _reset_audit_forward_cursor(root, *, warning):
    cursor, error = _audit_forward_cursor_at_end(root)
    if error is not None:
        return cursor, warning or "audit-read"
    try:
        write_json(Path(root) / "audit-forward.cursor.json", cursor)
    except OSError:
        return cursor, (
            f"{warning}-write-failed" if warning else "cursor-write"
        )
    return cursor, warning


def _load_audit_forward_cursor(root):
    """Load durable position, initializing unreadable state from the current EOF."""
    path = Path(root) / "audit-forward.cursor.json"
    try:
        cursor = read_json(path)
    except FileNotFoundError:
        return _reset_audit_forward_cursor(root, warning=None)
    except (OSError, ValueError, TypeError):
        return _reset_audit_forward_cursor(root, warning="cursor-unreadable")

    if not _valid_audit_forward_cursor(cursor):
        return _reset_audit_forward_cursor(root, warning="cursor-unreadable")

    current, error = _audit_forward_cursor_at_end(root)
    if error is not None:
        return cursor, "audit-read"
    identity_matches = (
        cursor["device"], cursor["inode"]
    ) == (current["device"], current["inode"])
    # A changed inode means rotation/replacement; a smaller file means truncation
    # or a stale offset. Start at the beginning of the new file in either case.
    if not identity_matches or cursor["offset"] > current["offset"]:
        current["offset"] = 0
        try:
            write_json(path, current)
        except OSError:
            return current, "cursor-write"
        return current, None
    return cursor, None


def _print_bundle_basis_pin_release_events(root, cursor, *, force_save=False):
    """Forward new cleanup rows and durably save their audit file position."""
    try:
        handle = (Path(root) / "audit.log").open("rb")
    except FileNotFoundError:
        return cursor, None
    with handle:
        fcntl.flock(handle, fcntl.LOCK_SH)
        try:
            stat = os.fstat(handle.fileno())
            same_file = (cursor["device"], cursor["inode"]) == (
                stat.st_dev, stat.st_ino,
            )
            offset = cursor["offset"] if same_file else 0
            if offset > stat.st_size:
                offset = 0
            handle.seek(offset)
            while True:
                line_start = handle.tell()
                raw = handle.readline()
                if not raw:
                    break
                if not raw.endswith(b"\n"):
                    # Keep an incomplete final row for the next pass.
                    offset = line_start
                    break
                offset = handle.tell()
                try:
                    event = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                if not isinstance(event, dict):
                    continue
                result = event.get("result")
                # Only admitted and cleared are known routine successes. Forward
                # absent and all other results, including unknown outcomes.
                if result in ("admitted", "cleared"):
                    continue
                if (event.get("action") == "bundle-basis-pin-release"
                        and result == "unknown"):
                    print(
                        "admit-loop bundle-basis-pin-release=unknown "
                        f"lease_id={event.get('lease_id')} "
                        f"source={event.get('source')}",
                        flush=True,
                    )
                    continue
                action = event.get("action")
                if not isinstance(action, str) or not action:
                    action = "unknown"
                if not isinstance(result, str) or not result:
                    result = "unknown"
                details = [f"action={action}", f"result={result}"]
                for field in ("lease_id", "ticket", "reason"):
                    value = event.get(field)
                    if value is not None:
                        details.append(f"{field}={value}")
                print("admit-loop audit " + " ".join(details), flush=True)
            new_cursor = {
                "device": stat.st_dev, "inode": stat.st_ino, "offset": offset,
            }
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
    if new_cursor == cursor and not force_save:
        return cursor, None
    try:
        write_json(Path(root) / "audit-forward.cursor.json", new_cursor)
    except OSError as exc:
        return new_cursor, exc
    return new_cursor, None


def _limit(request, key, default, numeric):
    value = request.get(key, default)
    if isinstance(value, bool) or not isinstance(value, numeric) or value < 0:
        return default
    return min(default, value)


# A hung launchctl or lsof must not sit on the capacity path until the
# transport kills it. Timing out is unknown, which keeps the slot.
_COMMAND_TIMEOUT_SECONDS = 10


def _run_command(argv, *, timeout=None):
    """Completed process, or None if it failed to start or timed out."""
    try:
        return subprocess.run(
            argv, capture_output=True, text=True,
            timeout=_COMMAND_TIMEOUT_SECONDS if timeout is None else max(0, timeout))
    except (OSError, subprocess.TimeoutExpired):
        return None


def _boot_session_id():
    """Return the process-cached kernel boot token, or None when unreadable."""
    global _BOOT_SESSION_CACHE
    if _BOOT_SESSION_CACHE is not _BOOT_SESSION_UNSET:
        return _BOOT_SESSION_CACHE
    token = None
    if sys.platform == "darwin":
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            sysctlbyname = libc.sysctlbyname
            sysctlbyname.argtypes = [ctypes.c_char_p, ctypes.c_void_p,
                                     ctypes.POINTER(ctypes.c_size_t),
                                     ctypes.c_void_p, ctypes.c_size_t]
            sysctlbyname.restype = ctypes.c_int
            value = ctypes.create_string_buffer(256)
            size = ctypes.c_size_t(len(value))
            if sysctlbyname(b"kern.bootsessionuuid", value,
                            ctypes.byref(size), None, 0) == 0:
                token = value.value.decode("ascii", "strict").strip() or None
        except (AttributeError, OSError, UnicodeError, TypeError, ValueError):
            token = None
    if token is not None:
        _BOOT_SESSION_CACHE = token
    return token


def _sysctl_integer(name):
    """Read one integer sysctl value, or None when unavailable."""
    try:
        query = getattr(_sysctl_integer, "_query", None)
        if query is None:
            query = ctypes.CDLL(None).sysctlbyname
            query.argtypes = [ctypes.c_char_p, ctypes.c_void_p,
                              ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
            query.restype = ctypes.c_int
            _sysctl_integer._query = query
        value, size = ctypes.create_string_buffer(256), ctypes.c_size_t(256)
        if query(name.encode("ascii"), value, ctypes.byref(size), None, 0) or size.value not in {4, 8}:
            return None
        return int.from_bytes(value.raw[:size.value], sys.byteorder)
    except (AttributeError, OSError, TypeError, UnicodeError):
        return None


def _physical_memory_bytes():
    value = _sysctl_integer("hw.memsize")
    return value if isinstance(value, int) and value > 0 else None


def _memory_pressure_level():
    value = _sysctl_integer("kern.memorystatus_level")
    return value


def awake_monotonic():
    """Monotonic seconds excluding system sleep on supported box platforms."""
    for name in ("CLOCK_UPTIME_RAW", "CLOCK_MONOTONIC"):
        clock_id = getattr(time, name, None)
        if clock_id is not None:
            try:
                return time.clock_gettime(clock_id)
            except OSError:
                pass
    return time.monotonic()


def submitted_ticket_expired(state, *, now=None, boot_session=None,
                             ttl_seconds=SUBMITTED_TICKET_TTL_SECONDS):
    """Measure a queued submit ticket's TTL in awake time, resetting after reboot."""
    now = awake_monotonic() if now is None else now
    boot_session = _boot_session_id() if boot_session is None else boot_session
    started = state.get("ticket_awake_started")
    old_boot = state.get("ticket_boot_session")
    reset = (
        isinstance(started, bool) or not isinstance(started, (int, float))
        or now < started
        or (boot_session is not None and old_boot is not None and boot_session != old_boot)
    )
    if reset:
        state["ticket_awake_started"] = now
        state["ticket_boot_session"] = boot_session
        return False, True
    queue_wait = state.get("queue_wait_seconds")
    if (isinstance(queue_wait, (int, float)) and not isinstance(queue_wait, bool)
            and math.isfinite(queue_wait) and queue_wait > 0):
        ttl_seconds = queue_wait
    return now - started >= ttl_seconds, False


def cwd_snapshot(*, timeout=None):
    """One lsof of every process cwd. None means the snapshot cannot be trusted."""
    _timing_mark("cwd_census_start")
    command = ["lsof", "-nP", "-d", "cwd", "-F", "pn"]
    proc = (_run_command(command) if timeout is None
            else _run_command(command, timeout=timeout))
    _timing_mark("cwd_census_end")
    if (proc is None or proc.returncode != 0
            or not _lsof_stderr_is_mount_stat_warnings_only(proc.stderr)
            or not proc.stdout or not proc.stdout.strip()):
        return None
    rows = []
    pid = None
    for line in proc.stdout.splitlines():
        if line.startswith("p") and line[1:].isdigit():
            pid = int(line[1:])
        elif line.startswith("n") and pid is not None:
            rows.append((pid, line[1:]))
    return rows


def _directory_id(path):
    """(realpath, dev, ino). None if the directory cannot be named.

    realpath spelling is not identity. On a case-insensitive volume the
    same directory keeps whatever case the caller passed.
    """
    try:
        st = os.stat(path)
        text = os.path.realpath(path)
    except OSError:
        return None
    return text, st.st_dev, st.st_ino


def _casefold_parts(path):
    return [part.casefold() for part in path.split(os.sep)]


def _path_is_under(path, root_text, root_dev, root_ino):
    """True if ``path`` is that directory or inside it.

    None means the answer cannot be proved. The decision is the directory
    inode, not the realpath string.
    """
    try:
        text = os.path.realpath(path)
    except OSError:
        return None
    root_parts = _casefold_parts(root_text)
    parts = _casefold_parts(text)
    if parts[:len(root_parts)] != root_parts:
        return False
    boundary = os.sep.join(text.split(os.sep)[:len(root_parts)]) or os.sep
    try:
        st = os.stat(boundary)
    except OSError:
        return None
    return (st.st_dev, st.st_ino) == (root_dev, root_ino)


def cwd_intruders(paths, *, snapshot=_CWD_SNAPSHOT_UNSET):
    """Pids whose cwd is under ``paths``. None means the snapshot failed.

    Slot, GC, and pre-launch checks only. This is not proof a workload tree
    is dead; that proof is the launchd coalition. Only ESRCH means the pid
    is gone. Any other liveness error is unverifiable and keeps the slot.
    """
    snap = cwd_snapshot() if snapshot is _CWD_SNAPSHOT_UNSET else snapshot
    if snap is None:
        return None
    roots = []
    for path in paths:
        if not path:
            continue
        ident = _directory_id(path)
        if ident is None:
            return None
        roots.append(ident)
    found = []
    for pid, cwd in snap:
        if not cwd:
            continue
        matched = False
        for root_text, root_dev, root_ino in roots:
            under = _path_is_under(cwd, root_text, root_dev, root_ino)
            if under is None:
                return None
            if under:
                matched = True
                break
        if not matched:
            continue
        try:
            os.getpgid(pid)
        except ProcessLookupError:
            continue
        except OSError:
            return None
        found.append(pid)
    return found


def cwd_intruders_many(path_groups, *, snapshot=_CWD_SNAPSHOT_UNSET):
    """Check many candidate path groups against one cwd snapshot in one scan."""
    snap = cwd_snapshot() if snapshot is _CWD_SNAPSHOT_UNSET else snapshot
    if snap is None:
        return [None for _ in path_groups]
    found = [[] for _ in path_groups]
    unknown = [False for _ in path_groups]
    roots = {}
    for index, paths in enumerate(path_groups):
        for path in paths:
            ident = _directory_id(path)
            if ident is None:
                unknown[index] = True
                continue
            text, dev, ino = ident
            roots.setdefault(tuple(_casefold_parts(text)), []).append(
                (index, text, dev, ino),
            )
    checked_roots = {}
    for entries in roots.values():
        for index, text, dev, ino in entries:
            try:
                st = os.stat(text)
            except OSError:
                unknown[index] = True
                continue
            checked_roots[(index, text, dev, ino)] = (st.st_dev, st.st_ino) == (dev, ino)
    for pid, cwd in snap:
        if not cwd:
            continue
        try:
            cwd_text = os.path.realpath(cwd)
        except OSError:
            unknown = [True] * len(path_groups)
            break
        parts = _casefold_parts(cwd_text)
        matches = []
        for end in range(1, len(parts) + 1):
            matches.extend(roots.get(tuple(parts[:end]), ()))
        matched_groups = set()
        for index, text, dev, ino in matches:
            if checked_roots.get((index, text, dev, ino), False):
                matched_groups.add(index)
        if not matched_groups:
            continue
        try:
            os.getpgid(pid)
        except ProcessLookupError:
            continue
        except OSError:
            for index in matched_groups:
                unknown[index] = True
            continue
        for index in matched_groups:
            found[index].append(pid)
    return [None if unknown[index] else found[index]
            for index in range(len(path_groups))]


class _CwdSnapshotGuard:
    """Share one filtering census; require a fresh census before each mutation.

    Filtering callers are gc_run_bodies, _gc_run_scratch, reclaim_dead_prestart,
    lease_slot, and cleanup_legacy_slots. Mutations in those passes, plus
    finish_dead_workload, _release_holder, _mark_released, and
    _remove_run_scratch, prepare first, then take a fresh known, clear census
    immediately before deleting, releasing, reclaiming, leasing, or publishing.
    clear_tree may also use a standalone pre-launch check; it never authorizes
    release by itself.
    The multi-file release group takes one census before its first rename and
    publishes the remaining markers back-to-back.
    Under the admission lock, enqueue GC costs one filtering census plus at
    most two deletion attempts; a holder admission pass costs one filtering
    census plus at most two ownership-change attempts (refusals count). GC
    attempts include resident pairs and scratch deletions. Explicit operator
    GC is outside the lock and remains uncapped. An admitted release can spend
    two attempts if scratch and release publication are separate mutations;
    never-admitted ticket releases need no census. These bounds keep locked
    RPC/pass work to a small constant and leave refused admitted work eligible
    next pass. Health waits 2 s for the same lock, derived from the measured
    1.89 s bound.
    The remaining exposure is the census duration plus the immediate mutation,
    the same shape as the pre-outage per-run check. Unknown results are refused.
    """

    def __init__(self, *, max_fresh_attempts=None, deadline=None):
        self._snapshot = _CWD_SNAPSHOT_UNSET
        self._max_fresh_attempts = max_fresh_attempts
        self._fresh_attempts = 0
        self._deadline = deadline

    def _remaining(self):
        if self._deadline is None:
            return None
        return max(0.0, self._deadline - time.monotonic())

    def _refresh(self):
        remaining = self._remaining()
        if remaining == 0:
            self._snapshot = None
            return
        self._snapshot = (cwd_snapshot() if remaining is None
                          else cwd_snapshot(timeout=remaining))

    def for_pass(self):
        if self._snapshot is _CWD_SNAPSHOT_UNSET:
            self._refresh()
        return self._snapshot

    def before_change(self):
        if (self._max_fresh_attempts is not None
                and self._fresh_attempts >= self._max_fresh_attempts):
            return None
        self._fresh_attempts += 1
        remaining = self._remaining()
        if remaining == 0:
            return None
        return (cwd_snapshot() if remaining is None
                else cwd_snapshot(timeout=remaining))

    def intruders(self, paths, *, candidate=False):
        if candidate:
            return cwd_intruders(paths, snapshot=self.for_pass())
        snapshot = self.before_change()
        return cwd_intruders(paths, snapshot=snapshot)


def _process_info(pid):
    """Return effective uid, process group, and kernel start token for a pid."""
    try:
        lib = _libproc()
        info = _ProcBsdInfo()
        size = lib.proc_pidinfo(int(pid), PROC_PIDTBSDINFO, 0,
                                ctypes.byref(info), ctypes.sizeof(info))
    except OSError:
        return None
    if size != ctypes.sizeof(info) or int(info.pbi_pid) != int(pid):
        return None
    return (
        int(info.pbi_uid), int(info.pbi_pgid),
        (int(info.pbi_start_tvsec), int(info.pbi_start_tvusec)),
    )


def _unreadable_process_snapshot(pid, *, deadline=None):
    """Read a Darwin process start token and parent pid when libproc is denied."""
    if sys.platform != "darwin" or (deadline is not None
                                     and time.monotonic() >= deadline):
        return None
    sysctl = getattr(_unreadable_process_snapshot, "_sysctl", None)
    if sysctl is None:
        try:
            # The function pointer does not own the library object.
            libc = ctypes.CDLL(None, use_errno=True)
            sysctl = libc.sysctl
            sysctl.argtypes = [
                ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t,
            ]
            sysctl.restype = ctypes.c_int
            _unreadable_process_snapshot._libc = libc
            _unreadable_process_snapshot._sysctl = sysctl
        except (AttributeError, OSError, TypeError):
            return None
    try:
        mib = (ctypes.c_int * 4)(1, 14, 1, int(pid))
        size = ctypes.c_size_t()
        if sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0:
            return None
        start_bytes = ctypes.sizeof(ctypes.c_int64) + ctypes.sizeof(ctypes.c_int32)
        required = max(
            start_bytes,
            _KINFO_PROC_E_PPID_OFFSET + ctypes.sizeof(ctypes.c_int32),
        )
        if size.value < required or (deadline is not None
                                     and time.monotonic() >= deadline):
            return None
        raw = ctypes.create_string_buffer(size.value)
        actual = ctypes.c_size_t(size.value)
        if sysctl(mib, 4, raw, ctypes.byref(actual), None, 0) != 0:
            return None
        if actual.value < required or actual.value > size.value:
            return None
        started = (
            ctypes.c_int64.from_buffer(raw, 0).value,
            ctypes.c_int32.from_buffer(raw, ctypes.sizeof(ctypes.c_int64)).value,
        )
        parent_pid = ctypes.c_int32.from_buffer(
            raw, _KINFO_PROC_E_PPID_OFFSET,
        ).value
        if started[0] <= 0 or not 0 <= started[1] < 1_000_000 or parent_pid <= 0:
            return None
        return (int(started[0]), int(started[1])), int(parent_pid)
    except (OSError, OverflowError, TypeError, ValueError):
        return None


def _kinfo_effective_uid(pid):
    """Effective uid from ``kinfo_proc``, or None if that record cannot be read.

    ``proc_pidinfo`` fails closed for some other-uid processes, and
    ``kill(pid, 0)`` can still succeed for them. The marker census uses
    this uid so those processes are not the lease's.
    """
    if sys.platform != "darwin":
        return None
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return None
    sysctl = getattr(_kinfo_effective_uid, "_sysctl", None)
    if sysctl is None:
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            sysctl = libc.sysctl
            sysctl.argtypes = [
                ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t,
            ]
            sysctl.restype = ctypes.c_int
            _kinfo_effective_uid._libc = libc
            _kinfo_effective_uid._sysctl = sysctl
        except (AttributeError, OSError, TypeError):
            return None
    try:
        mib = (ctypes.c_int * 4)(1, 14, 1, pid)
        size = ctypes.c_size_t()
        if sysctl(mib, 4, None, ctypes.byref(size), None, 0) != 0:
            return None
        required = _KINFO_PROC_E_UID_OFFSET + ctypes.sizeof(ctypes.c_uint32)
        if size.value < required:
            return None
        raw = ctypes.create_string_buffer(size.value)
        actual = ctypes.c_size_t(size.value)
        if sysctl(mib, 4, raw, ctypes.byref(actual), None, 0) != 0:
            return None
        if actual.value < required or actual.value > size.value:
            return None
        return int.from_bytes(
            raw.raw[_KINFO_PROC_E_UID_OFFSET:_KINFO_PROC_E_UID_OFFSET + 4],
            sys.byteorder,
        )
    except (OSError, OverflowError, TypeError, ValueError):
        return None


def _unreadable_process_has_unmarked_ancestor(
        pid, lease_id, state, process_snapshot, *, deadline=None):
    """Prove an unreadable process is unrelated through an unmarked ancestor."""
    recorded = _member_map(state) if isinstance(state, dict) else {}
    visited = {int(pid)}
    if int(pid) in recorded:
        return False
    _started, parent_pid = process_snapshot
    for _ in range(UNREADABLE_ANCESTRY_MAX_HOPS):
        if deadline is not None and time.monotonic() >= deadline:
            return False
        if parent_pid <= 1 or parent_pid in visited:
            return False
        visited.add(parent_pid)
        if parent_pid in recorded:
            return False
        has_marker = _process_has_lease_marker(parent_pid, lease_id, deadline=deadline)
        if has_marker is True:
            return False
        if has_marker is False:
            return deadline is None or time.monotonic() < deadline
        process_snapshot = _unreadable_process_snapshot(parent_pid, deadline=deadline)
        if process_snapshot is None:
            return False
        _started, parent_pid = process_snapshot
    return False


def _start_time(pid):
    info = _process_info(pid)
    return info[2] if info is not None else None


def _process_group_identity(pid):
    """Return (process group, start token) from one kernel process snapshot."""
    info = _process_info(pid)
    return (info[1], info[2]) if info is not None else None


def _process_has_lease_marker(pid, lease_id, *, deadline=None):
    """Read one process's inherited lease marker from KERN_PROCARGS2."""
    if sys.platform != "darwin":
        return None
    if deadline is not None and time.monotonic() >= deadline:
        return None
    sysctl = getattr(_process_has_lease_marker, "_sysctl", None)
    if sysctl is None:
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            sysctl = libc.sysctl
            sysctl.argtypes = [
                ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t,
            ]
            sysctl.restype = ctypes.c_int
            _process_has_lease_marker._sysctl = sysctl
        except (AttributeError, OSError, TypeError):
            return None
    try:
        mib = (ctypes.c_int * 3)(1, _KERN_PROCARGS2, int(pid))
        size = ctypes.c_size_t()
        if sysctl(mib, 3, None, ctypes.byref(size), None, 0) != 0:
            return None
        if size.value < 5 or size.value > _MAX_PROCARGS2_BYTES:
            return None
        if deadline is not None and time.monotonic() >= deadline:
            return None
        buffer = (ctypes.c_ubyte * size.value)()
        actual = ctypes.c_size_t(size.value)
        if sysctl(mib, 3, buffer, ctypes.byref(actual), None, 0) != 0:
            return None
        if actual.value == 0 or actual.value > size.value:
            return None
        raw = bytes(buffer[:actual.value])
        argc = int.from_bytes(raw[:4], sys.byteorder, signed=True)
        if not 0 < argc < 65536:
            return None
        cursor = raw.find(b"\0", 4)
        if cursor < 0:
            return None
        cursor += 1
        while cursor < len(raw) and raw[cursor] == 0:
            cursor += 1
        for _ in range(argc):
            cursor = raw.find(b"\0", cursor)
            if cursor < 0:
                return None
            cursor += 1
        while cursor < len(raw) and raw[cursor] == 0:
            cursor += 1
        marker = (_LEASE_ENV_MARKER + "=" + lease_id).encode("utf-8")
        while cursor < len(raw):
            end = raw.find(b"\0", cursor)
            if end < 0:
                return None
            if end == cursor:
                return False
            if raw[cursor:end] == marker:
                return True
            cursor = end + 1
    except (OSError, OverflowError, TypeError, ValueError):
        return None
    return False


def _lease_process_snapshot(
        lease_id, *, state=None, deadline=None, blocking_pids=None):
    """Return all same-uid processes carrying this lease marker, or UNKNOWN."""
    if (not isinstance(lease_id, str)
            or re.fullmatch(r"[0-9a-f]{32}", lease_id) is None):
        return None
    lease_times = []
    if isinstance(state, dict):
        for key in ("acquired_at", "launch_intent_at"):
            value = state.get(key)
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                continue
            try:
                timestamp = float(value)
            except (OverflowError, ValueError):
                continue
            if math.isfinite(timestamp) and timestamp > 0:
                lease_times.append(timestamp)
    prelease_boundary_us = (
        int(min(lease_times) * 1_000_000) - CENSUS_PRELEASE_MARGIN_S * 1_000_000
        if lease_times else None
    )
    pids = _all_pids()
    if pids is None:
        return None
    uid = os.getuid()
    members = {}
    for pid in pids:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        info = _process_info(pid)
        if info is None:
            if _pid_exists(pid) is False:
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            except PermissionError:
                # Processes owned by another uid are not candidates for an
                # inherited same-uid lease marker.
                continue
            except OSError:
                if blocking_pids is not None:
                    blocking_pids.add(pid)
                return None
            owner = _kinfo_effective_uid(pid)
            if owner is not None and owner != uid:
                # kill(pid, 0) can succeed for another uid when proc_pidinfo
                # cannot read it. That process is still not the lease's.
                continue
            has_marker = _process_has_lease_marker(pid, lease_id, deadline=deadline)
            if has_marker is False:
                continue
            if has_marker is None and prelease_boundary_us is not None:
                process_snapshot = _unreadable_process_snapshot(pid, deadline=deadline)
                started = process_snapshot[0] if process_snapshot is not None else None
                if (started is not None
                        and started[0] * 1_000_000 + started[1] < prelease_boundary_us
                        and _unreadable_process_has_unmarked_ancestor(
                            pid, lease_id, state, process_snapshot, deadline=deadline,
                        )):
                    continue
            if blocking_pids is not None:
                blocking_pids.add(pid)
            return None
        process_uid, _pgid, started = info
        if process_uid != uid:
            continue
        has_marker = _process_has_lease_marker(pid, lease_id, deadline=deadline)
        if has_marker is None:
            if _verify_incarnation(pid, started) is False:
                continue
            if blocking_pids is not None:
                blocking_pids.add(pid)
            return None
        if not has_marker:
            continue
        current = _process_info(pid)
        if current is None:
            if _pid_exists(pid) is False:
                continue
            if blocking_pids is not None:
                blocking_pids.add(pid)
            return None
        if current[0] == uid and current[2] == started:
            members[pid] = started
    return members


def _lease_process_members(lease_id, *, state=None, deadline=None):
    """Stable marker census; an empty result requires two complete scans."""
    if isinstance(state, dict):
        state.pop("_census_unknown_pids", None)
    blocking_pids = set()
    for _ in range(3):
        first = _lease_process_snapshot(
            lease_id, state=state, deadline=deadline,
            blocking_pids=blocking_pids,
        )
        if first is None:
            continue
        second = _lease_process_snapshot(
            lease_id, state=state, deadline=deadline,
            blocking_pids=blocking_pids,
        )
        if second is None:
            continue
        members = dict(first)
        for pid, started in second.items():
            previous = members.get(pid)
            if previous is not None and previous != started:
                return None
            members[pid] = started
        return sorted(members.items())
    if isinstance(state, dict) and blocking_pids:
        state["_census_unknown_pids"] = sorted(blocking_pids)
    return None


def _process_group_snapshot(pgid, *, deadline=None, lease_id=None, known_members=None,
                            marker_cache=None):
    if deadline is not None and time.monotonic() >= deadline:
        return None
    pids = _all_pids()
    if pids is None:
        return None
    members = {}
    known_members = known_members or {}
    current_unmarked = {}
    for pid in pids:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        if lease_id:
            info = _process_info(pid)
            if info is None:
                if pid in known_members:
                    members[pid] = known_members[pid]
                continue
            if info[0] != os.getuid():
                continue
            if info[1] == pgid or known_members.get(pid) == info[2]:
                members[pid] = info[2]
                continue
            # Exec may add the marker without changing this process start token,
            # so negative marker probes expire and are checked again.
            cached = marker_cache.get(pid) if marker_cache is not None else None
            now = time.monotonic()
            if (isinstance(cached, tuple) and len(cached) == 2
                    and cached[0] == info[2]
                    and isinstance(cached[1], (int, float)) and now < cached[1]):
                current_unmarked[pid] = cached
                continue
            marked = _process_has_lease_marker(pid, lease_id)
            if marked is False and marker_cache is not None:
                current_unmarked[pid] = (
                    info[2], time.monotonic() + UNMARKED_MARKER_CACHE_SECONDS,
                )
            if marked is not True and known_members.get(pid) != info[2]:
                continue
            members[pid] = info[2]
            continue
        try:
            group = os.getpgid(pid)
        except ProcessLookupError:
            continue
        except OSError:
            if _pid_exists(pid) is False:
                continue
            return None
        if group != pgid or _pid_exists(pid) is False:
            continue
        identity = _process_group_identity(pid)
        if identity is None:
            if _pid_exists(pid) is False:
                continue
            return None
        group, started = identity
        if group == pgid:
            members[pid] = started
    if marker_cache is not None:
        marker_cache.clear()
        marker_cache.update(current_unmarked)
    return members


def _process_group_members(pgid, *, deadline=None):
    """Return a stable process-group census; None means membership is unknown."""
    if isinstance(pgid, bool) or not isinstance(pgid, int) or pgid <= 1:
        return None
    for _ in range(20):
        if deadline is not None and time.monotonic() >= deadline:
            return None
        first = _process_group_snapshot(pgid, deadline=deadline)
        if first is None:
            continue
        second = _process_group_snapshot(pgid, deadline=deadline)
        if second is None:
            continue
        if first == second:
            return sorted(second.items())
    return None


def _persisted_workload_members_are_gone(state):
    """Prove every saved workload incarnation is gone before releasing."""
    # Complete member censuses are merged into this high-water mark before
    # release checks. An unrecorded child that drops the marker remains outside
    # this proof, as it is in the existing workload-member census.
    members = _member_entries(state.get("members"))
    try:
        leader = int(state.get("workload_pid"))
    except (TypeError, ValueError):
        leader = None
    leader_start = _as_start(state.get("workload_start"))
    if leader and leader > 1 and leader_start is not None:
        members.append((leader, leader_start))
    for pid, started in members:
        if _recorded_leader_disposition(pid, started) in {"gone", "reused"}:
            continue
        return False
    return True


def _pid_exists(pid):
    """False for exited processes and zombies. None if liveness is unreadable.

    ``kill(pid, 0)`` succeeds on a zombie, and a zombie is not a live member.
    ``getpgid`` fails with ESRCH for both, which is the check cleanup needs.
    """
    try:
        os.getpgid(int(pid))
    except ProcessLookupError:
        return False
    except OSError:
        return None
    return True


def _same_process(pid, started, *, deadline=None):
    """True, False, or None when the pid cannot be tied to ``started``."""
    if deadline is not None and time.monotonic() >= deadline:
        return None
    exists = _pid_exists(pid)
    if exists is False:
        return False
    if (exists is None or (deadline is not None
                           and time.monotonic() >= deadline)):
        return None
    now = _start_time(pid)
    if (started is None or now is None
            or (deadline is not None and time.monotonic() >= deadline)):
        return None
    return now == started


def _verify_incarnation(pid, started):
    """True only when ``pid`` still has the persisted start token.

    False is ESRCH or a different process. None means the check cannot be
    read. A mismatch is not adopted and not signalled.
    """
    return _same_process(pid, started)


def _process_is_other_uid(pid):
    """True when ``pid`` is alive and not our uid.

    False when it is gone or its uid is ours. None when ownership cannot
    be read. Remote-CI workloads run as our uid, so another uid is never
    the lease's process.
    """
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return None
    info = _process_info(pid)
    if info is not None:
        return info[0] != os.getuid()
    if _pid_exists(pid) is False:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None
    owner = _kinfo_effective_uid(pid)
    if owner is not None:
        return owner != os.getuid()
    return False


def _recorded_leader_disposition(pid, started):
    """Classify a recorded pid against this lease.

    ``same`` is the recorded incarnation. ``gone`` means the pid is free.
    ``reused`` is a different process, including another uid. ``unknown``
    is an unreadable process of our uid; that keeps the lease.
    """
    same = _verify_incarnation(pid, started)
    if same is True:
        return "same"
    if same is False:
        if _pid_exists(pid) is False:
            return "gone"
        if _process_is_other_uid(pid) is True or _pid_exists(pid) is True:
            return "reused"
        return "unknown"
    if _process_is_other_uid(pid) is True:
        return "reused"
    if _pid_exists(pid) is False:
        return "gone"
    return "unknown"


def _live_process_leads_group(pid, pgid):
    """Whether the live process's group id equals the recorded group.

    None means the group id cannot be read. After the start token has
    changed, a matching group id belongs to the new process.
    """
    current = _process_group_identity(pid)
    if current is None:
        return None
    return current[0] == pgid


def _as_start(value):
    if isinstance(value, (list, tuple)) and len(value) == 2:
        try:
            return (int(value[0]), int(value[1]))
        except (TypeError, ValueError):
            return None
    return None


def _coalition_id(pid):
    """Resource coalition id, or None when the query fails.

    Zero is a successful read of "no resource coalition", not a failure.
    Callers must not treat None as non-membership.
    """
    try:
        lib = _libproc()
        info = _CoalInfo()
        size = lib.proc_pidinfo(int(pid), PROC_PIDCOALITIONINFO, 0,
                                ctypes.byref(info), ctypes.sizeof(info))
    except OSError:
        return None
    if size != ctypes.sizeof(info):
        return None
    return int(info.ids[0])


def _all_pids():
    """Every pid. None means the list itself failed.

    Grow the buffer when it fills.
    """
    try:
        lib = _libproc()
    except OSError:
        return None
    cap = 256
    while cap <= 65536:
        buf = (ctypes.c_int * cap)()
        try:
            got = lib.proc_listallpids(ctypes.byref(buf), ctypes.sizeof(buf))
        except OSError:
            return None
        if got < 0:
            return None
        if got < cap:
            return [int(buf[i]) for i in range(got) if int(buf[i]) > 1]
        cap *= 2
    return None


def _classify_pid(pid, cid):
    """One pid against one coalition.

    Returns ('member', start), 'other', 'vanished', or None. None is UNKNOWN:
    the query failed or the pid was already gone. 'vanished' means this
    coalition was read and then the process did not stay still. A successful
    read of a different coalition is 'other'.
    """
    found = _coalition_id(pid)
    if found is None:
        return None
    if found != cid:
        return "other"
    start = _start_time(pid)
    again = _coalition_id(pid)
    start_again = _start_time(pid)
    if again != found or start is None or start_again != start:
        # In this coalition, then gone or inconsistent before the read
        # finished. Not the same as a process that was already dead.
        return "vanished"
    return ("member", start)


def _collect_members(cid, pids, found):
    """Classify ``pids`` into ``found``. None if this pass is not proof."""
    for pid in pids:
        kind = _classify_pid(pid, cid)
        if kind == "vanished":
            # A member disappeared mid-classify. A child may already exist
            # and have been omitted from this pid list. Start a new pass.
            return None
        if kind is None:
            if _pid_exists(pid) is False:
                found.pop(pid, None)
                continue
            return None
        if kind == "other":
            found.pop(pid, None)
            continue
        found[pid] = kind[1]
    return found


def _scan_coalition_once(cid):
    """One complete pass. None if the pass is not proof.

    A pid that is already gone, including a zombie, is not a live member.
    A pid that appears during the pass is classified too: it may be the child
    of the one that disappeared. A live pid whose coalition and start time
    cannot be read together is UNKNOWN. Unrelated new pids are not.
    """
    pids = _all_pids()
    if pids is None:
        return None
    found = {}
    seen = set(pids)
    if _collect_members(cid, pids, found) is None:
        return None
    # Fold in births until a snapshot adds nobody. A parent that exits after
    # fork has already created its child, so the child is in a later snapshot.
    for _ in range(8):
        again = _all_pids()
        if again is None:
            return None
        born = [pid for pid in again if pid not in seen]
        if not born:
            break
        if _collect_members(cid, born, found) is None:
            return None
        seen.update(again)
    else:
        return None
    living = []
    for pid, start in found.items():
        verdict = _incarnation_in_coalition(pid, start, cid)
        # False is not proof this pid left no child. It can exit after the
        # last snapshot and the child is absent from this pass. Unknown is
        # the same: this pass cannot prove the coalition is empty. Only a
        # later pass that finds nobody does.
        if verdict is not True:
            return None
        living.append((pid, start))
    return living


def _coalition_members(cid):
    """(pid, start) for every process in this resource coalition.

    None means UNKNOWN. An empty list is one finished pass that saw nobody
    from its first snapshot through the confirming check. A member that
    vanishes during that check is not an empty tree: the pass restarts.
    A live pid that cannot be classified, or a birth that never settles,
    is not proof either.
    """
    if isinstance(cid, bool) or not isinstance(cid, int) or cid <= 0:
        return None
    for _ in range(20):
        found = _scan_coalition_once(cid)
        if found is not None:
            return found
    return None


def _process_cpu_usage(pid, started, *, footprint=False):
    """Read CPU, and optionally physical footprint, for one incarnation."""
    try:
        lib = _libproc()
        info = _ProcBsdInfo()
        size = lib.proc_pidinfo(pid, PROC_PIDTBSDINFO, 0,
                                ctypes.byref(info), ctypes.sizeof(info))
        if size != ctypes.sizeof(info):
            return None
        if ((int(info.pbi_start_tvsec), int(info.pbi_start_tvusec)) != started
                or int(info.pbi_pid) != pid):
            return None
        usage = _RUsageInfoV2()
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        lib.proc_pid_rusage.restype = ctypes.c_int
        if lib.proc_pid_rusage(pid, 2, ctypes.byref(usage)) != 0:
            return None
        check = _ProcBsdInfo()
        size = lib.proc_pidinfo(pid, PROC_PIDTBSDINFO, 0,
                                ctypes.byref(check), ctypes.sizeof(check))
        if (size != ctypes.sizeof(check)
                or (int(check.pbi_start_tvsec), int(check.pbi_start_tvusec)) != started):
            return None
    except (AttributeError, OSError, TypeError, ValueError):
        return None
    own_ns = int(usage.ri_user_time) + int(usage.ri_system_time)
    if not footprint:
        return own_ns / 1_000_000_000
    raw_name = bytes(info.pbi_name).split(b"\0", 1)[0]
    if not raw_name:
        raw_name = bytes(info.pbi_comm).split(b"\0", 1)[0]
    name = raw_name.decode("utf-8", "replace") or str(pid)
    return own_ns / 1_000_000_000, int(usage.ri_phys_footprint), name


def _append_run_log(run, name, message):
    data = (message.rstrip("\n") + "\n").encode("utf-8", "replace")
    try:
        with (Path(run) / name).open("ab") as output:
            output.write(data)
    except OSError:
        return 0
    return len(data)


def _process_tree_cpu_seconds(state, samples, *, footprint_sample=None, members=None):
    """Return cumulative high-water own CPU for all seen coalition members."""
    members = dict(members) if members is not None else _member_map(state)
    current = {}
    rows = []
    unreadable = 0
    for pid, started in members.items():
        key = f"{pid}:{started[0]}:{started[1]}"
        usage = (_process_cpu_usage(pid, started, footprint=True)
                 if footprint_sample is not None else _process_cpu_usage(pid, started))
        if usage is None:
            unreadable += 1
            continue
        if footprint_sample is None:
            current[key] = float(usage)
        else:
            cpu, physical, name = usage
            current[key] = float(cpu)
            rows.append({"pid": pid, "name": name, "footprint_bytes": physical})

    if footprint_sample is not None:
        rows.sort(key=lambda row: (-row["footprint_bytes"], row["pid"]))
        footprint_sample.update(
            footprint_bytes=sum(row["footprint_bytes"] for row in rows),
            top_processes=rows[:3], unreadable=unreadable, readable=len(rows),
        )
    if not members or unreadable:
        return None

    # Premise: a process's own CPU stays with that process; macOS reaping and
    # tracing transfer CPU only into ri_child_* counters, which are ignored.
    # Each CPU-second therefore belongs to one (pid, start-token) key. Taking
    # the maximum observed own time per key and summing those maxima is
    # monotone and cannot double-count, regardless of sampling order or
    # reparenting. Processes born and dead between samples are missed.
    # In Sol's 0.4s child / 0.5s inclusive parent
    # example, the total is the child's 0.4 plus the parent's own 0.1, not 0.9;
    # after a traced child returns to its original parent and is reaped, that
    # same 0.4 remains attributed only to the child's key.
    process_totals = samples.setdefault("processes", {})
    for key, own_seconds in current.items():
        process_totals[key] = max(float(process_totals.get(key, 0.0)), own_seconds)
    return sum(process_totals.values())


def _execution_wall_timeout(cpu_timeout, explicit_wall_timeout=None):
    if explicit_wall_timeout is not None:
        if (isinstance(explicit_wall_timeout, bool)
                or not isinstance(explicit_wall_timeout, (int, float))
                or not math.isfinite(explicit_wall_timeout)
                or explicit_wall_timeout <= 0):
            raise ValueError('wall timeout must be positive and finite')
        return float(explicit_wall_timeout)
    return max(3 * cpu_timeout, cpu_timeout + 6 * 60 * 60)


def _execution_deadline_kind(cpu_seconds, last_progress_age, cpu_timeout, no_progress_timeout,
                             *, cpu_accounting_fallback=False):
    if (not cpu_accounting_fallback and isinstance(cpu_seconds, (int, float))
            and not isinstance(cpu_seconds, bool) and cpu_seconds >= cpu_timeout):
        return "cpu"
    if last_progress_age >= no_progress_timeout:
        return "no-progress"
    return None


def _memory_limit_decision(sample, tracker, physical_memory_bytes):
    """Decide from fresh process readings; unreadable members add no cached bytes."""
    if sample.get("readable", 0) <= 0:
        return None
    footprint = sample["footprint_bytes"]
    peak = tracker.get("peak_footprint_bytes")
    tracker["peak_footprint_bytes"] = max(
        peak if isinstance(peak, int) and not isinstance(peak, bool) else 0,
        footprint,
    )
    if physical_memory_bytes is None or physical_memory_bytes <= 0:
        return None
    cap = physical_memory_bytes // 4
    net_floor = physical_memory_bytes * 15 // 100
    tracker["memory_cap_bytes"] = cap
    complete = not sample.get("unreadable")
    tracker["over_cap_samples"] = tracker.get("over_cap_samples", 0) + 1 if footprint > cap else (
        0 if complete else tracker.get("over_cap_samples", 0)
    )
    pressure = sample.get("memorystatus_level")
    tracker["low_pressure_samples"] = tracker.get("low_pressure_samples", 0) + 1 \
        if isinstance(pressure, int) and not isinstance(pressure, bool) \
        and 0 < pressure < 8 and footprint > net_floor else 0
    if tracker["over_cap_samples"] >= 2:
        return "per-run-cap", cap
    if tracker["low_pressure_samples"] >= 2:
        return "system-pressure", net_floor
    return None


def _update_cpu_sample_state(sampled, tracker):
    if (isinstance(sampled, (int, float)) and not isinstance(sampled, bool)
            and sampled >= 0):
        previous = tracker.get("seconds")
        tracker["seconds"] = max(float(previous or 0.0), float(sampled))
        tracker["failures"] = 0
    else:
        tracker["failures"] = int(tracker.get("failures", 0)) + 1
        if tracker["failures"] >= 3:
            tracker["fallback"] = True
            tracker["accounting"] = "unavailable"
    if tracker.get("accounting") != "unavailable":
        tracker["accounting"] = "available"
    return tracker


def _sample_workload_cpu(run, state, samples, *, footprint_sample=None,
                         marker_cache=None):
    if footprint_sample is not None:
        scanned = _process_group_snapshot(
            state.get("process_group_id"), lease_id=state.get("lease_id"),
            known_members=_member_map(state),
            marker_cache=marker_cache,
        )
    elif state.get("launch_method") == "process-group":
        scanned = _process_group_members(state.get("process_group_id"))
    else:
        scanned = _coalition_members(state['coalition_id'])
    if scanned is None:
        if footprint_sample is not None:
            footprint_sample.update(readable=0, unreadable=1)
        return None
    living = (dict(scanned) if isinstance(scanned, dict)
              else {pid: start for pid, start in scanned if start})
    sampled = _process_tree_cpu_seconds(
        state, samples, footprint_sample=footprint_sample,
        members=living if footprint_sample is not None else None,
    )
    if footprint_sample is None:
        _store_members(run, state, living)
    else:
        footprint_sample["members"] = living
    return sampled


def _incarnation_in_coalition(pid, started, cid):
    """True if this start time is in ``cid``, False if it is gone, else None.

    Membership and start time are re-read together. A pid reused into another
    coalition is not this incarnation and is not signalled.
    """
    same = _verify_incarnation(pid, started)
    if same is not True:
        return False if same is False else None
    found = _coalition_id(pid)
    if found is None:
        return None
    after = _verify_incarnation(pid, started)
    if after is not True:
        return False if after is False else None
    if found != cid:
        return None
    return True


def _private_tree_proof(state, cid, members=None, run=None):
    """True when the durable job coalition is private to this cleanup."""
    del members
    if (not isinstance(state, dict)
            or not _positive_cid(state.get("coalition_id"))
            or state.get("coalition_id") != cid
            or not _positive_cid(cid)):
        return False
    # XNU initializes coalition_next_id once per boot and assigns
    # coalition_next_id++ under the coalition list lock; coalition.id is
    # documented as monotonically increasing. That makes the boot-session
    # fence the incarnation fence for a coalition ID within one boot.
    # Source:
    # https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/coalition.c#L88-L90
    # https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/coalition.c#L258-L260
    # https://github.com/apple-oss-distributions/xnu/blob/main/osfmk/kern/coalition.c#L1228-L1268
    boot = state.get("coalition_boot_session")
    if not isinstance(boot, str) or not boot or _boot_session_id() != boot:
        return False
    holder = state.get("holder_coalition_id")
    holder_boot = state.get("holder_coalition_boot_session")
    if (not _positive_cid(holder) or cid == holder
            or not isinstance(holder_boot, str) or holder_boot != boot):
        return False
    mine = _coalition_id(os.getpid())
    if not _positive_cid(mine) or cid == mine:
        return False
    if run is None:
        identity = state.get("wrapper_identity")
    else:
        identity = _read_wrapper_identity(Path(run))
    if (not isinstance(identity, dict)
            or identity.get("coalition_id") != cid
            or identity.get("boot_session") != boot):
        return False
    if "workload_pid" in state:
        try:
            recorded_pid = int(state["workload_pid"])
        except (TypeError, ValueError):
            return False
        if identity.get("pid") != recorded_pid:
            return False
    if "workload_start" in state:
        recorded_start = _as_start(state["workload_start"])
        if recorded_start is None or tuple(identity.get("start") or ()) != recorded_start:
            return False
    return True


def _signal_incarnation(state, pid, started, cid, run=None):
    """TERM, then KILL only after a positive private-tree proof.

    Returns True when that incarnation is gone. A reused pid is not signalled.
    This is the only helper that sends a signal to a workload process.
    """
    pid = int(pid)
    if (pid <= 1 or pid == os.getpid() or started is None
            or not _private_tree_proof(state, cid, run=run)):
        return False

    def gone():
        verdict = _incarnation_in_coalition(pid, started, cid)
        if verdict is True:
            return False
        return True if verdict is False else None

    ready = gone()
    if ready is None:
        return False
    if ready:
        return True
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    deadline = time.monotonic() + TREE_GRACE_SECONDS
    while time.monotonic() < deadline:
        ready = gone()
        if ready is None:
            return False
        if ready:
            return True
        time.sleep(0.02)
    ready = gone()
    if ready is None:
        return False
    if ready:
        return True
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    time.sleep(0.05)
    ready = gone()
    return ready is True


def _member_entries(members):
    found = []
    for member in members or []:
        if not isinstance(member, dict):
            continue
        pid = member.get("pid")
        start = _as_start(member.get("start"))
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1 or start is None:
            continue
        entry = (pid, start)
        if entry not in found:
            found.append(entry)
    return found


def _member_map(state):
    found = {}
    for pid, start in _member_entries(state.get("members")):
        found[pid] = start
    try:
        leader = int(state.get("workload_pid"))
    except (TypeError, ValueError):
        leader = None
    leader_start = _as_start(state.get("workload_start"))
    if leader and leader > 1 and leader_start is not None:
        found.setdefault(leader, leader_start)
    return found


def _store_members(run, state, members):
    lease = None
    if run is not None:
        try:
            value = _read_run_lease(run)
        except (OSError, ValueError):
            value = None
        if isinstance(value, dict):
            lease = value

    saved = set(_member_entries(state.get("members")))
    if lease is not None:
        saved.update(_member_entries(lease.get("members")))
    retained = set()
    for pid, start in saved:
        if _recorded_leader_disposition(pid, start) in {"gone", "reused"}:
            continue
        retained.add((pid, start))

    current = set()
    for pid, start in (members or {}).items():
        start = _as_start(start)
        if (isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1
                or start is None):
            continue
        current.add((pid, start))
    combined = retained | current
    state["members"] = [{"pid": pid, "start": [start[0], start[1]]}
                         for pid, start in sorted(combined)]
    if lease is None:
        return
    lease["members"] = state["members"]
    if state.get("coalition_id"):
        lease["coalition_id"] = state["coalition_id"]
    if state.get("coalition_boot_session"):
        lease["coalition_boot_session"] = state["coalition_boot_session"]
    if state.get("workload_start"):
        lease["workload_start"] = state["workload_start"]
    if state.get("process_group_id"):
        lease["process_group_id"] = state["process_group_id"]
    if state.get("holder_coalition_id"):
        lease["holder_coalition_id"] = state["holder_coalition_id"]
    if state.get("holder_coalition_boot_session"):
        lease["holder_coalition_boot_session"] = state["holder_coalition_boot_session"]
    write_json(run / "lease.json", lease)


_LEASE_KEYS = (
    "launch_label", "coalition_id", "coalition_boot_session",
    "holder_coalition_id", "holder_coalition_boot_session", "workload_pid",
    "first_workload_pid", "process_group_id", "launch_method",
    "workload_start", "workload_relaunched", "exit_code", "exit_known",
    "job_remove_pending",
    "pending_result", "launch_submitted", "launch_seen", "launch_intent_at",
    "identity_status", "launch_rejected",
    "launch_failed",
    "finalization_bound_exceeded", "footprint_bytes", "peak_footprint_bytes",
    "memory_cap_bytes", "physical_memory_bytes", "memorystatus_level",
    "memory_limit_latched", "memory_sample_incomplete_logged",
)

# How long a recorded submit may lack a wrapper identity before recovery
# says the tree is unproven. Absence after that still keeps the slot.
_INTENT_HOLD_SECONDS = 60
_WRAPPER_IDENTITY = "wrapper-identity.json"


def _remember_identity(run, state):
    """Merge launch ownership onto the lease. Never drop a label already there."""
    if run is None:
        return
    try:
        lease = _read_run_lease(run)
    except (OSError, ValueError):
        return
    if not isinstance(lease, dict):
        return
    for key in _LEASE_KEYS:
        if key in state:
            lease[key] = state[key]
    write_json(run / "lease.json", lease)


def _positive_cid(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _private_coalition(state, run=None):
    """A coalition id proven different from the holder and this process."""
    cid = state.get("coalition_id")
    if not _private_tree_proof(state, cid, run=run):
        return None
    return cid


def _previous_boot_job_absent(state, run=None, *, cwd_guard=None, jobs_cache=None):
    """True only when an old boot and an absent launchd job prove death."""
    boot = state.get("coalition_boot_session")
    if not isinstance(boot, str) or not boot:
        identity = _read_wrapper_identity(run)
        boot = identity.get("boot_session") if isinstance(identity, dict) else None
    label = state.get("launch_label")
    if (not isinstance(boot, str) or not boot
            or not isinstance(label, str) or not label):
        return False
    identity = _read_wrapper_identity(run)
    if identity == "unreadable":
        return False
    if isinstance(identity, dict) and _verify_incarnation(
            identity["pid"], identity["start"]) is not False:
        return False
    paths = [path for path in (run, state.get("slot")) if path]
    cwd_guard = cwd_guard or _CwdSnapshotGuard()
    intruders = cwd_guard.intruders(paths)
    if intruders is None or intruders:
        return False
    current_boot = _boot_session_id()
    if not isinstance(current_boot, str) or not current_boot or boot == current_boot:
        return False
    # Boot session UUIDs are unique per boot, and reboot ends every process
    # from the recorded boot. A different UUID proves death only after live
    # wrapper identity and cwd evidence have been ruled out; a live process or
    # cwd intruder is contradictory evidence and keeps the lease unknown. The
    # verified absent launchd label is the second required death condition.
    if jobs_cache is None:
        return _job_view(label) == "absent"
    return _job_view(label, jobs=_job_list_for_pass(jobs_cache)) == "absent"


def _gate_open(run):
    return run is not None and (run / "workload-go").is_file()


def _workload_released(run, state):
    """True when the real command was allowed to exec."""
    return _gate_open(run) or bool(state.get("members"))


def clear_tree(managed, state, run, *, cwd_guard=None, jobs_cache=None, deadline=None,
               on_step=None):
    """Clear a detached process group or an earlier launchd coalition.

    Current leases use their recorded process group. Earlier leases keep the
    launchd coalition path until they drain.
    """
    del managed
    if state.get("launch_method") == "process-group":
        recovered = _recover_absent(
            run, state, jobs_cache=jobs_cache, deadline=deadline,
        )
        if recovered == "empty":
            return True
        _capture_exit_status(run, state)
        return _clear_process_group(run, state, deadline=deadline, on_step=on_step)
    jobs_cache = jobs_cache or {"loaded": False, "jobs": None}
    label = state.get("launch_label") or ""
    if label and _private_coalition(state, run) is None:
        adopted = _adopt_launch(run, state, jobs_cache=jobs_cache)
        if adopted == "unknown":
            if _previous_boot_job_absent(state, run, cwd_guard=cwd_guard,
                                         jobs_cache=jobs_cache):
                _capture_exit_status(run, state)
                state["identity_status"] = "previous-boot"
                state["job_remove_pending"] = False
                _remember_identity(run, state)
                return True
            return False
        if adopted == "empty":
            return True
    _capture_exit_status(run, state)
    cid = _private_coalition(state, run)
    if cid is None:
        if label or state.get("workload_pid") or state.get("members") or _gate_open(run):
            if _previous_boot_job_absent(state, run, cwd_guard=cwd_guard,
                                         jobs_cache=jobs_cache):
                _capture_exit_status(run, state)
                state["identity_status"] = "previous-boot"
                state["job_remove_pending"] = False
                _remember_identity(run, state)
                return True
            state["job_remove_pending"] = bool(label)
            _remember_identity(run, state)
            return False
        # No launch identity is not proof the slot is empty. A pre-start
        # holder can be draining with a live cwd and nothing else to name.
        paths = [p for p in (run, state.get("slot")) if p]
        cwd_guard = cwd_guard or _CwdSnapshotGuard()
        intruders = cwd_guard.intruders(paths)
        if intruders is None or intruders:
            return False
        return True
    cleared = _kill_members(run, state, cid, label, jobs_cache=jobs_cache, on_step=on_step)
    if not cleared and _previous_boot_job_absent(
            state, run, cwd_guard=cwd_guard, jobs_cache=jobs_cache):
        _capture_exit_status(run, state)
        state["identity_status"] = "previous-boot"
        state["job_remove_pending"] = False
        _remember_identity(run, state)
        return True
    return cleared


def _read_wrapper_identity(run):
    """The workload leader's pid, start token, and process-group identity.

    None if the file is not there yet. 'unreadable' if it is not a usable
    identity. A dict is the record.
    """
    if run is None:
        return None
    path = run / _WRAPPER_IDENTITY
    if not path.is_file():
        return None
    try:
        body = read_json(path)
    except (OSError, ValueError):
        return "unreadable"
    if not isinstance(body, dict):
        return "unreadable"
    pid = body.get("pid")
    start = _as_start(body.get("start"))
    cid = body.get("coalition_id")
    pgid = body.get("process_group_id")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1 or start is None:
        return "unreadable"
    if isinstance(cid, bool) or not isinstance(cid, int) or cid <= 0:
        cid = None
    if (pgid is not None
            and (isinstance(pgid, bool) or not isinstance(pgid, int) or pgid <= 1)):
        return "unreadable"
    boot = body.get("boot_session")
    if not isinstance(boot, str) or not boot:
        boot = None
    return {"pid": pid, "start": start, "coalition_id": cid,
            "boot_session": boot, "process_group_id": pgid}


def _process_group_matches(run, state, identity=None):
    if state.get("launch_method") != "process-group":
        return None
    try:
        pid = int(state.get("workload_pid"))
        pgid = int(state.get("process_group_id"))
    except (TypeError, ValueError):
        return None
    started = _as_start(state.get("workload_start"))
    if (isinstance(pgid, bool) or not isinstance(pgid, int) or pgid <= 1
            or pgid != pid or started is None):
        return None
    if identity is None:
        identity = _read_wrapper_identity(run)
    if isinstance(identity, dict):
        if (identity.get("pid") != pid or identity.get("start") != started
                or identity.get("process_group_id") != pgid):
            return None
    elif identity is None or identity == "unreadable":
        # The parent fsyncs these fields in lease.json before opening the gate.
        # Its durable identity remains sufficient if the duplicate file is lost.
        pass
    else:
        return None
    return pid, started, pgid


def _workload_process_members(run, state, *, deadline=None):
    """Census lease-marked descendants and ordinary members of recorded groups."""
    lease_id = state.get("lease_id")
    marked = _lease_process_members(lease_id, state=state, deadline=deadline)
    if marked is None:
        return None
    members = dict(marked)
    _store_members(run, state, members)
    groups = set()
    try:
        pgid = int(state.get("process_group_id"))
    except (TypeError, ValueError):
        pgid = None
    try:
        leader = int(state.get("workload_pid"))
    except (TypeError, ValueError):
        leader = None
    started = _as_start(state.get("workload_start"))
    if (pgid is not None and pgid > 1 and leader == pgid and started is not None):
        disposition = _recorded_leader_disposition(leader, started)
        if disposition == "unknown":
            return None
        if disposition in {"same", "gone"}:
            groups.add(pgid)
        elif _live_process_leads_group(leader, pgid) is False:
            # The pid was reused into a different group. The recorded group
            # can still hold leftovers, and this pid is not one of them.
            groups.add(pgid)
    uid = os.getuid()
    for pid, member_start in marked:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        info = _process_info(pid)
        if info is None:
            if _verify_incarnation(pid, member_start) is False:
                continue
            return None
        if info[0] != uid or info[2] != member_start:
            continue
        groups.add(info[1])
    for group in groups:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        group_members = _process_group_members(group, deadline=deadline)
        if group_members is None:
            return None
        _store_members(run, state, dict(group_members))
        for pid, member_start in group_members:
            previous = members.get(pid)
            if previous is not None and previous != member_start:
                return None
            members[pid] = member_start
    return sorted(members.items())


def _census_workload_process_members(run, state, *, deadline=None):
    members = _workload_process_members(run, state, deadline=deadline)
    if members is not None:
        _store_members(run, state, dict(members))
    return members


def _process_group_is_gone(run, state, *, deadline=None):
    if not _persisted_workload_members_are_gone(state):
        return False
    matched = _process_group_matches(run, state)
    if matched is None:
        # Before the gate opens there may be no durable leader identity yet.
        # A complete empty marker census proves that no wrapper can proceed.
        if (_command_has_started(run, state, _recorded_run_result(run, state))
                or _gate_open(run)):
            try:
                pid = int(state.get("workload_pid"))
                pgid = int(state.get("process_group_id"))
            except (TypeError, ValueError, OverflowError):
                return False
            if (pid <= 1 or pgid <= 1 or pid != pgid):
                return False
            members = _census_workload_process_members(
                run, state, deadline=deadline,
            )
            if members != []:
                return False
            started = _as_start(state.get("workload_start"))
            if started is None:
                return False
            disposition = _recorded_leader_disposition(pid, started)
            if (disposition == "reused"
                    and _live_process_leads_group(pid, pgid) is not False):
                # A reused pid that leads this numeric group, or whose group
                # cannot be read, is not the holder. Marker census is enough.
                return True
            if disposition not in {"gone", "reused"}:
                return False
            group_members = _process_group_members(pgid, deadline=deadline)
            if group_members is None:
                return False
            _store_members(run, state, dict(group_members))
            return group_members == []
        members = _census_workload_process_members(
            run, state, deadline=deadline,
        )
        return members == []
    pid, started, _pgid = matched
    disposition = _recorded_leader_disposition(pid, started)
    if disposition in {"same", "unknown"}:
        return False
    # A reused pid is not the holder. Its process group is omitted by the
    # census when the numeric id matches, so that group cannot keep the lease
    # and is not signalled.
    members = _census_workload_process_members(run, state, deadline=deadline)
    if members is None:
        return False
    return not members


def _clear_process_group(run, state, *, deadline=None, on_step=None):
    """Terminate every marked descendant and recorded-group member."""
    matched = _process_group_matches(run, state)
    if matched is not None and matched[2] == os.getpgrp():
        return False
    if matched is None and (_command_has_started(
            run, state, _recorded_run_result(run, state)) or _gate_open(run)):
        members = _census_workload_process_members(
            run, state, deadline=deadline,
        )
        if members == [] and _process_group_is_gone(run, state, deadline=deadline):
            state["job_remove_pending"] = False
            state["identity_status"] = "dead"
            _remember_identity(run, state)
            return True
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return False
    if matched is not None:
        pid, started, pgid = matched
        disposition = _recorded_leader_disposition(pid, started)
        if disposition == "unknown":
            return False
        if (disposition == "reused"
                and _live_process_leads_group(pid, pgid) is None
                and _process_is_other_uid(pid) is not True):
            # Same uid, start token mismatch, group id unreadable. Keep it.
            return False

    if on_step:
        on_step()
    # A same-uid process can be unreadable for a moment during exec. That
    # unknown fails this census closed, but it is not proof the recorded
    # group is still alive. Retry through the same grace the kill uses
    # before giving up. A process that stays unreadable still returns None.
    census_deadline = time.monotonic() + TREE_GRACE_SECONDS
    if deadline is not None:
        census_deadline = min(census_deadline, deadline)
    members = None
    while True:
        members = _census_workload_process_members(run, state, deadline=deadline)
        if members is not None or time.monotonic() >= census_deadline:
            break
        if on_step:
            on_step()
        time.sleep(0.02)
    if members is None:
        return False
    for attempt in range(2):
        if on_step:
            on_step()
        if deadline is not None and time.monotonic() >= deadline:
            return False
        if not members:
            if _process_group_is_gone(run, state, deadline=deadline):
                state["job_remove_pending"] = False
                state["identity_status"] = "dead"
                _remember_identity(run, state)
                return True
            return False
        sig = signal.SIGTERM if attempt == 0 else signal.SIGKILL
        for member_pid, member_start in members:
            if member_pid == os.getpid():
                return False
            same = _verify_incarnation(member_pid, member_start)
            if same is None:
                return False
            if same is False:
                continue
            try:
                os.kill(member_pid, sig)
            except ProcessLookupError:
                continue
            except OSError:
                return False
        wait_deadline = time.monotonic() + (TREE_GRACE_SECONDS if attempt == 0 else 2.0)
        if deadline is not None:
            wait_deadline = min(wait_deadline, deadline)
        while time.monotonic() < wait_deadline:
            if on_step:
                on_step()
            refreshed = _census_workload_process_members(
                run, state, deadline=deadline,
            )
            if refreshed is None:
                # Keep the last proven member list and try again inside
                # this grace. Replacing it with unknown would skip SIGKILL.
                time.sleep(0.02)
                continue
            members = refreshed
            if not members:
                if _process_group_is_gone(run, state, deadline=deadline):
                    state["job_remove_pending"] = False
                    state["identity_status"] = "dead"
                    _store_members(run, state, {})
                    _remember_identity(run, state)
                    return True
                return False
            time.sleep(0.02)
    state["job_remove_pending"] = True
    _remember_identity(run, state)
    return False


def _identity_allows_release(run, state):
    """True only when a recorded launch is positively gone.

    A recorded process group or launchd job must be positively gone.
    """
    if state.get("launch_method") == "process-group":
        return _process_group_is_gone(run, state)

    ident = _read_wrapper_identity(run)
    if ident is None and not state.get("launch_submitted"):
        return True
    if not isinstance(ident, dict):
        return False
    if _verify_incarnation(ident["pid"], ident["start"]) is not False:
        return False
    if _previous_boot_job_absent(state, run):
        state["identity_status"] = "previous-boot"
        return True
    cid = ident.get("coalition_id")
    boot = ident.get("boot_session")
    if not cid or not isinstance(boot, str) or not boot or _boot_session_id() != boot:
        return False
    if state.get("coalition_id") not in (None, cid):
        return False
    if state.get("coalition_boot_session") not in (None, boot):
        return False
    members = _coalition_members(cid)
    if members is None:
        return False
    _store_members(run, state, dict(members))
    return not members


def _hold_unproven(run, state):
    """Keep the slot. After the intent window, say the wrapper was not proved."""
    started = state.get("launch_intent_at")
    if (isinstance(started, bool) or not isinstance(started, (int, float))
            or time.time() >= started + _INTENT_HOLD_SECONDS):
        state["identity_status"] = "unproven"
    state["job_remove_pending"] = True
    _remember_identity(run, state)
    return "unknown"


def _unlaunched_workload_empty(run, state, *, jobs_cache=None):
    """True when a failed launch never created a workload and none remains.

    Legacy launchd intent needs a complete label and coalition proof. A failed
    detached spawn is empty only when Popen rejected it before creating a pid.
    """
    if run is None or _read_wrapper_identity(run) is not None:
        return False
    if (run / "command-started").exists() or _gate_open(run):
        return False
    if state.get("command_started") is True:
        return False
    if (state.get("launch_method") == "process-group"
            and state.get("launch_rejected") is True):
        return True
    if state.get("workload_pid") or state.get("members") or state.get("coalition_id"):
        return False
    pending = state.get("pending_result")
    if not isinstance(pending, dict) or pending.get("command_started") is not False:
        return False
    label = state.get("launch_label") or ""
    view = (_job_view(label) if jobs_cache is None else
            _job_view(label, jobs=_job_list_for_pass(jobs_cache)))
    if not isinstance(label, str) or not label or view != "absent":
        return False
    holder = state.get("holder_coalition_id")
    if not _positive_cid(holder):
        return False
    members = _coalition_members(holder)
    if members is None or members:
        return False
    return True


def _recover_absent(run, state, *, jobs_cache=None, deadline=None):
    """An absent launch identity is not by itself proof the tree is empty.

    Release when the wrapper's incarnation is dead and its coalition has no
    members, when launchd explicitly rejected a label that is still absent,
    or when a launch that never started is proven to have left nothing. A
    missing identity with anything unproven stays unknown.
    """
    # Only the explicit launchd rejection proof can bypass the recorded-intent
    # path. An ambiguous submit failure may have accepted the job already.
    if state.get("launch_method") == "process-group":
        identity = _read_wrapper_identity(run)
        if identity is None:
            if (not _command_has_started(run, state, _recorded_run_result(run, state))
                    and not _gate_open(run)
                    and _clear_process_group(run, state, deadline=deadline)):
                state["job_remove_pending"] = False
                state["identity_status"] = "dead"
                _remember_identity(run, state)
                return "empty"
            return _hold_unproven(run, state)
        if isinstance(identity, dict):
            state["workload_pid"] = str(identity["pid"])
            state.setdefault("first_workload_pid", str(identity["pid"]))
            state["workload_start"] = [identity["start"][0], identity["start"][1]]
            state["process_group_id"] = identity.get("process_group_id")
        elif identity != "unreadable":
            return _hold_unproven(run, state)
        if _process_group_is_gone(run, state):
            state["job_remove_pending"] = False
            state["identity_status"] = "dead"
            _remember_identity(run, state)
            return "empty"
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    if (state.get("launch_rejected") is True
            and (_job_view(state.get("launch_label") or "") if jobs_cache is None else
                 _job_view(state.get("launch_label") or "",
                           jobs=_job_list_for_pass(jobs_cache))) == "absent"):
        ident = _read_wrapper_identity(run)
        if not isinstance(ident, dict):
            state["job_remove_pending"] = False
            _remember_identity(run, state)
            return "empty"
    ident = _read_wrapper_identity(run)
    if ident == "unreadable":
        return _hold_unproven(run, state)
    if not isinstance(ident, dict):
        if _unlaunched_workload_empty(run, state, jobs_cache=jobs_cache):
            state["job_remove_pending"] = False
            state["identity_status"] = "dead"
            _remember_identity(run, state)
            return "empty"
        return _hold_unproven(run, state)
    verdict = _verify_incarnation(ident["pid"], ident["start"])
    if verdict is None:
        return _hold_unproven(run, state)
    state["workload_pid"] = str(ident["pid"])
    state.setdefault("first_workload_pid", str(ident["pid"]))
    state["workload_start"] = [ident["start"][0], ident["start"][1]]
    if ident.get("coalition_id"):
        state["coalition_id"] = ident["coalition_id"]
    if ident.get("boot_session"):
        state["coalition_boot_session"] = ident["boot_session"]
    if verdict is True or not _identity_allows_release(run, state):
        state["job_remove_pending"] = True
        if verdict is True and not _positive_cid(state.get("holder_coalition_id")):
            state["identity_status"] = "holder-coalition-unknown"
            _remember_identity(run, state)
            return "unknown"
        _remember_identity(run, state)
        if verdict is True and _private_coalition(state, run):
            return "ready"
        return "unknown"
    state["job_remove_pending"] = False
    if state.get("identity_status") != "previous-boot":
        state["identity_status"] = "dead"
    _remember_identity(run, state)
    return "empty"


def _adopt_launch(run, state, *, jobs_cache=None):
    """Name a job whose coalition was not recorded yet.

    'ready' means state now has a private coalition. 'empty' means the
    workload never exec'd and the job is verified gone. 'unknown' keeps
    the lease.
    """
    label = state.get("launch_label") or ""
    view = (_job_view(label) if jobs_cache is None else
            _job_view(label, jobs=_job_list_for_pass(jobs_cache)))
    if view == "unknown":
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    if view == "absent":
        return _recover_absent(run, state, jobs_cache=jobs_cache)
    kind, pid, code = view
    if kind == "exited":
        ident = _read_wrapper_identity(run)
        if isinstance(ident, dict):
            state["workload_pid"] = str(ident["pid"])
            state.setdefault("first_workload_pid", str(ident["pid"]))
        _capture_exit_status(run, state)
        if _workload_released(run, state):
            _remember_identity(run, state)
            return "unknown"
        if not _remove_job(label, jobs_cache=jobs_cache):
            state["job_remove_pending"] = True
            _remember_identity(run, state)
            return "unknown"
        state["job_remove_pending"] = False
        _remember_identity(run, state)
        return "empty"
    if not _positive_cid(state.get("holder_coalition_id")):
        state["identity_status"] = "holder-coalition-unknown"
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    ident = _read_wrapper_identity(run)
    started = ident["start"] if isinstance(ident, dict) else _as_start(state.get("workload_start"))
    persisted_cid = ident.get("coalition_id") if isinstance(ident, dict) else state.get("coalition_id")
    if isinstance(ident, dict) and ident["pid"] != pid:
        started = None
    if started is None:
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    identity = _identity_for_job(label, pid, started, persisted_cid,
                                 ident.get("boot_session") if isinstance(ident, dict) else None)
    if identity is None:
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    start, cid, boot = identity
    holder = state.get("holder_coalition_id")
    state["workload_pid"] = str(pid)
    state.setdefault("first_workload_pid", str(pid))
    state["workload_start"] = [start[0], start[1]]
    if not _positive_cid(holder):
        state["identity_status"] = "holder-coalition-unknown"
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    holder_boot = state.get("holder_coalition_boot_session")
    if (cid == holder or not _positive_cid(cid)
            or not isinstance(boot, str) or not boot
            or holder_boot != boot):
        state["identity_status"] = "coalition-not-private"
        state["job_remove_pending"] = True
        _remember_identity(run, state)
        return "unknown"
    state["coalition_id"] = cid
    state["coalition_boot_session"] = boot
    state["holder_coalition_id"] = holder
    _remember_identity(run, state)
    return "ready"


def _kill_members(run, state, cid, label, *, jobs_cache=None, on_step=None):
    persisted = _member_map(state)
    for _ in range(5):
        if on_step:
            on_step()
        scanned = _coalition_members(cid)
        if scanned is None:
            state["job_remove_pending"] = bool(label)
            _store_members(run, state, persisted)
            _remember_identity(run, state)
            return False
        current = dict(persisted)
        for pid, start in scanned:
            if pid <= 1 or pid == os.getpid():
                continue
            current[pid] = start
        living = {}
        for pid, start in current.items():
            verdict = _incarnation_in_coalition(pid, start, cid)
            if verdict is False:
                continue
            if verdict is None:
                state["job_remove_pending"] = bool(label)
                _store_members(run, state, current)
                _remember_identity(run, state)
                return False
            living[pid] = start
        _store_members(run, state, living)
        if living and not _positive_cid(state.get("holder_coalition_id")):
            state["identity_status"] = "holder-coalition-unknown"
            state["job_remove_pending"] = bool(label)
            _remember_identity(run, state)
            return False
        if living and not _private_tree_proof(state, cid, run=run):
            state["identity_status"] = "coalition-not-private"
            state["job_remove_pending"] = bool(label)
            _remember_identity(run, state)
            return False
        if not living:
            if not _remove_job(label, jobs_cache=jobs_cache):
                state["job_remove_pending"] = True
                _remember_identity(run, state)
                return False
            again = _coalition_members(cid)
            if again is None:
                state["job_remove_pending"] = bool(label)
                _remember_identity(run, state)
                return False
            _store_members(run, state, dict(again))
            leftovers = [(pid, start) for pid, start in again
                         if pid > 1 and pid != os.getpid()]
            if leftovers:
                persisted = dict(leftovers)
                continue
            if not _identity_allows_release(run, state):
                state["job_remove_pending"] = bool(label)
                _remember_identity(run, state)
                return False
            state["job_remove_pending"] = False
            _remember_identity(run, state)
            return True
        for pid, start in living.items():
            _signal_incarnation(state, pid, start, cid, run=run)
        persisted = living
    state["job_remove_pending"] = bool(label)
    _store_members(run, state, persisted)
    _remember_identity(run, state)
    return False


def _job_label(lease_id):
    return "com.goalflight.remote-ci." + str(lease_id)


def _launchctl_jobs():
    """label -> (pid or None, exit code or None). None if the list failed."""
    listed = _run_command(["launchctl", "list"])
    if listed is None or listed.returncode != 0:
        return None
    jobs = {}
    for line in listed.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            parts = line.split()
        if len(parts) < 3:
            continue
        label = parts[-1]
        pid_text, status = parts[0], parts[1]
        if label == "Label" and pid_text == "PID":
            continue
        pid = int(pid_text) if pid_text.isdigit() else None
        code = int(status) if status.lstrip("-").isdigit() else None
        if code is not None and code > 255 and code & 0xff == 0:
            code >>= 8
        jobs[label] = (pid, code)
    return jobs


def _job_list_for_pass(cache):
    if not cache.get("loaded"):
        cache["jobs"] = _launchctl_jobs()
        cache["loaded"] = True
    return cache["jobs"]


def _job_view(label, *, jobs=_JOB_LIST_UNSET):
    """'absent', 'unknown', or ('running'|'exited', pid or None, code or None)."""
    if not label:
        return "absent"
    if jobs is _JOB_LIST_UNSET:
        jobs = _launchctl_jobs()
    if jobs is None:
        return "unknown"
    if label not in jobs:
        return "absent"
    pid, code = jobs[label]
    if pid:
        return ("running", pid, code)
    return ("exited", None, code)


def _remove_job(label, *, jobs_cache=None):
    """True only when a successful listing proves the label is gone."""
    if jobs_cache is not None:
        jobs_cache["loaded"] = False
    if not label:
        return True
    if _job_view(label) == "absent":
        return True
    if _job_view(label) == "unknown":
        return False
    if _run_command(["launchctl", "remove", label]) is None:
        return False
    return _job_view(label) == "absent"


def _gc_missing_remote_ci_jobs():
    """Remove only per-run jobs whose workload wrapper is already missing."""
    jobs = _launchctl_jobs()
    if jobs is None:
        return False
    label_shape = re.compile(r"com\.goalflight\.remote-ci\.[0-9a-fA-F]{32}")
    for label in jobs:
        if label_shape.fullmatch(label) is None:
            continue
        printed = None
        for domain in (f"gui/{os.getuid()}", f"user/{os.getuid()}"):
            candidate = _run_command(["launchctl", "print", f"{domain}/{label}"])
            if candidate is not None and candidate.returncode == 0:
                printed = candidate.stdout
                break
        if printed is None:
            continue
        wrapper = None
        for line in printed.splitlines():
            try:
                values = shlex.split(line.strip())
            except ValueError:
                continue
            for value in values:
                path = Path(value)
                if path.is_absolute() and path.name == "workload-launch.py":
                    wrapper = path
                    break
            if wrapper is not None:
                break
        if wrapper is None:
            continue
        try:
            os.lstat(wrapper)
        except OSError as exc:
            if exc.errno not in (errno.ENOENT, errno.ENOTDIR):
                continue
        else:
            continue
        _remove_job(label)
    return True


REMOTE_CI_LAUNCHD_GC_INTERVAL_SECONDS = 10 * 60


def _gc_missing_remote_ci_jobs_if_due(managed, *, force=False):
    """Rate-limit the global launchd sweep; failed listings do not consume it."""
    stamp = managed / ".remote-ci-launchd-gc"
    lock_path = managed / ".remote-ci-launchd-gc.lock"
    try:
        with lock_path.open("a+") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            now = time.time()
            if not force:
                try:
                    last_run = stamp.stat().st_mtime
                except FileNotFoundError:
                    last_run = None
                if (
                    last_run is not None
                    and now - last_run < REMOTE_CI_LAUNCHD_GC_INTERVAL_SECONDS
                ):
                    return
            if not _gc_missing_remote_ci_jobs():
                return
            stamp.write_text("1", encoding="ascii")
            os.utime(stamp, (now, now))
    except OSError:
        # A read-only or unavailable managed root must not block admission.
        return


def _capture_exit_status(run, state, wait=False, *, jobs_cache=None):
    """Read the workload's own exit record, then first-launch status if safe.

    Does not remove the job. A missing code is not success. Returns the
    code, or None when it is not known yet.
    """
    exit_path = run / "exit.json" if run is not None else None
    if exit_path is not None and exit_path.exists():
        try:
            outcome = read_json(exit_path)
        except (OSError, ValueError, TypeError):
            return None
        if not isinstance(outcome, dict):
            return None
        prior_pid = state.get("first_workload_pid", state.get("workload_pid"))
        try:
            prior_pid = int(prior_pid)
        except (TypeError, ValueError):
            prior_pid = None
        code = outcome.get("returncode")
        if (prior_pid is None or outcome.get("pid") != prior_pid
                or isinstance(code, bool) or not isinstance(code, int)):
            return None
        state["exit_code"] = code
        state["exit_known"] = True
        _remember_identity(run, state)
        return code
    code = state.get("exit_code")
    if (state.get("exit_known") is True and isinstance(code, int)
            and not isinstance(code, bool)):
        return code
    if state.get("workload_relaunched") is True:
        return None
    if run is not None and (run / "relaunch-noop").exists():
        state["workload_relaunched"] = True
        _remember_identity(run, state)
        return None
    label = state.get("launch_label")
    if not label:
        return None
    deadline = time.monotonic() + (2.0 if wait else 0.0)
    while True:
        view = (_job_view(label) if jobs_cache is None else
                _job_view(label, jobs=_job_list_for_pass(jobs_cache)))
        prior_pid = state.get("first_workload_pid", state.get("workload_pid"))
        relaunched = (
            isinstance(view, tuple) and view[0] == "running"
            and prior_pid is not None and view[1] is not None
            and str(view[1]) != str(prior_pid)
        )
        if relaunched:
            state["workload_relaunched"] = True
            _remember_identity(run, state)
            return None
        if isinstance(view, tuple) and view[0] == "exited":
            identity = _read_wrapper_identity(run) if run is not None else None
            if (prior_pid is None or not isinstance(identity, dict)
                    or str(identity.get("pid")) != str(prior_pid)
                    or (run / "relaunch-noop").exists()):
                return None
            found = view[2]
            if isinstance(found, int) and not isinstance(found, bool):
                state["exit_code"] = found
                state["exit_known"] = True
                _remember_identity(run, state)
                return found
        if view == "absent" or time.monotonic() >= deadline:
            return None
        time.sleep(0.02)


def _terminal_result(state):
    """Structured outcome from a captured exit code. Unknown is not success."""
    code = state.get("exit_code")
    if (state.get("exit_known") is True and isinstance(code, int)
            and not isinstance(code, bool)):
        return {"returncode": code, "timed_out": False,
                "status": "completed" if code == 0 else "died", "exit_known": True,
                "command_started": state.get("command_started") is True}
    return {"returncode": 2, "timed_out": False, "status": "died",
            "exit_known": False,
            "command_started": state.get("command_started") is True}


def _publish_pending(run, state):
    """Write result.json from the outcome recorded before job removal."""
    if run is None or (run / "result.json").exists():
        return
    pending = state.get("pending_result")
    if not isinstance(pending, dict) or not pending.get("status"):
        if state.get("exit_known") is not True:
            return
        pending = _terminal_result(state)
    write_json(run / "result.json", pending)


def _stable_identity(pid):
    """(start, coalition, boot) when two reads agree, else None."""
    first = _coalition_id(pid)
    start = _start_time(pid)
    second = _coalition_id(pid)
    start_again = _start_time(pid)
    boot = _boot_session_id()
    if (first is None or second is None or start is None
            or first != second or start != start_again or first <= 0 or not boot):
        return None
    return start, first, boot


def _identity_for_job(label, pid, started, coalition, boot_session):
    """(start, coalition, boot) only when the live identity is persisted.

    ``started`` is the first observation (the wrapper's own record). The
    same pid with a different start is a different process: do not adopt it.
    """
    if _verify_incarnation(pid, started) is not True:
        return None
    identity = _stable_identity(pid)
    if identity is None or identity[0] != started:
        return None
    if not _positive_cid(coalition) or identity[1] != coalition:
        return None
    if not isinstance(boot_session, str) or not boot_session or identity[2] != boot_session:
        return None
    view = _job_view(label)
    if not (isinstance(view, tuple) and view[0] == "running" and view[1] == pid):
        return None
    if _verify_incarnation(pid, started) is not True:
        return None
    return started, coalition, boot_session


# Field layout matches _ProcBsdInfo. The wrapper is a separate
# process and cannot import this module when the node is exec'd from a string.
_WORKLOAD_WRAPPER = (
    "import json, os, resource, re, shlex, socket, subprocess, sys, time, uuid\n"
    "import xml.etree.ElementTree as ET\n"
    "from pathlib import Path\n"
    "spec = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))\n"
    "run = Path(sys.argv[1]).resolve().parent\n"
    "if (run / 'command-started').exists():\n"
    "    try:\n"
    "        fd = os.open(str(run / 'relaunch-noop'), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
    "        os.close(fd)\n"
    "    except FileExistsError:\n"
    "        pass\n"
    "    sys.exit(0)\n"
    "gate = sys.argv[2]\n"
    f"gate_deadline = time.monotonic() + {WORKLOAD_START_GATE_TIMEOUT_SECONDS!r}\n"
    "while not os.path.exists(gate) and time.monotonic() < gate_deadline:\n"
    "    time.sleep(min(0.02, max(0.0, gate_deadline - time.monotonic())))\n"
    "if not os.path.exists(gate):\n"
    "    sys.exit(124)\n"
    "try:\n"
    "    started_fd = os.open(str(run / 'command-started'), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
    "except FileExistsError:\n"
    "    sys.exit(0)\n"
    "else:\n"
    "    os.close(started_fd)\n"
    "cwd = spec.get('cwd') or ''\n"
    "emit_receipt = spec.get('emit_receipt')\n"
    "command_profile_prefix = spec.get('command_profile_prefix')\n"
    "nonpytest_profile = isinstance(command_profile_prefix, list) and bool(command_profile_prefix)\n"
    "env = dict(spec['env'])\n"
    "try:\n"
    "    load_start = list(os.getloadavg())\n"
    "except (AttributeError, OSError):\n"
    "    load_start = []\n"
    "usage_before = resource.getrusage(resource.RUSAGE_CHILDREN)\n"
    "wall_start = time.monotonic()\n"
    "try:\n"
    "    if emit_receipt and not nonpytest_profile and env.get('GOALFLIGHT_REMOTE_CI_EXIT_ONLY') != '1':\n"
    "        # This fresh per-run JUnit file separates executed cases from stale stdout summaries.\n"
    "        # It addresses accidental echoed output; hostile command tampering is out of scope.\n"
    "        junitxml_path = run / 'pytest-results.xml'\n"
    "        junitxml_option = '--junitxml=' + shlex.quote(str(junitxml_path))\n"
    "        report_options = [junitxml_option]\n"
    "        if env.get('GOALFLIGHT_REMOTE_CI_EMIT_REPORT_LOG') == '1':\n"
    "            report_options.append('--report-log=' + shlex.quote(str(run / 'pytest-report.jsonl')))\n"
    "        env['PYTEST_ADDOPTS'] = ' '.join(filter(None, (env.get('PYTEST_ADDOPTS', ''), *report_options)))\n"
    "    # Keep ordinary children in the recorded group; the inherited lease\n"
    "    # marker also covers descendants that start a separate session.\n"
    "    child = subprocess.Popen(spec['argv'], env=env, cwd=cwd or None)\n"
    "    returncode = child.wait()\n"
    "except OSError as exc:\n"
    "    print('remote command could not start: ' + str(exc), file=sys.stderr, flush=True)\n"
    "    returncode = 127\n"
    "else:\n"
    "    exit_record = {'pid': os.getpid(), 'returncode': returncode,\n"
    "                   'signal': -returncode if returncode < 0 else None}\n"
    "    temporary = run / ('exit.json.' + str(os.getpid()) + '.' + uuid.uuid4().hex + '.tmp')\n"
    "    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)\n"
    "    try:\n"
    "        with os.fdopen(fd, 'w', encoding='utf-8') as output:\n"
    "            json.dump(exit_record, output, sort_keys=True)\n"
    "            output.write('\\n')\n"
    "            output.flush()\n"
    "            os.fsync(output.fileno())\n"
    "        try:\n"
    "            os.link(str(temporary), str(run / 'exit.json'))\n"
    "        except FileExistsError:\n"
    "            pass\n"
    "    finally:\n"
    "        temporary.unlink(missing_ok=True)\n"
    "if not emit_receipt:\n"
    "    sys.exit(returncode)\n"
    "passed, failed, skipped, errors = 0, 0, 0, 0\n"
    "failure_node_ids, collection_errors, first_error_lines, failure_excerpt = [], [], [], []\n"
    "failure_summary_complete = False\n"
    "# JUnit testcase elements include xfails (skipped), ordinary xpasses (passed), and strict xpasses (failures).\n"
    "# Strict xpass remains red because pytest's own return code and JUnit failure both say so.\n"
    "try:\n"
    "    junit_root = ET.parse(run / 'pytest-results.xml').getroot()\n"
    "    for testcase in junit_root.iter('testcase'):\n"
    "        if testcase.find('failure') is not None:\n"
    "            failed += 1\n"
    "        elif testcase.find('error') is not None:\n"
    "            errors += 1\n"
    "        elif testcase.find('skipped') is not None:\n"
    "            skipped += 1\n"
    "        else:\n"
    "            passed += 1\n"
    "except (OSError, ET.ParseError):\n"
    "    pass\n"
    "usage_after = resource.getrusage(resource.RUSAGE_CHILDREN)\n"
    "wall_seconds = time.monotonic() - wall_start\n"
    "try:\n"
    "    load_end = list(os.getloadavg())\n"
    "except (AttributeError, OSError):\n"
    "    load_end = []\n"
    "cpu_seconds = (usage_after.ru_utime + usage_after.ru_stime - usage_before.ru_utime - usage_before.ru_stime)\n"
    "if emit_receipt and not nonpytest_profile:\n"
    "    try:\n"
    "        with (run / 'stdout').open('rb') as output:\n"
    "            output.seek(max(0, output.seek(0, os.SEEK_END) - 65536))\n"
    "            tail = output.read().decode('utf-8', errors='replace')\n"
    "        error_block_lines = 0\n"
    "        for line in tail.splitlines():\n"
    "            if re.match(r'^\\s*E(?:\\s|$)', line):\n"
    "                if len(failure_excerpt) < 20 and error_block_lines < 5:\n"
    "                    failure_excerpt.append(line.strip()[:500])\n"
    "                error_block_lines += 1\n"
    "            else:\n"
    "                error_block_lines = 0\n"
    "        lines = tail.splitlines()\n"
    "        summary_header = next((index for index, line in enumerate(lines)\n"
    "                               if 'short test summary info' in line.lower()), None)\n"
    "        summary_end = next((index for index in range(len(lines) - 1, -1, -1)\n"
    "                            if re.search(r'\\bin\\s+[0-9]+(?:\\.[0-9]+)?s(?:\\s+\\([^)]*\\))?\\s*(?:=+\\s*)?$', lines[index])), None)\n"
    "        if summary_header is not None and summary_end is not None and summary_end > summary_header:\n"
    "            failure_summary_complete = True\n"
    "            for line in lines[summary_header + 1:summary_end]:\n"
    "                match = re.match(r'^\\s*(FAILED|ERROR)\\s+(.+?)\\s*$', line)\n"
    "                if not match:\n"
    "                    continue\n"
    "                kind, summary_item = match.groups()\n"
    "                if kind == 'ERROR' and line.strip() not in first_error_lines:\n"
    "                    first_error_lines.append(line.strip())\n"
    "                if kind == 'ERROR' and summary_item.startswith('collecting '):\n"
    "                    path = summary_item[len('collecting '):]\n"
    "                    if path and path not in collection_errors:\n"
    "                        collection_errors.append(path)\n"
    "                    continue\n"
    "                node_id = summary_item.rsplit(' - ', 1)[0] if ' - ' in summary_item else summary_item\n"
    "                if '::' not in node_id or not all(part.strip() for part in node_id.split('::', 1)):\n"
    "                    continue\n"
    "                if node_id not in failure_node_ids:\n"
    "                    failure_node_ids.append(node_id)\n"
    "    except OSError:\n"
    "        pass\n"
    "receipt = {'schema': 'goalflight.remote-ci.receipt.v1', 'hostname': socket.gethostname(),\n"
    "    'status': 'pass' if returncode == 0 else 'fail', 'returncode': returncode,\n"
    "    'passed': passed, 'failed': failed, 'skipped': skipped, 'errors': errors,\n"
    "    'failing_node_ids': failure_node_ids, 'collection_import_errors': collection_errors,\n"
    "    'first_error_lines': first_error_lines,\n"
    "    'failure_summary': {'failing_node_ids': failure_node_ids, 'collection_import_errors': collection_errors},\n"
    "    'failure_excerpt': failure_excerpt, 'failure_summary_complete': failure_summary_complete,\n"
    "    'stdout_path': str((run / 'stdout').resolve()),\n"
    "    'box_id': env.get('GOALFLIGHT_REMOTE_CI_BOX', ''),\n"
    "    'expected_hostname': env.get('GOALFLIGHT_REMOTE_CI_EXPECTED_HOSTNAME', ''),\n"
    "    'measured_hostname': socket.gethostname(),\n"
    "    'tip_sha': env.get('GOALFLIGHT_REMOTE_CI_TIP_SHA', ''),\n"
    "    'candidate_sha': env.get('GOALFLIGHT_REMOTE_CI_CANDIDATE_SHA', ''),\n"
    "    'head_sha': env.get('GOALFLIGHT_REMOTE_CI_HEAD_SHA', ''),\n"
    "    'snapshot_sha': env.get('GOALFLIGHT_REMOTE_CI_SNAPSHOT_SHA', ''),\n"
    "    'dirty': env.get('GOALFLIGHT_REMOTE_CI_DIRTY', 'false') == 'true',\n"
    "    'command_id': env.get('GOALFLIGHT_REMOTE_CI_COMMAND_ID', ''),\n"
    "    'process_cpu_seconds': max(0.0, cpu_seconds), 'wall_seconds': max(0.0, wall_seconds),\n"
    "    'duration_seconds': max(0.0, wall_seconds), 'load_average_start': load_start,\n"
    "    'load_average_end': load_end, 'route': 'studio',\n"
    "    'route_reason': env.get('GOALFLIGHT_REMOTE_CI_ROUTE_REASON', ''),\n"
    "    'project_id': env.get('GOALFLIGHT_REMOTE_CI_PROJECT_ID', ''),\n"
    "    'policy_outcome': env.get('GOALFLIGHT_REMOTE_CI_POLICY_OUTCOME', 'ran_remote'),\n"
    "    'fallback_reason': None,\n"
    "    'requirements_sha256': env.get('GOALFLIGHT_REMOTE_CI_REQUIREMENTS_SHA256', ''),\n"
    "    'venv_path': env.get('GOALFLIGHT_REMOTE_CI_VENV_PATH', ''),\n"
    "    'pinned_packages': json.loads(env.get('GOALFLIGHT_REMOTE_CI_PINNED_PACKAGES_JSON', '{}'))}\n"
    "if nonpytest_profile:\n"
    "    for name in ('passed', 'failed', 'skipped', 'errors', 'failing_node_ids',\n"
    "                 'collection_import_errors', 'first_error_lines', 'failure_summary',\n"
    "                 'failure_excerpt', 'failure_summary_complete'):\n"
    "        receipt.pop(name, None)\n"
    "    receipt['stderr_path'] = str((run / 'stderr').resolve())\n"
    "command_override_id = env.get('GOALFLIGHT_REMOTE_CI_COMMAND_OVERRIDE_ID', '')\n"
    "if command_override_id:\n"
    "    receipt['command_override_id'] = command_override_id\n"
    "profile = json.loads(env.get('GOALFLIGHT_REMOTE_CI_PROFILE_RECEIPT_JSON', '{}'))\n"
    "if profile:\n"
    "    receipt['profile'] = profile\n"
    "print(json.dumps(receipt, sort_keys=True), flush=True)\n"
    "sys.exit(returncode)\n"
)


def _await_command_started(run, pid, started):
    """Wait for the workload wrapper's existing command-start signal."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if (run / 'command-started').is_file():
            return True
        if _same_process(pid, started) is not True:
            return False
        time.sleep(0.02)
    return False


def _spawn_detached(argv, *, cwd=None, env=None, stdin=None, stdout=None,
                    stderr=None):
    """Start an independent session with no inherited SSH streams."""
    return subprocess.Popen(
        argv, cwd=cwd, env=env,
        stdin=subprocess.DEVNULL if stdin is None else stdin,
        stdout=subprocess.DEVNULL if stdout is None else stdout,
        stderr=subprocess.DEVNULL if stderr is None else stderr,
        start_new_session=True,
    )


_SURVIVAL_TEST_WORKLOAD = r"""
import json, os, sys, time
from pathlib import Path

test_id, receipt_path = sys.argv[1:]
time.sleep(3)
receipt = {
    "schema": "goalflight.remote-ci.survival-receipt.v1",
    "test_id": test_id,
    "status": "completed",
    "pid": os.getpid(),
    "completed_at": time.time(),
}
path = Path(receipt_path)
temporary = path.with_name(path.name + ".tmp")
with temporary.open("x", encoding="utf-8") as output:
    json.dump(receipt, output, sort_keys=True)
    output.write("\n")
    output.flush()
    os.fsync(output.fileno())
os.replace(temporary, path)
"""


def _survival_test_launch(managed):
    managed = Path(managed).resolve()
    test_id = uuid.uuid4().hex
    test_root = managed / "survival-tests" / test_id
    test_root.mkdir(parents=True, mode=0o700)
    receipt = test_root / "receipt.json"
    process = _spawn_detached(
        [sys.executable, "-c", _SURVIVAL_TEST_WORKLOAD,
         test_id, str(receipt)],
    )
    deadline = time.monotonic() + 5
    identity = None
    while time.monotonic() < deadline:
        identity = _process_group_identity(process.pid)
        if identity is not None:
            break
        if process.poll() is not None:
            process.wait()
            raise RuntimeError("survival workload exited before identity was recorded")
        time.sleep(0.02)
    if identity is None or identity[0] != process.pid:
        if process.poll() is None:
            process.terminate()
        raise RuntimeError("survival workload process group could not be verified")
    started = identity[1]
    record = {
        "schema": "goalflight.remote-ci.survival-test.v1",
        "test_id": test_id,
        "pid": process.pid,
        "start": [started[0], started[1]],
        "process_group_id": identity[0],
        "receipt": str(receipt),
    }
    write_json(test_root / "launch.json", record)
    if not _fsync_file(test_root / "launch.json"):
        if (_process_group_identity(process.pid) == identity
                and process.poll() is None):
            try:
                os.killpg(identity[0], signal.SIGKILL)
            except OSError:
                pass
        raise RuntimeError("survival-test identity could not be made durable")
    return {"status": "started", "test_id": test_id, "pid": process.pid}


def _survival_test_verify(managed, test_id):
    if not isinstance(test_id, str) or not re.fullmatch(r"[0-9a-f]{32}", test_id):
        raise ValueError("invalid survival-test id")
    managed = Path(managed).resolve()
    test_root = managed / "survival-tests" / test_id
    record = read_json(test_root / "launch.json")
    if (not isinstance(record, dict)
            or record.get("schema") != "goalflight.remote-ci.survival-test.v1"
            or record.get("test_id") != test_id
            or record.get("process_group_id") != record.get("pid")):
        raise ValueError("survival-test identity is invalid")
    try:
        pid = int(record["pid"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("survival-test identity is invalid") from None
    started = _as_start(record.get("start"))
    if pid <= 1 or started is None:
        raise ValueError("survival-test identity is invalid")
    receipt_path = test_root / "receipt.json"
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            receipt = read_json(receipt_path)
        except (OSError, ValueError):
            receipt = None
        if (isinstance(receipt, dict)
                and receipt.get("schema") == "goalflight.remote-ci.survival-receipt.v1"
                and receipt.get("test_id") == test_id
                and receipt.get("status") == "completed"
                and receipt.get("pid") == pid
                and _verify_incarnation(pid, started) is False):
            return {"status": "completed", "test_id": test_id,
                    "pid": pid, "receipt_written": True}
        time.sleep(0.1)
    raise TimeoutError("survival workload did not exit with a completion receipt")


def _submit_workload(run, state, argv, env, cwd, command_profile_prefix=None):
    """Launch one detached workload group and persist its pid/start token."""
    lease_id = state.get("lease_id")
    if not isinstance(lease_id, str) or re.fullmatch(r"[0-9a-f]{32}", lease_id) is None:
        return "lease identity is invalid"
    workload_env = dict(env)
    workload_env[_LEASE_ENV_MARKER] = lease_id
    spec_path = run / "workload-spec.json"
    wrapper_path = run / "workload-launch.py"
    gate_path = run / "workload-go"
    spec_fd = os.open(spec_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(spec_fd, "w", encoding="utf-8") as spec_file:
        spec_file.write(json.dumps({
            "cwd": cwd or "", "argv": list(argv), "env": workload_env,
            "emit_receipt": workload_env.get("GOALFLIGHT_REMOTE_CI_EMIT_RECEIPT") == "1",
            "command_profile_prefix": command_profile_prefix,
        }))
    wrapper_path.write_text(_WORKLOAD_WRAPPER)
    stdout = run / "stdout"
    stderr = run / "stderr"
    stdout.touch()
    stderr.touch()
    state["launch_method"] = "process-group"
    state["launch_intent_at"] = time.time()
    state["job_remove_pending"] = True
    state.pop("launch_rejected", None)
    write_json(run / "lease.json", state)
    if not _fsync_file(run / "lease.json"):
        return None
    try:
        recorded = _read_run_lease(run)
    except (OSError, ValueError):
        return None
    if not isinstance(recorded, dict):
        return None
    if recorded.get("launch_method") != "process-group":
        return None
    try:
        with stdout.open("ab") as output, stderr.open("ab") as errors:
            process = _spawn_detached(
                [sys.executable, str(wrapper_path), str(spec_path), str(gate_path)],
                env={_LEASE_ENV_MARKER: lease_id},
                stdin=subprocess.DEVNULL, stdout=output, stderr=errors,
            )
    except OSError as exc:
        state["launch_rejected"] = True
        state["job_remove_pending"] = False
        _remember_identity(run, state)
        return str(exc)
    deadline = time.monotonic() + 1.0
    identity = None
    while time.monotonic() < deadline:
        identity = _process_group_identity(process.pid)
        if identity is not None:
            break
        if process.poll() is not None:
            process.wait()
            break
        time.sleep(0.01)
    if identity is None or identity[0] != process.pid:
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            process.terminate()
            process.wait(timeout=0.3)
        if process.poll() is None:
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                process.kill()
                process.wait(timeout=2.0)
        state["launch_failed"] = True
        state["launch_rejected"] = process.poll() is not None
        state["job_remove_pending"] = not state["launch_rejected"]
        _remember_identity(run, state)
        return "workload process identity could not be recorded"
    pgid, started = identity
    wrapper_identity = {
        "pid": process.pid,
        "start": [started[0], started[1]],
        "process_group_id": pgid,
    }
    state["workload_pid"] = str(process.pid)
    state.setdefault("first_workload_pid", str(process.pid))
    state["workload_start"] = wrapper_identity["start"]
    state["process_group_id"] = pgid
    state["launch_seen"] = True
    state["job_remove_pending"] = False
    try:
        identity_path = run / _WRAPPER_IDENTITY
        write_json(identity_path, wrapper_identity)
        if not _fsync_file(identity_path):
            raise OSError("wrapper identity could not be made durable")
        _remember_identity(run, state)
        lease_path = run / "lease.json"
        if not _fsync_file(lease_path):
            raise OSError("lease process identity could not be made durable")
        recorded = _read_run_lease(run)
        if (not isinstance(recorded, dict)
                or recorded.get("workload_pid") != str(process.pid)
                or recorded.get("workload_start") != wrapper_identity["start"]
                or recorded.get("process_group_id") != pgid
                or _verify_incarnation(process.pid, started) is not True):
            raise OSError("lease process identity did not verify")
        gate_path.write_text("1")
        return process.pid, started, pgid, process
    except (OSError, ValueError, TypeError) as exc:
        # The wrapper has not received its gate, so its group contains no
        # command descendants. Kill the Popen-owned child before marking the
        # failed launch; a later node scan can prove the marker is absent.
        if _verify_incarnation(process.pid, started) is True:
            with contextlib.suppress(OSError):
                os.kill(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=0.3)
        except subprocess.TimeoutExpired:
            if _verify_incarnation(process.pid, started) is True:
                with contextlib.suppress(OSError):
                    os.kill(process.pid, signal.SIGKILL)
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                process.wait(timeout=2.0)
        state["launch_failed"] = True
        state["job_remove_pending"] = _verify_incarnation(process.pid, started) is not False
        _remember_identity(run, state)
        return str(exc)
    return None

def past_deadline(state):
    deadline = state.get("phase_deadline_epoch")
    if (state.get("phase") not in {"setup", "execution", "finalization"}
            or not isinstance(deadline, (int, float))
            or isinstance(deadline, bool)):
        deadline = state.get("deadline_epoch")
    return isinstance(deadline, (int, float)) and not isinstance(deadline, bool) and time.time() >= deadline


def prunable(run, state):
    # Released bodies only. A dead holder with a live workload is unknown and stays.
    # Token sentinels live outside the run directory and are never removed here.
    if state.get("state") != "released":
        return False
    if not _gc_holder_unlocked(run):
        return False
    return True


# Enqueue GC makes at most two fresh pre-deletion census ATTEMPTS (including
# refusals), so lock time stays at one filtering census plus two fresh ones.
MAX_GC_DELETIONS_PER_PASS = 2
# Bounds holder admission lock time to one filter census plus two fresh
# admitted ownership-change attempts; refusals spend an attempt too.
MAX_OWNERSHIP_CENSUS_ATTEMPTS_PER_PASS = 2


def _valid_result_for_gc(run):
    try:
        result = read_json(Path(run) / "result.json")
    except (OSError, ValueError):
        return False
    return isinstance(result, dict)


def _gc_workload_is_dead(lease, *, deadline=None):
    if deadline is not None and time.monotonic() >= deadline:
        return None
    pid_value = lease.get("workload_pid")
    started = _as_start(lease.get("workload_start"))
    if pid_value is None and started is None:
        return lease.get("command_started") is False
    try:
        pid = int(pid_value)
    except (TypeError, ValueError, OverflowError):
        return False
    if isinstance(pid_value, bool) or pid <= 1 or started is None:
        return False
    return _same_process(pid, started, deadline=deadline) is False


def _result_finish_time(run, lease, finished_at):
    finish = lease.get("released_at")
    if isinstance(finish, bool) or not isinstance(finish, (int, float)):
        lease_id = lease.get("lease_id")
        finish = finished_at.get(lease_id) if isinstance(finished_at, dict) else None
    if isinstance(finish, bool) or not isinstance(finish, (int, float)):
        try:
            finish = (Path(run) / "result.json").stat().st_mtime
        except OSError:
            return None
    return finish


def _released_run_is_gc_ready(run, lease, finished_at, now, *, require_result=True):
    lease_id = lease.get("lease_id")
    if (lease.get("state") != "released"
            or not isinstance(lease_id, str)
            or lease_id != Path(run).name
            or not _gc_holder_unlocked(run)
            or (require_result and not _valid_result_for_gc(run))):
        return False
    if require_result:
        finish = _result_finish_time(run, lease, finished_at)
    else:
        finish = lease.get("released_at")
        if isinstance(finish, bool) or not isinstance(finish, (int, float)):
            return False
    return (finish is not None and 0 <= now - finish
            and now - finish >= RELEASED_PAYLOAD_GRACE_SECONDS)


def _gc_released_run_payloads(managed, apply, *, deadline, budget,
                              cwd_guard=None):
    """Trim payloads only after a reconciled release has outlived client waits."""
    managed = Path(managed)
    _, finished_at = _result_index_summary(managed)
    if finished_at is None:
        return [{"class": "UNKNOWN", "gc_class": "run_payload", "bytes": 0,
                 "path": str(_result_index_paths(managed)[0])}]
    cwd_guard = cwd_guard or _CwdSnapshotGuard()
    rows = []
    for run in iter_run_dirs(managed):
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        rows.extend(_gc_prune_trash(
            _gc_trash_parent(run), gc_class="source_bundle", apply=apply,
            budget=budget, deadline=deadline,
        ))
    now = time.time()
    for run in iter_run_dirs(managed):
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            continue
        if not isinstance(lease, dict):
            continue
        result_ready = _released_run_is_gc_ready(run, lease, finished_at, now)
        # Released, holder-unlocked runs cannot read bundles; tails still need results.
        bundle_ready = result_ready or _released_run_is_gc_ready(
            run, lease, finished_at, now, require_result=False,
        )
        if not bundle_ready:
            continue
        retained = managed / "resident-results" / run.name
        guarded_paths = [run]
        if retained.is_dir() and not retained.is_symlink():
            guarded_paths.append(retained)
        candidates = [run / "source.bundle"]
        if result_ready:
            candidates.extend(run / name for name in ("stdout", "stderr"))
            if retained in guarded_paths:
                candidates.extend(retained / name for name in ("stdout", "stderr"))
        for path in candidates:
            if time.monotonic() >= deadline or budget[0] <= 0:
                break
            if not path.exists() or path.is_symlink():
                continue
            intruders = cwd_guard.intruders(guarded_paths, candidate=True)
            if intruders is None or intruders:
                continue
            if path.name in {"stdout", "stderr"}:
                intruders = cwd_guard.intruders(guarded_paths) if apply else []
                if intruders is None or intruders:
                    continue
                try:
                    tail_bytes = int(lease.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES))
                except (TypeError, ValueError, OverflowError):
                    tail_bytes = DEFAULT_RESULT_TAIL_BYTES
                tail_bytes = min(MAX_RESULT_TAIL_BYTES, max(1, tail_bytes))
                freed, complete = _gc_keep_stream_tail(
                    path, tail_bytes, apply=apply, budget=budget,
                    deadline=deadline,
                )
                if freed:
                    rows.append({"class": "ELIGIBLE", "gc_class": "output_tail",
                                 "bytes": freed, "path": str(path)})
                elif not complete:
                    rows.append({"class": "BUDGET", "gc_class": "output_tail",
                                 "bytes": 0, "path": str(path)})
                continue
            intruders = cwd_guard.intruders(guarded_paths) if apply else []
            if intruders is None or intruders:
                continue
            freed, complete = _gc_prune_target(
                path, apply=apply, budget=budget, deadline=deadline,
            )
            if freed or not complete:
                rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                             "gc_class": "source_bundle", "bytes": freed,
                             "path": str(path)})
    return rows


def _resident_pair_gc_paths(managed, lease_id):
    if (not isinstance(lease_id, str) or lease_id in {"", ".", ".."}
            or "/" in lease_id or "\\" in lease_id):
        return None
    managed = Path(managed)
    transaction = managed / RESIDENT_PAIR_GC_ROOT / lease_id
    return (
        transaction,
        managed / "runs" / lease_id,
        managed / "resident-results" / lease_id,
    )


def _begin_resident_pair_gc(managed, lease_id):
    paths = _resident_pair_gc_paths(managed, lease_id)
    if paths is None:
        return None
    transaction, original, retained = paths
    root = transaction.parent
    if root.is_symlink():
        return None
    try:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not root.is_dir() or not _fsync_file(root):
            return None
        transaction.mkdir(mode=0o700)
        if not _fsync_file(root):
            return None
    except OSError:
        return None
    intent_path = transaction / "intent.json"
    try:
        temporary = _stage_json(intent_path, {
            "schema": RESIDENT_PAIR_GC_SCHEMA,
            "lease_id": lease_id,
            "original": str(original),
            "retained": str(retained),
        })
    except OSError:
        return None
    try:
        if not _fsync_file(temporary):
            return None
        _publish_staged_json(temporary, intent_path)
        if not _fsync_file(intent_path):
            return None
        return transaction
    except OSError:
        return None
    finally:
        with contextlib.suppress(OSError):
            temporary.unlink(missing_ok=True)


def _resident_pair_gc_intent(managed, transaction):
    transaction = Path(transaction)
    paths = _resident_pair_gc_paths(managed, transaction.name)
    if paths is None or paths[0] != transaction:
        return None
    intent_path = transaction / "intent.json"
    if intent_path.is_symlink():
        return None
    try:
        intent = read_json(intent_path)
    except (OSError, ValueError):
        return None
    _, original, retained = paths
    if (not isinstance(intent, dict)
            or intent.get("schema") != RESIDENT_PAIR_GC_SCHEMA
            or intent.get("lease_id") != transaction.name
            or intent.get("original") != str(original)
            or intent.get("retained") != str(retained)):
        return None
    return transaction.name, original, retained


def _clear_resident_pair_gc_intent(transaction):
    transaction = Path(transaction)
    try:
        (transaction / "intent.json").unlink(missing_ok=True)
        if not _fsync_file(transaction):
            return False
        root = transaction.parent
        transaction.rmdir()
        if not _fsync_file(root):
            return False
        with contextlib.suppress(OSError):
            root.rmdir()
            _fsync_file(root.parent)
        return True
    except OSError:
        return False


def _restore_resident_pair_gc(transaction, original, retained):
    staged = (Path(transaction) / "retained", Path(transaction) / "original")
    targets = (Path(retained), Path(original))
    for source, target in zip(staged, targets):
        if source.is_symlink() or not (source.exists() or source.is_symlink()):
            continue
        if target.exists() or target.is_symlink():
            return False
        try:
            os.rename(source, target)
        except OSError:
            return False
        if not _fsync_file(target.parent) or not _fsync_file(Path(transaction)):
            return False
    return _clear_resident_pair_gc_intent(transaction)


def _resume_resident_pair_gc(transaction, intent, *, budget, deadline,
                             cwd_guard):
    _, original, retained = intent
    transaction = Path(transaction)
    staged = (transaction / "original", transaction / "retained")
    sources = (Path(original), Path(retained))
    targets = [path for path in (*sources, *staged)
               if path.exists() or path.is_symlink()]
    if any(path.is_symlink() or not path.is_dir() for path in targets):
        return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                 "path": str(transaction)}], False
    intruders = cwd_guard.intruders(targets, candidate=True)
    if intruders is None or intruders:
        return [{"class": "UNKNOWN" if intruders is None else "LIVE",
                 "gc_class": "run_body", "bytes": 0,
                 "path": str(transaction)}], False
    intruders = cwd_guard.intruders(targets)
    if intruders is None or intruders:
        return [{"class": "UNKNOWN" if intruders is None else "LIVE",
                 "gc_class": "run_body", "bytes": 0,
                 "path": str(transaction)}], False
    for source, target in zip(sources, staged):
        if time.monotonic() >= deadline or budget[0] <= 0:
            return [{"class": "BUDGET", "gc_class": "run_body", "bytes": 0,
                     "path": str(transaction)}], False
        source_exists = source.exists() or source.is_symlink()
        target_exists = target.exists() or target.is_symlink()
        if source.is_symlink() or target.is_symlink() or (source_exists and target_exists):
            return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                     "path": str(transaction)}], False
        if not source_exists:
            continue
        try:
            os.rename(source, target)
        except OSError:
            _restore_resident_pair_gc(transaction, original, retained)
            return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                     "path": str(transaction)}], False
        if not _fsync_file(source.parent) or not _fsync_file(transaction):
            return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                     "path": str(transaction)}], False
    staged = tuple(path for path in staged if path.exists())
    rows = []
    freed = 0
    complete = True
    for path in staged:
        amount, path_complete = _gc_prune_staged_tree(
            path, apply=True, budget=budget, deadline=deadline,
            preserve_root_names=GC_RUN_BODY_METADATA_NAMES,
        )
        freed += amount
        complete = complete and path_complete
    if freed or not complete:
        rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                     "gc_class": "run_body", "bytes": freed,
                     "path": str(retained)})
    if complete and _clear_resident_pair_gc_intent(transaction):
        return rows, True
    return rows, False


def _recover_resident_pair_gc(managed, *, apply, budget, deadline, cwd_guard):
    root = Path(managed) / RESIDENT_PAIR_GC_ROOT
    rows = []
    pending = set()
    attempts = 0
    if not root.exists() and not root.is_symlink():
        return rows, pending, attempts
    if root.is_symlink() or not root.is_dir():
        return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                 "path": str(root)}], pending, attempts
    try:
        transactions = sorted(root.iterdir())
    except OSError:
        return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                 "path": str(root)}], pending, attempts
    pending = {transaction.name for transaction in transactions
               if transaction.is_dir() and not transaction.is_symlink()}
    for transaction in transactions:
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        if transaction.is_symlink() or not transaction.is_dir():
            rows.append({"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                         "path": str(transaction)})
            continue
        intent_path = transaction / "intent.json"
        if not intent_path.exists() and not intent_path.is_symlink():
            if not apply:
                rows.append({"class": "UNKNOWN", "gc_class": "run_body",
                             "bytes": 0, "path": str(transaction)})
                continue
            try:
                temporary_files = list(transaction.iterdir())
            except OSError:
                temporary_files = [transaction]
            if all(item.is_file() and not item.is_symlink()
                   and re.fullmatch(r"intent\.json\.[0-9a-f]{32}", item.name)
                   for item in temporary_files):
                try:
                    for item in temporary_files:
                        item.unlink(missing_ok=True)
                    transaction.rmdir()
                    _fsync_file(root)
                    pending.discard(transaction.name)
                except OSError:
                    rows.append({"class": "UNKNOWN", "gc_class": "run_body",
                                 "bytes": 0, "path": str(transaction)})
                continue
            rows.append({"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                         "path": str(transaction)})
            continue
        intent = _resident_pair_gc_intent(managed, transaction)
        if intent is None:
            rows.append({"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                         "path": str(transaction)})
            continue
        lease_id = intent[0]
        if not apply:
            rows.append({"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                         "path": str(transaction)})
            continue
        attempts += 1
        pair_rows, complete = _resume_resident_pair_gc(
            transaction, intent, budget=budget, deadline=deadline,
            cwd_guard=cwd_guard,
        )
        rows.extend(pair_rows)
        if complete:
            pending.discard(lease_id)
    if apply:
        with contextlib.suppress(OSError):
            root.rmdir()
            _fsync_file(root.parent)
    return rows, pending, attempts


def gc_run_bodies(managed, request, apply, *, cap_deletions=False,
                  deadline=None, budget=None):
    """Drop terminal bodies; apply callers hold the managed run-GC flock."""
    deadline = deadline or time.monotonic() + GC_PASS_DEADLINE_SECONDS
    budget = budget if isinstance(budget, list) else [
        GC_PASS_MAX_BYTES if budget is None else max(0, int(budget))
    ]
    success_keep = _limit(request, "retain_max_count", SUCCESS_KEEP, int)
    failure_keep = _limit(request, "retain_failure_count", FAILURE_KEEP, int)
    success_age = max(
        RUN_BODY_RETENTION_FLOOR_SECONDS,
        _limit(request, "retain_max_age_seconds", SUCCESS_AGE_SECONDS, (int, float)),
    )
    failure_age = max(
        RUN_BODY_RETENTION_FLOOR_SECONDS,
        _limit(request, "retain_failure_age_seconds", FAILURE_AGE_SECONDS, (int, float)),
    )
    _, finished_at = _result_index_summary(managed)
    if finished_at is None:
        return [{"class": "UNKNOWN", "gc_class": "run_body", "bytes": 0,
                 "path": str(_result_index_paths(managed)[0])}]
    rows = []
    cwd_guard = _CwdSnapshotGuard()
    pair_rows, pending_pairs, pair_attempts = _recover_resident_pair_gc(
        managed, apply=apply, budget=budget, deadline=deadline,
        cwd_guard=cwd_guard,
    )
    rows.extend(pair_rows)
    runs_root = Path(managed) / "runs"
    retained_root = Path(managed) / "resident-results"
    rows.extend(_gc_prune_trash(
        _gc_trash_parent(runs_root), gc_class="run_body", apply=apply,
        budget=budget, deadline=deadline,
        preserve_root_names=GC_RUN_BODY_METADATA_NAMES,
    ))
    rows.extend(_gc_prune_trash(
        _gc_trash_parent(retained_root), gc_class="run_body", apply=apply,
        budget=budget, deadline=deadline,
        preserve_root_names=GC_RUN_BODY_METADATA_NAMES,
    ))
    grouped = {"success": [], "failure": []}
    now = time.time()
    runs = managed / "runs"
    bodies = (*(sorted(runs.iterdir()) if runs.is_dir() else ()), *iter_retained_dirs(managed))
    for path in bodies:
        if time.monotonic() >= deadline:
            break
        if path.name in pending_pairs:
            continue
        if path.is_symlink() or not path.is_dir():
            continue
        try:
            state = _read_run_lease(path)
        except (OSError, ValueError):
            rows.append({"class": "UNKNOWN", "bytes": directory_bytes(path), "path": str(path)})
            continue
        if state is _LEASE_ABSENT:
            continue
        if not isinstance(state, dict):
            rows.append({"class": "UNKNOWN", "bytes": directory_bytes(path), "path": str(path)})
            continue
        if (state.get("resident_submission") is True
                and path.parent != managed / "resident-results"
                and (managed / "resident-results" / path.name).exists()):
            # Its terminal body is retained independently of legacy GC. If the
            # retained partner is already gone (a pair deletion removed it and
            # then failed on this original), fall through and collect this
            # original as an ordinary body, so it is retried rather than stranded.
            continue
        original = Path(state.get("run_directory", str(path)))
        if original != path and original.exists():
            try:
                original_state = _read_run_lease(original)
            except (OSError, ValueError):
                continue
            if not isinstance(original_state, dict):
                continue
            if not isinstance(original_state, dict):
                continue
            if (original_state.get("state") != "released"
                    or not _gc_holder_unlocked(original)):
                continue
        if not prunable(path, state):
            continue
        exit_code = None
        if (path / "result.json").exists():
            try:
                exit_code = read_json(path / "result.json").get("returncode")
            except (OSError, ValueError):
                exit_code = None
        kind = "success" if exit_code == 0 else "failure"
        terminal_at = _result_finish_time(path, state, finished_at)
        if terminal_at is None:
            rows.append({"class": "UNKNOWN", "bytes": directory_bytes(path), "path": str(path)})
            continue
        grouped[kind].append((terminal_at, path, state))
    doomed = []
    for kind, items in grouped.items():
        keep = success_keep if kind == "success" else failure_keep
        age = success_age if kind == "success" else failure_age
        items.sort()
        count_eligible = [item for item in items
                          if now - item[0] >= RUN_BODY_RETENTION_FLOOR_SECONDS]
        overflow = count_eligible[:max(0, len(count_eligible) - keep)]
        aged = [item for item in count_eligible if now - item[0] >= age]
        chosen = {item[1]: item for item in overflow + aged}
        doomed.extend(chosen.values())
    # Do the host-wide process/cwd census only after the cheap lease, result,
    # retention and age checks have established that a body could be pruned.
    # The guard caches this one snapshot for every candidate in the pass.
    path_groups = []
    for _acquired, path, state in doomed:
        original = Path(state.get("run_directory", str(path)))
        path_groups.append([path, original] if original != path else [path])
    intruders_by_body = cwd_intruders_many(
        path_groups, snapshot=cwd_guard.for_pass(),
    ) if path_groups else []
    eligible = []
    for (acquired, path, state), intruders in zip(doomed, intruders_by_body):
        if intruders is None or intruders:
            rows.append({"class": "UNKNOWN" if intruders is None else "LIVE",
                         "bytes": directory_bytes(path), "path": str(path)})
            continue
        eligible.append((acquired, path, state))
    doomed = eligible
    deletions = pair_attempts
    for acquired, path, state in doomed:
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        del acquired
        if apply:
            if cap_deletions and deletions >= MAX_GC_DELETIONS_PER_PASS:
                break
            original = Path(state.get("run_directory", str(path)))
            if (path.parent == managed / "resident-results"
                    and original == managed / "runs" / path.name and original.is_dir()
                    and not original.is_symlink()):
                # A resident pair (runs/<id> plus resident-results/<id>) is ONE
                # deletion: one fresh census over both paths, then both removed
                # back-to-back, so the cap can never split the pair and strand
                # the retained body as UNKNOWN on later passes.
                deletions += 1
                lease_id = state.get("lease_id")
                if lease_id != path.name:
                    rows.append({"class": "UNKNOWN", "gc_class": "run_body",
                                 "bytes": 0, "path": str(path)})
                    continue
                transaction = _begin_resident_pair_gc(managed, lease_id)
                if transaction is None:
                    rows.append({"class": "UNKNOWN", "gc_class": "run_body",
                                 "bytes": 0, "path": str(path)})
                    continue
                intent = _resident_pair_gc_intent(managed, transaction)
                if intent is None:
                    rows.append({"class": "UNKNOWN", "gc_class": "run_body",
                                 "bytes": 0, "path": str(path)})
                    pending_pairs.add(lease_id)
                    continue
                pair_rows, complete = _resume_resident_pair_gc(
                    transaction, intent, budget=budget,
                    deadline=deadline, cwd_guard=cwd_guard,
                )
                rows.extend(pair_rows)
                if not complete:
                    pending_pairs.add(lease_id)
                continue
            deletions += 1
            intruders = cwd_guard.intruders([path])
            if intruders is None or intruders:
                rows.append({"class": "UNKNOWN" if intruders is None else "LIVE",
                             "gc_class": "run_body", "bytes": 0,
                             "path": str(path)})
                continue
            freed, complete = _gc_prune_target(
                path, apply=True, budget=budget, deadline=deadline,
                preserve_staged_names=GC_RUN_BODY_METADATA_NAMES,
            )
            if freed or not complete:
                rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                             "gc_class": "run_body", "bytes": freed,
                             "path": str(path)})
        else:
            freed, complete = _gc_prune_target(
                path, apply=False, budget=budget, deadline=deadline,
                preserve_staged_names=GC_RUN_BODY_METADATA_NAMES,
            )
            if freed or not complete:
                rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                             "gc_class": "run_body", "bytes": freed,
                             "path": str(path)})
    rows.extend(_gc_run_scratch(
        managed, apply, cwd_guard=cwd_guard, deadline=deadline, budget=budget,
        deletion_budget=(MAX_GC_DELETIONS_PER_PASS - deletions)
        if cap_deletions else None,
    ))
    return rows


def _gc_run_scratch(managed, apply, *, cwd_guard=None, deletion_budget=None,
                    deadline=None, budget=None):
    cwd_guard = cwd_guard or _CwdSnapshotGuard()
    deadline = deadline or time.monotonic() + GC_PASS_DEADLINE_SECONDS
    budget = budget if isinstance(budget, list) else [
        GC_PASS_MAX_BYTES if budget is None else max(0, int(budget))
    ]
    _, finished_at = _result_index_summary(managed)
    if finished_at is None:
        return [{"class": "UNKNOWN", "gc_class": "scratch", "bytes": 0,
                 "path": str(_result_index_paths(managed)[0])}]
    scratch_root = Path(managed) / "tmp"
    rows = _gc_prune_trash(
        _gc_trash_parent(scratch_root), gc_class="scratch", apply=apply,
        budget=budget, deadline=deadline,
    )
    if not scratch_root.is_dir():
        return rows
    leases = {}
    for run in iter_run_dirs(managed):
        if time.monotonic() >= deadline:
            break
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            leases[run.name] = None
            continue
        if lease is _LEASE_ABSENT:
            leases[run.name] = None
            continue
        if not isinstance(lease, dict):
            leases[run.name] = None
            continue
        if not isinstance(lease, dict):
            leases[run.name] = None
            continue
        lease_id = lease.get("lease_id")
        if not isinstance(lease_id, str) or lease_id != run.name:
            leases[run.name] = None
            continue
        leases[lease_id] = (run, lease)
    now = time.time()
    deletions = 0
    for path in sorted(scratch_root.iterdir()):
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        if (apply and deletion_budget is not None
                and deletions >= deletion_budget):
            break
        if path.is_symlink() or not path.is_dir():
            continue
        leased = leases.get(path.name)
        if leased is None and path.name in leases:
            continue
        run = lease = None
        if leased is not None:
            run, lease = leased
        if lease is not None and lease.get("state") != "released":
            continue
        if lease is not None:
            if not _released_run_is_gc_ready(run, lease, finished_at, now):
                continue
        try:
            age = now - path.stat().st_mtime
        except OSError:
            continue
        deadline_age = DEFAULT_REMOTE_RUN_TIMEOUT_SECONDS
        if age < deadline_age:
            continue
        intruders = cwd_guard.intruders([path], candidate=True)
        if intruders is None or intruders:
            rows.append({"class": "UNKNOWN" if intruders is None else "LIVE",
                         "gc_class": "scratch", "bytes": 0, "path": str(path)})
            continue
        if apply:
            intruders = cwd_guard.intruders([path])
            if intruders is None or intruders:
                rows.append({"class": "UNKNOWN" if intruders is None else "LIVE",
                             "gc_class": "scratch", "bytes": 0, "path": str(path)})
                continue
        body_bytes, complete = _gc_prune_target(
            path, apply=apply, budget=budget, deadline=deadline,
        )
        rows.append({"class": "SCRATCH",
                     "gc_class": "scratch", "bytes": body_bytes,
                     "path": str(path)})
        if not complete:
            continue
        if apply:
            deletions += 1
    return rows


def iter_run_dirs(managed):
    """Current runs plus leases left under the pre-move admission/runs tree."""
    for root in (managed / "runs", managed / "admission" / "runs"):
        if not root.is_dir():
            continue
        for path in sorted(root.iterdir()):
            if path.is_dir() and not path.is_symlink():
                yield path


def iter_upload_dirs(managed):
    root = Path(managed) / "uploads"
    if root.is_dir():
        for path in sorted(root.iterdir()):
            if path.is_dir() and not path.is_symlink():
                yield path


def iter_retained_dirs(managed):
    root = Path(managed) / "resident-results"
    if root.is_dir():
        for path in sorted(root.iterdir()):
            if path.is_dir() and not path.is_symlink():
                yield path


def _cordon_status(managed):
    marker = _read_cordon_marker()
    in_flight = []
    for path in (*iter_run_dirs(managed), *iter_upload_dirs(managed)):
        try:
            lease = _read_run_lease(path)
            if lease is _LEASE_ABSENT and (path / "upload-start.json").is_file():
                lease = read_json(path / "upload-start.json")
        except (OSError, ValueError):
            lease = _LEASE_CORRUPT
        if not isinstance(lease, dict):
            in_flight.append({"state": "UNREADABLE", "path": str(path)})
            continue
        state = lease.get("state") or "uploading"
        if state == "released":
            continue
        in_flight.append({
            key: lease[key]
            for key in ("lease_id", "request_id", "arm", "repo", "ticket")
            if key in lease
        } | {"state": state, "path": str(path)})
    in_flight.sort(key=lambda row: (
        str(row.get("repo") or ""), str(row.get("ticket") or ""),
        str(row.get("lease_id") or ""),
    ))
    return {
        "status": "cordoned" if marker is not None else "uncordoned",
        "cordoned": marker is not None,
        "reason": marker.get("reason") if marker is not None else None,
        "by": marker.get("by") if marker is not None else None,
        "at": marker.get("at") if marker is not None else None,
        "empty": not in_flight,
        "in_flight_count": len(in_flight),
        "in_flight": in_flight,
    }


def _run_is_managed(managed, run):
    if run.is_symlink() or not run.is_dir():
        return False
    try:
        parent = run.resolve().parent
    except OSError:
        return False
    for root in (managed / "runs", managed / "resident-results", managed / "admission" / "runs"):
        try:
            if parent == root.resolve():
                return True
        except OSError:
            continue
    return False


def _retained_run(managed, run):
    """Resolve a terminal resident body even during a legacy GC's unlink pass."""
    if run != managed / "runs" / run.name:
        return run
    retained = managed / "resident-results" / run.name
    if not _run_is_managed(managed, retained):
        return run
    try:
        snapshot = _read_run_lease(retained)
    except (OSError, ValueError):
        return run
    if (not isinstance(snapshot, dict) or snapshot.get("resident_submission") is not True
            or snapshot.get("state") != "released" or snapshot.get("run_directory") != str(run)):
        return run
    try:
        original = _read_run_lease(run)
    except (OSError, ValueError):
        return retained
    if original is _LEASE_ABSENT or original is _LEASE_CORRUPT:
        return retained
    return retained if isinstance(original, dict) and original.get("state") == "released" else run


def _token_index(lease):
    index = lease.get("token_index")
    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
        return None
    return index


def _resident_pre_admission(lease):
    return (lease.get("resident_submission") is True
            and lease.get("state") in {"queued", "submitting", "uploading"}
            and all(not lease.get(key) for key in (
                "slot", "launch_label", "launch_submitted", "launch_method",
                "process_group_id", "workload_pid", "command_started"))
            and lease.get("token_index") is None)


def _lease_has_admission(lease):
    """Whether this lease has ever acquired a seat or started a workload."""
    return (
        lease.get("state") in {"admitted", "running"}
        or _token_index(lease) is not None
        or bool(lease.get("slot"))
        or any(lease.get(key) for key in (
            "started_at", "command_started", "workload_pid", "workload_start",
            "launch_label", "launch_submitted", "launch_method",
            "process_group_id", "coalition_id", "members",
        ))
    )


def reserved_token_indexes(managed, *, token_pool_size):
    """Return reserved lease indexes, or an unknown-ownership reason."""
    if type(token_pool_size) is not int or token_pool_size <= 0:
        return None, 'invalid-token-pool-size'
    found = set()
    unresolved_runs = []
    for run in iter_run_dirs(managed):
        try:
            lease = _read_run_lease(run)
        except FileNotFoundError:
            # Normal GC may remove a run after enumeration.
            continue
        except (OSError, ValueError):
            unresolved_runs.append(run)
            continue
        if lease is _LEASE_ABSENT:
            continue
        if not isinstance(lease, dict):
            unresolved_runs.append(run)
            continue
        if lease.get("state") in {"queued", "released"} or _resident_pre_admission(lease):
            continue
        index = _token_index(lease)
        if index is not None:
            found.add(index)
        else:
            unresolved_runs.append(run)
    ownership_unknown = False
    if unresolved_runs:
        unresolved_ids = {run.name for run in unresolved_runs}
        marker_ids = set()
        unknown_slots = 0
        repos = managed / "repos"
        if repos.is_dir():
            for repo in repos.iterdir():
                if repo.is_symlink() or not repo.is_dir():
                    continue
                meta_root = repo / "slot-meta"
                if not meta_root.is_dir():
                    continue
                for marker in meta_root.glob("s-*.json"):
                    if marker.is_symlink():
                        continue
                    try:
                        state = read_json(marker)
                    except (OSError, ValueError):
                        continue
                    if (not isinstance(state, dict)
                            or state.get("state") != "leased"):
                        continue
                    lease_id = state.get("lease_id")
                    if lease_id not in unresolved_ids:
                        continue
                    marker_ids.add(lease_id)
                    index = _token_index(state)
                    if index is not None and index < token_pool_size:
                        found.add(index)
                    else:
                        unknown_slots += 1
        unknown_slots += len(unresolved_ids - marker_ids)
        if unknown_slots:
            ownership_unknown = True
            # Each unresolved lease accounts for one unknown token at most.
            for index in range(token_pool_size):
                if index not in found:
                    found.add(index)
                    unknown_slots -= 1
                    if unknown_slots == 0:
                        break
        # Keep a live holder's token reserved while its workload runs. The
        # workload does not inherit the holder's token-lock descriptor.
        for index in range(token_pool_size):
            token_lock = managed / 'admission' / 'tokens' / str(index)
            if token_lock.exists() and locked(token_lock):
                found.add(index)
    return found, ('unknown-token-ownership' if ownership_unknown else None)


def admission_queue_state(managed):
    """Return active repo seats and queued ticket caps from readable leases."""
    repo_seats = {}
    ticket_limits = {}
    exclusive_seats = 0
    for run in iter_run_dirs(managed):
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            continue
        if lease is _LEASE_ABSENT:
            continue
        if not isinstance(lease, dict):
            continue
        if lease.get('state') == 'released':
            continue
        repo = lease.get('repo')
        if isinstance(repo, str) and _token_index(lease) is not None:
            repo_seats[repo] = repo_seats.get(repo, 0) + 1
        if lease.get('exclusive_per_box') is True and _lease_has_admission(lease):
            exclusive_seats += 1
        ticket = lease.get('ticket')
        if lease.get('state') == 'queued' and type(ticket) is int:
            max_seats = lease.get('max_concurrent_seats')
            ticket_limits[ticket] = (
                (repo, max_seats, lease.get('exclusive_per_box') is True)
                if isinstance(repo, str) and type(max_seats) is int
                else None
            )
    return repo_seats, ticket_limits, exclusive_seats


def _submitted_ticket_runs(managed):
    """Map queued resident ticket numbers to their durable run directories."""
    found = {}
    for run in iter_run_dirs(managed):
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            continue
        if lease is _LEASE_ABSENT:
            continue
        if not isinstance(lease, dict):
            continue
        ticket = lease.get("ticket")
        if not _resident_pre_admission(lease) or type(ticket) is not int:
            continue
        found[ticket] = (run, lease)
    return found


def _lease_sidecar_state(managed, run_dir, lease_id):
    """Recover ownership fields from durable metadata when lease.json is bad."""
    recovered = {}
    identified = False
    for name in ("request.json", "upload-start.json"):
        try:
            sidecar = read_json(run_dir / name)
        except (OSError, ValueError):
            continue
        if not isinstance(sidecar, dict):
            continue
        for key in ("repo", "base_generation", "base_commit", "mint_base_commit",
                    "workload_commit", "slot", "slot_path", "rsync_upload"):
            if key in sidecar and key not in recovered:
                recovered[key] = sidecar[key]
        sidecar_repo = sidecar.get("repo")
        if isinstance(sidecar_repo, str):
            try:
                identified = safe_repo(sidecar_repo) == sidecar_repo
            except ValueError:
                return None
            if not identified:
                return None
        slot_value = sidecar.get("slot") or sidecar.get("slot_path")
        if isinstance(slot_value, str):
            slot_path = Path(slot_value)
            if not slot_path.is_absolute():
                slot_path = Path(managed) / slot_path
            try:
                relative = slot_path.resolve(strict=False).relative_to(
                    (Path(managed) / "repos").resolve(strict=False),
                )
            except (OSError, ValueError):
                relative = None
            if relative is not None and relative.parts:
                recovered.setdefault("repo", relative.parts[0])
                identified = True

    repos = Path(managed) / "repos"
    if repos.is_dir():
        for repo_root in repos.iterdir():
            if repo_root.is_symlink() or not repo_root.is_dir():
                continue
            meta_root = repo_root / "slot-meta"
            if not meta_root.is_dir():
                continue
            for marker in meta_root.glob("s-*.json"):
                if marker.is_symlink():
                    continue
                try:
                    marker_state = read_json(marker)
                except (OSError, ValueError):
                    continue
                if (not isinstance(marker_state, dict)
                        or marker_state.get("state") != "leased"
                        or marker_state.get("lease_id") != lease_id):
                    continue
                recovered.setdefault("repo", repo_root.name)
                for key in ("base_generation", "base_commit", "mint_base_commit",
                            "workload_commit", "generation", "slot", "slot_path"):
                    if key in marker_state and key not in recovered:
                        recovered[key] = marker_state[key]
                identified = True
    return recovered if identified else None


def _new_ticket_lease(
    managed, root, request, sequence, run, max_seats, checkout_basename, *,
    state="queued", resident_submission=False, measured_hostname=None,
    destination_address=None,
):
    lease = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": run.name,
        "lease_token": uuid.uuid4().hex,
        "box": request["box"],
        "managed_run_directory": str(managed),
        "run_directory": str(run),
        "state": state,
        "acquired_at": time.time(),
        "ticket": sequence,
        "request_id": request["request_id"],
        "arm": request["arm"],
        "repo": safe_repo(request.get("repo")),
        "max_concurrent_seats": max_seats,
        "exclusive_per_box": request.get("exclusive_per_box", False),
        "checkout_basename": checkout_basename,
        "result_tail_bytes": request.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES),
    }
    if measured_hostname is not None:
        lease["measured_hostname"] = measured_hostname
    if destination_address is not None:
        lease["destination_address"] = destination_address
    holder_cid = _coalition_id(os.getpid())
    holder_boot = _boot_session_id()
    if resident_submission:
        lease["resident_submission"] = True
        lease["queue_wait_seconds"] = request.get("queue_wait_seconds", SUBMITTED_TICKET_TTL_SECONDS)
        lease["ticket_awake_started"] = awake_monotonic()
        lease["ticket_boot_session"] = holder_boot
    if _positive_cid(holder_cid) and holder_boot:
        lease["holder_coalition_id"] = holder_cid
        lease["holder_coalition_boot_session"] = holder_boot
    write_json(run / "lease.json", lease)
    durable_lease = _fsync_file(run / "lease.json")
    if resident_submission and not durable_lease:
        raise ValueError("submitted ticket lease could not be made durable")
    if not resident_submission and not durable_lease:
        lease.pop("holder_coalition_id", None)
        lease.pop("holder_coalition_boot_session", None)
        write_json(run / "lease.json", lease)
    write_json(run / "owner.json", request["owner"])
    if resident_submission and not _fsync_file(run / "owner.json"):
        raise ValueError("submitted ticket owner could not be made durable")
    return lease


def _capacity_refusal_record(managed, request, reason):
    lease_id = uuid.uuid4().hex
    run = Path(managed) / "runs" / lease_id
    run.mkdir(mode=0o700)
    result = {
        "returncode": EXIT_CAPACITY,
        "timed_out": False,
        "status": "capacity-refused",
        "reason": reason,
        "command_started": False,
    }
    lease = {
        "schema": "goalflight.remote-ci.lease.v1",
        "lease_id": lease_id,
        "lease_token": uuid.uuid4().hex,
        "box": request.get("box"),
        "managed_run_directory": str(managed),
        "run_directory": str(run),
        "state": "released",
        "acquired_at": time.time(),
        "request_id": request.get("request_id"),
        "arm": request.get("arm"),
        "repo": safe_repo(request.get("repo")),
        "max_concurrent_seats": request.get("max_concurrent_seats"),
        "exclusive_per_box": request.get("exclusive_per_box", False),
        "checkout_basename": request.get("checkout_basename", ""),
        "result_tail_bytes": request.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES),
        "measured_hostname": socket.gethostname(),
        "destination_address": ssh_peer_address(),
        "release_reason": reason,
    }
    owner = request.get("owner")
    write_json(run / "owner.json", owner if isinstance(owner, dict) else {})
    write_json(run / "result.json", result)
    write_json(run / "lease.json", lease)
    response = record(run)
    response["result"] = result
    return response


def _slot_marker(slot):
    slot = Path(slot)
    if slot.parent.name != "seats":
        return None
    return slot.parent.parent / "slot-meta" / (slot.name + ".json")


def _slot_marker_to_free(lease):
    slot = lease.get("slot")
    if not slot:
        return None
    marker = _slot_marker(slot)
    if marker is None or not marker.is_file():
        return None
    try:
        current = read_json(marker)
    except (OSError, ValueError):
        return None
    # A successor may already hold this slot. Do not clear their lease.
    if current.get("lease_id") != lease.get("lease_id"):
        return None
    return marker


def _mark_released(managed, run, lease, reason, *, cwd_guard=None):
    """Prepare retained bodies, prove scratch removal, index, then publish."""
    lease = dict(lease)
    lease["release_reason"] = reason or lease.get("release_reason") or "completed"
    body_path = run
    if lease.get("resident_submission") is True:
        body_path = managed / "resident-results" / run.name
        body_path.mkdir(parents=True, exist_ok=True, mode=0o700)
        # A v4 GC may unlink the original run as soon as it is released.
        # Terminal captures share inodes, so that cannot remove retained data.
        for name in (
            "stdout", "stderr", "result.json", "command.json", "request.json",
            "pytest-results.xml", "pytest-report.jsonl",
        ):
            source, target = run / name, body_path / name
            if not source.exists():
                continue
            if target.exists():
                if source.samefile(target):
                    continue
                target.unlink()
            os.link(source, target)
        write_json(body_path / "owner.json", read_json(run / "owner.json"))
        write_json(body_path / "lease.json", {**lease, "state": "draining"})
        for path in body_path.iterdir():
            if not _fsync_file(path):
                raise ValueError("resident result body could not be made durable")
        if not _fsync_file(body_path):
            raise ValueError("resident result directory could not be made durable")
    needs_cwd_proof = _lease_has_admission(lease)
    cwd_guard = cwd_guard or _CwdSnapshotGuard()
    free_marker = _slot_marker_to_free(lease)
    free_marker_value = None
    if free_marker is not None:
        try:
            current_marker = read_json(free_marker)
        except (OSError, ValueError):
            current_marker = None
        if (isinstance(current_marker, dict)
                and current_marker.get("lease_id") == lease.get("lease_id")):
            free_marker_value = {**current_marker, "state": "free"}
        else:
            free_marker = None
    paths = [path for path in (run, lease.get("slot"), body_path) if path]
    lease_id = lease.get("lease_id")
    scratch = None
    if isinstance(lease_id, str) and lease_id:
        scratch = Path(managed) / "tmp" / lease_id
    lease["state"] = "released"
    staged = []
    try:
        if body_path != run:
            staged.append((
                _stage_json(body_path / "lease.json", lease),
                body_path / "lease.json",
            ))
        staged.append((_stage_json(run / "lease.json", lease), run / "lease.json"))
        if free_marker is not None:
            staged.append((_stage_json(free_marker, free_marker_value), free_marker))
        for temporary, _target in staged:
            if not _fsync_file(temporary):
                raise ValueError("release marker could not be made durable")
        # Scratch removal is a separate mutation: prove the run, seat, retained
        # body, and scratch clear immediately before deleting it.
        if not _remove_run_scratch(
                managed, lease_id, cwd_guard=cwd_guard, related_paths=paths,
                verify_cwd=needs_cwd_proof):
            return None
        if not _remove_job_source_ref(managed, lease):
            return None
        if scratch is not None and (scratch.exists() or scratch.is_symlink()):
            paths.append(scratch)
        lease["released_at"] = append_result(
            managed, lease, run, body_path=body_path,
        )
        release_lease_targets = {run / "lease.json"}
        if body_path != run:
            release_lease_targets.add(body_path / "lease.json")
        for temporary, target in staged:
            if target in release_lease_targets:
                temporary.write_text(json.dumps(lease))
                if not _fsync_file(temporary):
                    raise ValueError("release marker could not be made durable")
        # This census follows the durable row and is the last check before
        # publishing any released lease or free-slot marker.
        unused_source = run / "rsync-checkout"
        if needs_cwd_proof or unused_source.exists():
            intruders = cwd_guard.intruders(paths)
            if intruders is None or intruders:
                return None
        if unused_source.exists():
            _remove_setup_tree(unused_source, deadline=time.monotonic() + SETUP_TIMEOUT_SECONDS)
        for temporary, target in staged:
            _publish_staged_json(temporary, target)
        return lease
    finally:
        for temporary, _target in staged:
            with contextlib.suppress(OSError):
                temporary.unlink(missing_ok=True)


def _remove_run_scratch(
        managed, lease_id, *, cwd_guard=None, related_paths=(), verify_cwd=True):
    if not isinstance(lease_id, str) or not lease_id:
        return True
    scratch = Path(managed) / "tmp" / lease_id
    is_symlink = scratch.is_symlink()
    is_directory = not is_symlink and scratch.is_dir()
    if not is_symlink and not is_directory:
        return True
    if verify_cwd:
        cwd_guard = cwd_guard or _CwdSnapshotGuard()
        intruders = cwd_guard.intruders([*related_paths, scratch])
        if intruders is None or intruders:
            return False
    if is_symlink:
        scratch.unlink(missing_ok=True)
    elif is_directory:
        shutil.rmtree(scratch, ignore_errors=True)
    return True


def reclaim_dead_prestart(managed, cwd_guard=None):
    """Release admitted leases whose holders died before starting a workload.

    A running or draining lease is left to its holder or the reaper. Caller
    holds the admission lock.
    """
    released = []
    candidates = []
    for run in list(iter_run_dirs(managed)):
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            continue
        if lease is _LEASE_ABSENT:
            continue
        if not isinstance(lease, dict):
            continue
        if lease.get("state") != "admitted" or lease.get("workload_pid"):
            continue
        if locked(run / "holder.lock"):
            continue
        candidates.append((run, lease))
    cwd_guard = cwd_guard or _CwdSnapshotGuard(
        max_fresh_attempts=MAX_OWNERSHIP_CENSUS_ATTEMPTS_PER_PASS,
    )
    for run, lease in candidates:
        paths = [p for p in (run, lease.get("slot")) if p]
        intruders = cwd_guard.intruders(paths, candidate=True)
        if intruders is None or intruders:
            continue
        released_lease = _mark_released(
            managed, run, lease, lease.get("release_reason") or "dead-before-start",
            cwd_guard=cwd_guard,
        )
        if released_lease is not None:
            released.append(released_lease)
    return released


def _with_queue_lock(root, *, deadline=None):
    handle = (root / "queue.lock").open("a+")
    try:
        if deadline is None:
            fcntl.flock(handle, fcntl.LOCK_EX)
        else:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SetupDeadlineExceeded(
                        "remote setup deadline expired waiting for the admission queue lock")
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(min(0.05, remaining))
        return handle
    except BaseException:
        handle.close()
        raise


def _recorded_run_result(run, state):
    """Result body on disk, otherwise the pending result still in memory."""
    if run is not None:
        path = run / "result.json"
        if path.is_file():
            try:
                body = read_json(path)
            except (OSError, ValueError):
                body = None
            if isinstance(body, dict):
                return body
    if not isinstance(state, dict):
        return None
    pending = state.get("pending_result")
    return pending if isinstance(pending, dict) else None


def _command_has_started(run, state, result):
    if isinstance(state, dict) and state.get("command_started") is True:
        return True
    if isinstance(result, dict) and result.get("command_started") is True:
        return True
    if run is None:
        return False
    return (run / "command-started").is_file() or _gate_open(run)


def _never_started_setup_failure(run, state):
    """True when a recorded setup failure has no command to drain.

    The seat is released with that result. A command that started stays
    held until its run is proved finished.
    """
    if not isinstance(state, dict):
        return False
    if (state.get("workload_pid") or state.get("members")
            or state.get("coalition_id") or state.get("process_group_id")):
        return False
    if run is not None and _read_wrapper_identity(run) is not None:
        return False
    result = _recorded_run_result(run, state)
    if _command_has_started(run, state, result):
        return False
    return (isinstance(result, dict)
            and result.get("status") == "setup-failed"
            and result.get("command_started") is False)


def _release_never_started_setup(root, run, state, token, *, cwd_guard):
    """Release a setup-failed lease whose command never started.

    Returns None when this lease is not that case, so the caller keeps
    the prove-the-tree path. A refused census stays held and is retried.
    """
    managed = root.parent
    released_lease = None
    guard = _with_queue_lock(root)
    try:
        try:
            current = _read_run_lease(run)
        except (OSError, ValueError):
            return None
        if not isinstance(current, dict):
            return None
        if current.get("state") == "released":
            if token is not None:
                token.close()
            return {"status": "finished"}
        if isinstance(state, dict):
            if state.get("release_reason") and not current.get("release_reason"):
                current["release_reason"] = state["release_reason"]
            pending = state.get("pending_result")
            if isinstance(pending, dict) and not (run / "result.json").exists():
                probe = dict(current)
                probe["pending_result"] = pending
                if _never_started_setup_failure(run, probe):
                    write_json(run / "result.json", pending)
        if not _never_started_setup_failure(run, current):
            return None
        current["job_remove_pending"] = False
        reason = current.get("release_reason") or "setup-failed"
        released_lease = _mark_released(
            managed, run, current, reason, cwd_guard=cwd_guard,
        )
        if released_lease is None:
            return {"status": "unknown"}
    finally:
        guard.close()
    if token is not None:
        token.close()
    label = released_lease.get("launch_label") or ""
    if isinstance(label, str) and label:
        _remove_job(label)
    if not _release_bundle_basis_pin(managed, released_lease):
        _report_bundle_basis_pin_release_unknown(
            managed, released_lease, source="never-started-setup",
        )
    return {"status": "cleared", "killed": False}


def _kept_lease_signature(lease):
    return {
        "state": lease.get("state"),
        "identity_status": lease.get("identity_status"),
        "release_reason": lease.get("release_reason"),
        "job_remove_pending": lease.get("job_remove_pending") is True,
        "command_started": lease.get("command_started") is True,
        "workload_pid": lease.get("workload_pid"),
        "launch_label": lease.get("launch_label"),
        "blocking_pids": lease.get("_census_unknown_pids"),
    }


def _audit_kept_lease(managed, current, action, audit_fields):
    """Append a kept line. Deadline repeats of the same state do not."""
    if action in {"deadline", "workload-lost", "finalization-bound-exceeded"}:
        signature = _kept_lease_signature(current)
        marker = "deadline_kept" if action == "deadline" else "workload_lost_kept"
        if current.get(marker) == signature:
            current.pop("_census_unknown_pids", None)
            return
        current[marker] = signature
    event = {
        "action": action,
        "result": "kept",
        "lease_id": current.get("lease_id"),
        "at": time.time(),
    }
    event.update(audit_fields or {})
    blocking_pids = current.pop("_census_unknown_pids", None)
    if isinstance(blocking_pids, list):
        blocking_pids = sorted({
            pid for pid in blocking_pids
            if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
        })
        if blocking_pids:
            event["blocking_pids"] = blocking_pids
    audit(managed / "admission", event)


def _result_json_published(run):
    """True when result.json is on disk and names a terminal status."""
    if run is None:
        return False
    path = Path(run) / "result.json"
    if not path.is_file():
        return False
    try:
        body = read_json(path)
    except (OSError, ValueError, TypeError):
        return False
    status = body.get("status") if isinstance(body, dict) else None
    return isinstance(status, str) and bool(status)


def _finalization_blocks_release(run, state, managed, *, deadline=None, now=None):
    """Hold a finalizing lease until its result exists, or the deadline has
    passed and no same-uid process still carries the lease marker.
    """
    if not isinstance(state, dict) or state.get("phase") != "finalization":
        return False
    if _result_json_published(run):
        return False
    phase_deadline = state.get("phase_deadline_epoch")
    current = time.time() if now is None else now
    if (isinstance(phase_deadline, bool)
            or not isinstance(phase_deadline, (int, float))
            or current < phase_deadline):
        return True
    members = _lease_process_members(
        state.get("lease_id"), state=state, deadline=deadline,
    )
    if members is None:
        return True
    if members:
        _clear_workload_lost_since_if_alive(
            managed, run, state, deadline=deadline, observed_alive=True,
        )
        return True
    return False


def finish_dead_workload(root, run, state, action, *, audit_fields=None):
    """Drain, prove the tree dead, then release. Anything less stays held.

    A setup-failed result whose command never started is released with
    the result. There is no workload to drain.
    """
    managed = root.parent
    released_lease = None
    cwd_guard = _CwdSnapshotGuard()
    try:
        preview = _read_run_lease(run)
    except (OSError, ValueError):
        preview = state if isinstance(state, dict) else {}
    if not isinstance(preview, dict):
        return {"status": "unknown"}
    if isinstance(preview, dict) and _never_started_setup_failure(run, preview):
        outcome = _release_never_started_setup(
            root, run, preview, None, cwd_guard=cwd_guard,
        )
        if outcome is not None:
            if outcome.get("status") == "cleared":
                event = {
                    "action": action,
                    "result": "cleared",
                    "lease_id": preview.get("lease_id"),
                    "workload_pid": preview.get("workload_pid"),
                    "at": time.time(),
                }
                event.update(audit_fields or {})
                audit(managed / "admission", event)
            return outcome
    guard = _with_queue_lock(root)
    try:
        lease = _read_run_lease(run)
        if not isinstance(lease, dict):
            return {"status": "unknown"}
        if lease.get("state") == "released":
            return {"status": "finished"}
        lease["state"] = "draining"
        write_json(run / "lease.json", lease)
    finally:
        guard.close()
    if _finalization_blocks_release(run, lease, managed):
        guard = _with_queue_lock(root)
        try:
            current = _read_run_lease(run)
            if not isinstance(current, dict):
                return {"status": "unknown"}
            if current.get("state") == "released":
                return {"status": "finished"}
            current["state"] = "draining"
            blocking_pids = lease.get("_census_unknown_pids")
            if isinstance(blocking_pids, list):
                current["_census_unknown_pids"] = blocking_pids
            _audit_kept_lease(managed, current, action, audit_fields)
            write_json(run / "lease.json", current)
            return {"status": "unknown"}
        finally:
            guard.close()
    if (lease.get("phase") == "finalization"
            and not _result_json_published(run)):
        _publish_finalization_bound_result(run, lease, workload_gone=True)
    has_launch_identity = any(lease.get(key) for key in (
        "workload_pid", "launch_label", "process_group_id", "members",
    )) or _private_coalition(lease, run) is not None
    launch_pending = (lease.get("launch_submitted")
                      or lease.get("launch_method") == "process-group"
                      or _gate_open(run))
    cleared = (
        clear_tree(managed, lease, run, cwd_guard=cwd_guard)
        if has_launch_identity else not launch_pending
    )
    guard = _with_queue_lock(root)
    try:
        current = _read_run_lease(run)
        if not isinstance(current, dict):
            return {"status": "unknown"}
        if current.get("state") == "released":
            return {"status": "finished"}
        if not cleared:
            current["state"] = "draining"
            blocking_pids = lease.get("_census_unknown_pids")
            if isinstance(blocking_pids, list):
                current["_census_unknown_pids"] = blocking_pids
            _audit_kept_lease(managed, current, action, audit_fields)
            write_json(run / "lease.json", current)
            return {"status": "unknown"}
        if action == "deadline" and not (run / "result.json").exists():
            pending = current.get("pending_result")
            # A captured exit, including 0, is not this outcome. No captured
            # exit must not leave the watcher with no result at all.
            if not isinstance(pending, dict) or not pending.get("status"):
                started_at = current.get("started_at")
                wall_seconds = (
                    max(0.0, time.time() - started_at)
                    if isinstance(started_at, (int, float))
                    and not isinstance(started_at, bool) else None
                )
                cpu_seconds = current.get("cpu_seconds")
                deadline_kind = current.get("deadline_kind")
                if deadline_kind not in {"cpu", "wall", "no-progress"}:
                    deadline_kind = "unknown"
                current["pending_result"] = {
                    "returncode": EXIT_DEADLINE, "timed_out": True,
                    "status": "killed-by-deadline",
                    "deadline_kind": deadline_kind,
                    "wall_seconds": wall_seconds,
                    "cpu_seconds": cpu_seconds,
                    "cpu_accounting_fallback": current.get("cpu_accounting_fallback", False),
                    "cpu_accounting": current.get("cpu_accounting", "unknown"),
                    "last_progress": current.get("last_progress", 0),
                }
        _publish_pending(run, current)
        pending = current.get("pending_result")
        if current.get("identity_status") == "previous-boot":
            reason = "previous-boot"
        elif isinstance(pending, dict) and pending.get("status"):
            reason = pending["status"]
        elif action == "deadline":
            reason = "deadline"
        elif action == "operator-clear":
            reason = "operator-clear"
        else:
            reason = current.get("release_reason") or "completed"
        released_lease = _mark_released(
            managed, run, current, reason, cwd_guard=cwd_guard,
        )
        if released_lease is None:
            current["state"] = "draining"
            _audit_kept_lease(managed, current, action, audit_fields)
            write_json(run / "lease.json", current)
            return {"status": "unknown"}
        event = {"action": action, "result": "cleared",
                 "lease_id": current.get("lease_id"),
                 "workload_pid": current.get("workload_pid"),
                 "at": time.time()}
        event.update(audit_fields or {})
        audit(managed / "admission", event)
    finally:
        guard.close()
    if released_lease is not None and not _release_bundle_basis_pin(managed, released_lease):
        # The lease is already released; a leftover pin holds no seat and a
        # later GC can sweep it. Record unknown while keeping cancellation clear.
        _report_bundle_basis_pin_release_unknown(
            managed, released_lease, source="finish-dead-workload",
        )
    return {"status": "cancelled" if action == "deadline" else "cleared", "killed": True}


def _workload_identity_is_gone(run, state, *, jobs_cache=None, deadline=None):
    """Prove the started workload's process group or legacy coalition is gone."""
    if state.get("launch_method") == "process-group":
        return _process_group_is_gone(run, state, deadline=deadline)
    identity = _read_wrapper_identity(run)
    if not isinstance(identity, dict):
        return False
    pid, started = identity["pid"], identity["start"]
    cid = identity.get("coalition_id")
    boot = identity.get("boot_session")
    lease_boot = state.get("coalition_boot_session")
    if (not _positive_cid(cid) or state.get("coalition_id") != cid
            or lease_boot not in (None, boot)):
        return False
    current_boot = _boot_session_id()
    if boot != current_boot:
        if deadline is not None:
            return False
        return _previous_boot_job_absent(state, run, jobs_cache=jobs_cache)
    if lease_boot != boot:
        return False
    try:
        recorded_pid = int(state.get("workload_pid"))
    except (TypeError, ValueError):
        return False
    if recorded_pid != pid:
        return False
    if _as_start(state.get("workload_start")) != started:
        return False

    members = state.get("members", [])
    if not isinstance(members, list):
        return False
    recorded = {pid: started}
    for member in members:
        if not isinstance(member, dict):
            return False
        member_pid = member.get("pid")
        member_start = _as_start(member.get("start"))
        if (isinstance(member_pid, bool) or not isinstance(member_pid, int)
                or member_pid <= 1 or member_start is None):
            return False
        prior = recorded.get(member_pid)
        if prior is not None and prior != member_start:
            return False
        recorded[member_pid] = member_start

    # A different live process reusing any recorded pid is not a safe release.
    # Check both the persisted start token and whole coalition; this path only
    # observes process state and never signals a workload member.
    for member_pid, member_start in recorded.items():
        if (_pid_exists(member_pid) is not False
                or _verify_incarnation(member_pid, member_start) is not False
                or _pid_exists(member_pid) is not False):
            return False
    members = _coalition_members(cid)
    if members is not None:
        _store_members(run, state, dict(members))
    return members == []


def _workload_identity_is_alive(run, state, *, deadline=None):
    """Return true only when a recorded workload incarnation is observed alive."""
    if state.get("launch_method") == "process-group":
        for pid, started in _member_map(state).items():
            if _recorded_leader_disposition(pid, started) == "same":
                return True
        members = _lease_process_members(
            state.get("lease_id"), state=state, deadline=deadline,
        )
        return members is not None and bool(members)

    identity = _read_wrapper_identity(run)
    if not isinstance(identity, dict):
        return False
    pid, started = identity["pid"], identity["start"]
    cid, boot = identity.get("coalition_id"), identity.get("boot_session")
    try:
        recorded_pid = int(state.get("workload_pid"))
    except (TypeError, ValueError):
        return False
    if (not _positive_cid(cid) or state.get("coalition_id") != cid
            or state.get("coalition_boot_session") != boot
            or boot != _boot_session_id() or recorded_pid != pid
            or _as_start(state.get("workload_start")) != started):
        return False
    members = _coalition_members(cid)
    return members is not None and bool(members)


def _clear_workload_lost_since_if_alive(
        managed, run, observed_lease, *, deadline=None, observed_alive=False):
    """Reset the dead-workload settle window after a positive live observation."""
    root = Path(managed) / "admission"
    with _with_queue_lock(root, deadline=deadline):
        current = _read_run_lease(run)
        if (not isinstance(current, dict)
                or current.get("state") not in {"running", "draining"}
                or current.get("lease_id") != observed_lease.get("lease_id")
                or current.get("lease_token") != observed_lease.get("lease_token")
                or (run / "result.json").exists()
                or not _command_has_started(run, current, None)
                or "workload_lost_since" not in current
                or (not observed_alive and not _workload_identity_is_alive(
                    run, current, deadline=deadline,
                ))):
            return False
        current.pop("workload_lost_since", None)
        write_json(run / "lease.json", current)
        return True


def _reap_unstarted_process_group(managed, run, lease, *, deadline=None):
    """Release a holder-dead process-group launch that never opened its gate."""
    if (lease.get("launch_method") != "process-group"
            or _command_has_started(run, lease, _recorded_run_result(run, lease))
            or _gate_open(run)):
        return False
    try:
        existing_result = read_json(run / "result.json")
    except FileNotFoundError:
        existing_result = None
    except (OSError, ValueError):
        return False
    if (existing_result is not None
            and (not isinstance(existing_result, dict)
                 or existing_result.get("status") != "setup-failed"
                 or existing_result.get("command_started") is not False)):
        return False
    if not clear_tree(managed, lease, run, deadline=deadline):
        return False
    root = Path(managed) / "admission"
    try:
        guard = _with_queue_lock(root, deadline=deadline)
    except SetupDeadlineExceeded:
        return False
    released_lease = None
    try:
        current = _read_run_lease(run)
        if (not isinstance(current, dict)
                or current.get("state") not in {"running", "draining"}
                or locked(run / "holder.lock")
                or current.get("launch_method") != "process-group"
                or _command_has_started(run, current, _recorded_run_result(run, current))
                or _gate_open(run)):
            return False
        try:
            current_result = read_json(run / "result.json")
        except FileNotFoundError:
            current_result = None
        except (OSError, ValueError):
            return False
        if (current_result is not None
                and (not isinstance(current_result, dict)
                     or current_result.get("status") != "setup-failed"
                     or current_result.get("command_started") is not False)):
            return False
        pending = current_result or {
            "returncode": 2,
            "timed_out": False,
            "status": "setup-failed",
            "command_started": False,
            "error": "holder exited before the workload command started",
        }
        current["pending_result"] = pending
        current["release_reason"] = current.get("release_reason") or "launch-interrupted"
        current["state"] = "draining"
        if current_result is None:
            write_json(run / "result.json", pending)
        write_json(run / "lease.json", current)
        released_lease = _mark_released(
            managed, run, current, current["release_reason"],
            cwd_guard=_CwdSnapshotGuard(deadline=deadline),
        )
        if released_lease is None:
            current["state"] = "draining"
            write_json(run / "lease.json", current)
            return False
    except (OSError, ValueError, TypeError):
        return False
    finally:
        guard.close()
    if released_lease is not None:
        _release_bundle_basis_pin(managed, released_lease, deadline=deadline)
        return True
    return False


def _record_workload_lost_harvest(root, run):
    """Remember that status returned a result the reaper will release."""
    guard = _with_queue_lock(root)
    try:
        lease = _read_run_lease(run)
        if not isinstance(lease, dict):
            return False
        result = read_json(run / "result.json")
        harvested_at = lease.get("workload_lost_harvested_at")
        recovered = lease.get("release_reason") == "workload-lost"
        lost_result = (
            result.get("status") == "workload-lost"
            and isinstance(result.get("workload_lost_at"), (int, float))
            and not isinstance(result.get("workload_lost_at"), bool)
        ) if isinstance(result, dict) else False
        bounded_result = (
            lease.get("finalization_bound_exceeded") is True
            and isinstance(result, dict)
            and result.get("finalization_bound_exceeded") is True
        )
        if (lease.get("state") == "released"
                or not isinstance(result, dict)
                or not (recovered or lost_result or bounded_result)
                or (isinstance(harvested_at, (int, float))
                    and not isinstance(harvested_at, bool))):
            return False
        lease["workload_lost_harvested_at"] = time.time()
        write_json(run / "lease.json", lease)
        return True
    except (OSError, ValueError):
        return False
    finally:
        guard.close()


def reap_workload_lost(managed, *, now=None, deadline=None, run_limit=None,
                       target_run=None):
    """Recover a result for a dead started workload, then reap it."""
    managed = Path(managed)
    root = managed / "admission"
    now = time.time() if now is None else now
    jobs_cache = {"loaded": False, "jobs": None}
    events = []
    visited = 0
    runs = (Path(target_run),) if target_run is not None else iter_run_dirs(managed)
    if target_run is not None:
        target = runs[0]
        if not _run_is_managed(managed, target):
            return events
        try:
            target_root = target.resolve().parent
            active_roots = {
                (managed / name).resolve()
                for name in ("runs", "admission/runs")
            }
        except OSError:
            return events
        # Retained resident bodies are terminal snapshots and intentionally
        # have no holder lock. The reaper's lock probes create missing files.
        if target_root not in active_roots:
            return events
    for run in runs:
        if ((deadline is not None and time.monotonic() >= deadline)
                or (run_limit is not None and visited >= run_limit)):
            break
        visited += 1
        command_guard = try_lock(run / "command.lock")
        if command_guard is None:
            continue
        try:
            if locked(run / "holder.lock"):
                continue
            try:
                lease = _read_run_lease(run)
            except (OSError, ValueError):
                continue
            if not isinstance(lease, dict):
                continue
            if lease.get("state") not in {"running", "draining"}:
                continue
            if (deadline is not None
                    and lease.get("launch_method") != "process-group"):
                # Headless request-time passes are strictly bounded and do
                # not enter the legacy launchd/coalition compatibility path.
                continue

            result_path = run / "result.json"
            if (lease.get("launch_method") == "process-group"
                    and not _command_has_started(
                        run, lease, _recorded_run_result(run, lease))):
                if _reap_unstarted_process_group(
                        managed, run, lease, deadline=deadline):
                    events.append((lease.get("ticket"), "launch-interrupted-released"))
                continue
            if _finalization_blocks_release(
                    run, lease, managed, deadline=deadline, now=now):
                continue
            if result_path.is_file():
                try:
                    result = read_json(result_path)
                except (OSError, ValueError):
                    continue
                lost_result = (
                    isinstance(result, dict)
                    and result.get("status") == "workload-lost"
                    and isinstance(result.get("workload_lost_at"), (int, float))
                    and not isinstance(result.get("workload_lost_at"), bool)
                )
                recovered_result = lease.get("release_reason") == "workload-lost"
                bounded_result = (
                    lease.get("finalization_bound_exceeded") is True
                    and isinstance(result, dict)
                    and result.get("finalization_bound_exceeded") is True
                )
                if not (lost_result or recovered_result or bounded_result):
                    if (lease.get("state") != "draining"
                            or lease.get("phase") != "finalization"
                            or not (run / "exit.json").is_file()
                            or not isinstance(result, dict)
                            or not isinstance(result.get("status"), str)
                            or not result.get("status")
                            or not _workload_identity_is_gone(
                                run, lease, jobs_cache=jobs_cache, deadline=deadline)):
                        continue
                    released_lease = None
                    with _with_queue_lock(root, deadline=deadline):
                        current = _read_run_lease(run)
                        if not isinstance(current, dict):
                            continue
                        try:
                            current_result = read_json(result_path)
                        except (OSError, ValueError):
                            continue
                        if (current.get("state") not in {"running", "draining"}
                                or locked(run / "holder.lock")
                                or current_result != result
                                or not isinstance(current_result, dict)
                                or not isinstance(current_result.get("status"), str)
                                or not current_result.get("status")
                                or not _workload_identity_is_gone(
                                    run, current, deadline=deadline)):
                            continue
                        current["state"] = "draining"
                        write_json(run / "lease.json", current)
                        reason = (
                            current.get("release_reason")
                            or current_result.get("status")
                            or "completed"
                        )
                        released_lease = _mark_released(
                            managed, run, current, reason,
                            cwd_guard=_CwdSnapshotGuard(deadline=deadline),
                        )
                        if released_lease is None:
                            current["state"] = "draining"
                            _audit_kept_lease(
                                managed, current, "terminal-result", None,
                            )
                            write_json(run / "lease.json", current)
                            continue
                        audit(managed / "admission", {
                            "action": "terminal-result",
                            "result": "cleared",
                            "lease_id": current.get("lease_id"),
                            "workload_pid": current.get("workload_pid"),
                            "at": time.time(),
                        })
                    if released_lease is not None:
                        if not _release_bundle_basis_pin(
                                managed, released_lease, deadline=deadline):
                            _report_bundle_basis_pin_release_unknown(
                                managed, released_lease,
                                source="terminal-result-reaper",
                            )
                        events.append((current.get("ticket"), "terminal-result-released"))
                    continue
                if not isinstance(result, dict) or not (
                        lost_result or recovered_result or bounded_result):
                    continue
                lost_at = (
                    result.get("workload_lost_at")
                    if lost_result else (
                        lease.get("phase_deadline_epoch")
                        if bounded_result else lease.get("workload_lost_since")
                    )
                )
                if (isinstance(lost_at, bool) or not isinstance(lost_at, (int, float))):
                    continue
                harvested_at = lease.get("workload_lost_harvested_at")
                harvested = (isinstance(harvested_at, (int, float))
                             and not isinstance(harvested_at, bool))
                harvest_deadline = max(lost_at, harvested_at if harvested else lost_at)
                if now < harvest_deadline + WORKLOAD_LOST_HARVEST_GRACE_SECONDS:
                    continue
                last_attempt = lease.get("workload_lost_release_attempt_at")
                if (isinstance(last_attempt, (int, float))
                        and not isinstance(last_attempt, bool)
                        and now < last_attempt + WORKLOAD_LOST_RELEASE_RETRY_SECONDS):
                    continue
                if not _workload_identity_is_gone(
                        run, lease, jobs_cache=jobs_cache, deadline=deadline):
                    continue
                released_lease = None
                with _with_queue_lock(root, deadline=deadline):
                    current = _read_run_lease(run)
                    if not isinstance(current, dict):
                        continue
                    try:
                        current_result = read_json(run / "result.json")
                    except (OSError, ValueError):
                        continue
                    current_lost_result = (
                        isinstance(current_result, dict)
                        and current_result.get("status") == "workload-lost"
                        and isinstance(current_result.get("workload_lost_at"), (int, float))
                        and not isinstance(current_result.get("workload_lost_at"), bool)
                    )
                    current_recovered_result = current.get("release_reason") == "workload-lost"
                    current_bounded_result = (
                        current.get("finalization_bound_exceeded") is True
                        and isinstance(current_result, dict)
                        and current_result.get("finalization_bound_exceeded") is True
                    )
                    current_lost_at = (
                        current_result.get("workload_lost_at")
                        if current_lost_result else (
                            current.get("phase_deadline_epoch")
                            if current_bounded_result
                            else current.get("workload_lost_since")
                        )
                    ) if isinstance(current_result, dict) else None
                    current_harvested_at = current.get("workload_lost_harvested_at")
                    has_current_harvest = (
                        isinstance(current_harvested_at, (int, float))
                        and not isinstance(current_harvested_at, bool)
                    )
                    current_release_after = None
                    if (isinstance(current_lost_at, (int, float))
                            and not isinstance(current_lost_at, bool)):
                        current_release_after = max(
                            current_lost_at,
                            current_harvested_at if has_current_harvest else current_lost_at,
                        ) + WORKLOAD_LOST_HARVEST_GRACE_SECONDS
                    current_attempt = current.get("workload_lost_release_attempt_at")
                    if (current.get("state") not in {"running", "draining"}
                            or locked(run / "holder.lock")
                            or not isinstance(current_result, dict)
                            or not (current_lost_result or current_recovered_result
                                    or current_bounded_result)
                            or current_release_after is None
                            or now < current_release_after
                            or (isinstance(current_attempt, (int, float))
                                and not isinstance(current_attempt, bool)
                                and now < current_attempt + WORKLOAD_LOST_RELEASE_RETRY_SECONDS)
                            or not _workload_identity_is_gone(
                                run, current, deadline=deadline)):
                        continue
                    current["workload_lost_release_attempt_at"] = now
                    write_json(run / "lease.json", current)
                    released_lease = _mark_released(
                        managed, run, current,
                        (current.get("release_reason") or "finalization-bound-exceeded")
                        if current_bounded_result else "workload-lost",
                        cwd_guard=_CwdSnapshotGuard(deadline=deadline),
                    )
                    if released_lease is None:
                        current = _read_run_lease(run)
                        if not isinstance(current, dict):
                            continue
                        current["state"] = "draining"
                        _audit_kept_lease(
                            managed, current,
                            "finalization-bound-exceeded" if current_bounded_result
                            else "workload-lost",
                            None,
                        )
                        write_json(run / "lease.json", current)
                        continue
                    audit(managed / "admission", {
                        "action": "finalization-bound-exceeded"
                        if current_bounded_result else "workload-lost",
                        "result": "cleared",
                        "lease_id": current.get("lease_id"),
                        "workload_pid": current.get("workload_pid"),
                        "at": time.time(),
                    })
                if released_lease is not None:
                    if not _release_bundle_basis_pin(
                            managed, released_lease, deadline=deadline):
                        _report_bundle_basis_pin_release_unknown(
                            managed, released_lease,
                            source=("finalization-bound-reaper" if current_bounded_result
                                    else "workload-lost-reaper"),
                        )
                    events.append((
                        current.get("ticket"),
                        "finalization-bound-exceeded-released" if current_bounded_result
                        else "workload-lost-released",
                    ))
                continue

            if not _command_has_started(run, lease, None):
                continue
            if not _workload_identity_is_gone(
                    run, lease, jobs_cache=jobs_cache, deadline=deadline):
                if "workload_lost_since" in lease:
                    _clear_workload_lost_since_if_alive(
                        managed, run, lease, deadline=deadline,
                    )
                continue
            with _with_queue_lock(root, deadline=deadline):
                current = _read_run_lease(run)
                if not isinstance(current, dict):
                    continue
                if (current.get("state") not in {"running", "draining"}
                        or locked(run / "holder.lock")
                        or (run / "result.json").exists()
                        or not _command_has_started(run, current, None)):
                    continue
                if not _workload_identity_is_gone(
                        run, current, deadline=deadline):
                    if ("workload_lost_since" in current
                            and _workload_identity_is_alive(
                                run, current, deadline=deadline)):
                        current.pop("workload_lost_since", None)
                        write_json(run / "lease.json", current)
                    continue
                lost_since = current.get("workload_lost_since")
                if (isinstance(lost_since, bool)
                        or not isinstance(lost_since, (int, float))
                        or lost_since > now):
                    lost_since = now
                    current["workload_lost_since"] = lost_since
                    current["state"] = "draining"
                    write_json(run / "lease.json", current)
                    if now < lost_since + WORKLOAD_LOST_RESULT_GRACE_SECONDS:
                        events.append((current.get("ticket"), "workload-lost-grace"))
                        continue
                if now < lost_since + WORKLOAD_LOST_RESULT_GRACE_SECONDS:
                    continue
                if (run / "result.json").exists():
                    continue
                captured = current.get("pending_result")
                if not isinstance(captured, dict) or not captured.get("status"):
                    if (current.get("exit_known") is True
                            and isinstance(current.get("exit_code"), int)
                            and not isinstance(current.get("exit_code"), bool)):
                        captured = _terminal_result(current)
                    exit_path = run / "exit.json"
                    if not isinstance(captured, dict) and exit_path.is_file():
                        try:
                            exit_record = read_json(exit_path)
                        except (OSError, ValueError, TypeError):
                            exit_record = None
                        try:
                            prior_pid = current.get("first_workload_pid")
                            expected_pid = int(prior_pid or current.get("workload_pid"))
                        except (TypeError, ValueError):
                            expected_pid = None
                        code = (
                            exit_record.get("returncode")
                            if isinstance(exit_record, dict) else None
                        )
                        if (isinstance(exit_record, dict)
                                and expected_pid is not None
                                and exit_record.get("pid") == expected_pid
                                and isinstance(code, int) and not isinstance(code, bool)):
                            current["exit_code"] = code
                            current["exit_known"] = True
                            captured = _terminal_result(current)
                current.update(state="draining", release_reason="workload-lost")
                current["workload_lost_since"] = now
                if isinstance(captured, dict) and captured.get("status"):
                    current["pending_result"] = captured
                    write_json(run / "lease.json", current)
                    write_json(run / "result.json", captured)
                    events.append((current.get("ticket"), "workload-result-recovered"))
                else:
                    write_json(run / "lease.json", current)
                    write_json(run / "result.json", {
                        "returncode": 2,
                        "timed_out": False,
                        "status": "workload-lost",
                        "command_started": True,
                        "exit_known": False,
                        "error": "remote workload exited without publishing a result",
                        "workload_lost_at": now,
                    })
                    events.append((current.get("ticket"), "workload-lost-result"))
        except SetupDeadlineExceeded:
            break
        finally:
            command_guard.close()
    return events


def lease_slot(managed, repo, count, state, *, token_index, cwd_guard=None):
    """Reuse s-01..s-N. Never create s-(N+1). An unresolved lease stays reserved."""
    repo_root = managed / "repos" / repo
    seats_root = repo_root / "seats"
    meta_root = repo_root / "slot-meta"
    if repo_root.is_symlink() or seats_root.is_symlink() or meta_root.is_symlink():
        return None, None
    seats_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    meta_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    cwd_guard = cwd_guard or _CwdSnapshotGuard()
    for index in range(count):
        name = f"s-{index + 1:02d}"
        slot = seats_root / name
        if slot.is_symlink():
            continue
        slot.mkdir(parents=True, exist_ok=True, mode=0o700)
        lock = try_lock(meta_root / (name + ".lock"))
        if lock is None:
            continue
        marker = meta_root / (name + ".json")
        current = {}
        if marker.exists():
            try:
                current = read_json(marker)
            except (OSError, ValueError):
                lock.close()
                continue
            if current.get("state") != "free":
                reusable = False
                run_dir = current.get("run_dir")
                if run_dir:
                    try:
                        previous = _read_run_lease(Path(run_dir))
                        reusable = (isinstance(previous, dict)
                                    and previous.get("state") == "released")
                    except (OSError, ValueError):
                        reusable = False
                if not reusable:
                    lock.close()
                    continue
        intruders = cwd_guard.intruders([slot], candidate=True)
        if intruders is None or intruders:
            lock.close()
            continue
        marker_value = {
            "mint_base_commit": current.get("mint_base_commit"),
            "mint_base_format": current.get("mint_base_format"),
            "seat_minted_at": current.get("seat_minted_at"),
            "checkout_basename": str(state.get("checkout_basename") or ""),
            "state": "leased",
            "lease_id": state.get("lease_id"),
            "token_index": token_index,
            "pid": (state.get("remote_run") or {}).get("pid"),
            "start_token": (state.get("remote_run") or {}).get("start_token"),
            "run_dir": (state.get("remote_run") or {}).get("run_dir"),
        }
        temporary = _stage_json(marker, marker_value)
        try:
            if not _fsync_file(temporary):
                lock.close()
                continue
            # The pass snapshot only filters candidates. Stage and fsync the
            # marker first, then revalidate immediately before publishing it.
            intruders = cwd_guard.intruders([slot])
            if intruders is None or intruders:
                lock.close()
                continue
            _publish_staged_json(temporary, marker)
            return slot, lock
        finally:
            with contextlib.suppress(OSError):
                temporary.unlink(missing_ok=True)
    return None, None


class SetupFailure(RuntimeError):
    failure_type = "setup-failed"


class SetupDeadlineExceeded(SetupFailure):
    failure_type = "setup-timeout"


def _check_setup_deadline(run, deadline):
    if run is not None and (Path(run) / 'release.json').exists():
        raise RuntimeError('setup cancelled')
    if deadline is not None and time.monotonic() >= deadline:
        raise SetupDeadlineExceeded('remote setup deadline expired')


def _remove_setup_tree(path, *, run=None, deadline=None):
    """Remove a setup tree while checking the shared budget between entries."""
    path = Path(path)
    _check_setup_deadline(run, deadline)
    if path.is_symlink() or not path.is_dir():
        path.unlink(missing_ok=True)
        return
    pending = [(path, False)]
    while pending:
        current, remove_directory = pending.pop()
        _check_setup_deadline(run, deadline)
        if remove_directory:
            current.rmdir()
            continue
        if current.is_symlink() or not current.is_dir():
            current.unlink(missing_ok=True)
            continue
        pending.append((current, True))
        directories = []
        with os.scandir(current) as entries:
            for entry in entries:
                _check_setup_deadline(run, deadline)
                child = Path(entry.path)
                if entry.is_dir(follow_symlinks=False):
                    directories.append(child)
                else:
                    child.unlink(missing_ok=True)
        pending.extend((directory, False) for directory in directories)


def _setup_process_group_exists(process):
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _stop_setup_process_group(process):
    if _setup_process_group_exists(process):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=1)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
    if process.poll() is None:
        process.wait()
    reap_after = time.monotonic() + 1
    while _setup_process_group_exists(process) and time.monotonic() < reap_after:
        time.sleep(0.01)
    if _setup_process_group_exists(process):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
    # Keep the pool lock until every gc descendant has exited and been reaped
    # by its parent. SIGKILL is asynchronous, so wait for the group to vanish.
    while _setup_process_group_exists(process):
        time.sleep(0.01)


def _run_setup(argv, *, cwd=None, env=None, run=None, deadline=None, pass_fds=(),
               reap_process_group=False, text_output=True, stdin=subprocess.DEVNULL):
    """Run one bounded provisioning command, interruptible by a release."""
    if deadline is None:
        deadline = time.monotonic() + 30
    if run is not None and (run / 'release.json').exists():
        raise RuntimeError('setup cancelled')
    remaining = (deadline - time.monotonic()) if deadline is not None else 30
    if remaining <= 0:
        raise SetupDeadlineExceeded('remote setup deadline expired')
    process_options = {}
    if text_output:
        process_options.update(text=True, encoding='utf-8', errors='replace')
    process = subprocess.Popen(
        list(argv), cwd=str(cwd) if cwd else None,
        env=dict(env) if env is not None else None,
        stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        start_new_session=True, **process_options,
        pass_fds=tuple(pass_fds),
    )
    while True:
        if run is not None and (run / 'release.json').exists():
            reason = RuntimeError('setup cancelled')
        elif time.monotonic() >= deadline:
            reason = SetupDeadlineExceeded('remote setup deadline expired')
        else:
            reason = None
        if reason is not None:
            if reap_process_group:
                _stop_setup_process_group(process)
            elif process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        process.wait(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
            raise reason
        try:
            stdout, stderr = process.communicate(timeout=min(0.1, deadline - time.monotonic()))
            if reap_process_group:
                _stop_setup_process_group(process)
            return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)
        except subprocess.TimeoutExpired:
            continue


def _minimal_environment():
    allowed = {"PATH", "HOME", "TMPDIR", "USER", "SHELL", "LANG"}
    return {
        name: value for name, value in os.environ.items()
        if name in allowed or name.startswith("LC_")
    }


def _venv_setup_environment(env=None):
    """Drop Python startup overrides from cached and private venv setup."""
    values = dict(_minimal_environment() if env is None else env)
    for name in tuple(values):
        if name.startswith("PYTHON"):
            values.pop(name, None)
    values.pop("VIRTUAL_ENV", None)
    values.pop("GOALFLIGHT_REMOTE_CI_VENV_PATH", None)
    return values


class SeatSetupFailure(SetupFailure):
    failure_type = "seat-clone-failed"


class BaseOverlayFailure(SetupFailure):
    failure_type = "base-overlay-failed"


class ProfileProbeFailure(SetupFailure):
    failure_type = "profile-probe-failed"

def _clean_git_environment(env=None):
    values = dict(os.environ if env is None else env)
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR",
                 "GIT_NAMESPACE"):
        values.pop(name, None)
    return values


@contextlib.contextmanager
def _repo_pool_lock(managed, repo, *, run=None, deadline=None):
    repos_root = Path(managed) / "repos"
    repo_root = repos_root / safe_repo(repo)
    if repos_root.is_symlink() or repo_root.is_symlink():
        raise ValueError("managed repository path must not be a symlink")
    repo_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_path = repo_root / "pool.lock"
    if lock_path.is_symlink():
        raise ValueError("managed repository lock must not be a symlink")
    lock = lock_path.open("a+")
    try:
        if deadline is None:
            fcntl.flock(lock, fcntl.LOCK_EX)
        else:
            while True:
                _check_setup_deadline(run, deadline)
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise SetupDeadlineExceeded(
                            'remote setup deadline expired waiting for the repo pool lock')
                    time.sleep(min(0.05, remaining))
        yield repo_root, lock.fileno()
    finally:
        lock.close()


def _pool_git(mirror, args, *, env=None, run=None, deadline=None, lock_fd=None,
              reap_process_group=False, text_output=True):
    reap_kwargs = {"reap_process_group": True} if reap_process_group else {}
    return _run_setup(
        ["git", "--git-dir", str(mirror), *args],
        env=_clean_git_environment(env), run=run, deadline=deadline,
        pass_fds=(() if lock_fd is None else (lock_fd,)),
        text_output=text_output, **reap_kwargs,
    )


def _ensure_mirror(repo_root, *, env=None, run=None, deadline=None, lock_fd=None):
    mirror = repo_root / "mirror.git"
    if mirror.is_symlink():
        raise ValueError("managed Git mirror must not be a symlink")
    if not mirror.exists():
        mirror.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        created = _run_setup(
            ["git", "init", "--quiet", "--bare", str(mirror)],
            env=_clean_git_environment(env), run=run, deadline=deadline,
            pass_fds=(() if lock_fd is None else (lock_fd,)),
        )
        if created.returncode != 0:
            raise RuntimeError(created.stderr.strip() or "could not create bare Git mirror")
    if not mirror.is_dir():
        raise ValueError("managed Git mirror is not a directory")
    bare = _pool_git(mirror, ["rev-parse", "--is-bare-repository"],
                     env=env, run=run, deadline=deadline, lock_fd=lock_fd)
    if bare.returncode != 0 or bare.stdout.strip() != "true":
        raise ValueError("managed Git mirror is not bare")
    return mirror


def _mirror_has_commit(mirror, sha, *, env=None, run=None, deadline=None, lock_fd=None):
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha):
        return False
    result = _pool_git(mirror, ["cat-file", "-e", f"{sha}^{{commit}}"],
                       env=env, run=run, deadline=deadline, lock_fd=lock_fd)
    return result.returncode == 0


def _pool_ref_target(mirror, ref, *, env=None, run=None, deadline=None, lock_fd=None):
    result = _pool_git(
        mirror, ["for-each-ref", "--format=%(refname) %(objectname)", ref], env=env,
        run=run, deadline=deadline, lock_fd=lock_fd,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"could not read mirror ref {ref}")
    for row in result.stdout.splitlines():
        refname, separator, target = row.partition(" ")
        if refname == ref:
            target = target.lower()
            if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", target):
                raise RuntimeError(f"mirror ref {ref} did not resolve to an object id")
            return target
    return None


def _ref_needs_retirement(ref):
    return (
        ref == "refs/goalflight/remote-ci/basis"
        or ref.startswith("refs/goalflight/remote-ci/leases/")
        or ref.startswith("refs/goalflight/remote-ci/bundle-bases/")
        or ref.startswith("refs/goalflight/remote-ci/resident-bundle-bases/")
    )


def _retire_pool_ref_target(mirror, ref, *, env=None, run=None, deadline=None,
                            lock_fd=None):
    if not _ref_needs_retirement(ref):
        return None
    target = _pool_ref_target(
        mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
    )
    if target is None:
        return None
    retired = (
        f"{RETIRED_REF_PREFIX}{int(time.time())}-{target}-{uuid.uuid4().hex}"
    )
    _update_pool_ref(
        mirror, retired, target, env=env, run=run, deadline=deadline,
        lock_fd=lock_fd,
    )
    return retired


def _update_pool_ref(mirror, ref, sha, *, env=None, run=None, deadline=None, lock_fd=None):
    if _ref_needs_retirement(ref):
        previous = _pool_ref_target(
            mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
        )
        if previous is not None and previous != sha.lower():
            _retire_pool_ref_target(
                mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
            )
    result = _pool_git(mirror, ["update-ref", ref, sha], env=env, run=run,
                       deadline=deadline, lock_fd=lock_fd)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"could not update mirror ref {ref}")


def _delete_pool_ref(mirror, ref, *, env=None, run=None, deadline=None, lock_fd=None):
    _retire_pool_ref_target(
        mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
    )
    return _pool_git(
        mirror, ["update-ref", "-d", ref], env=env, run=run,
        deadline=deadline, lock_fd=lock_fd,
    )


def _job_source_ref(lease):
    lease_id = lease.get("lease_id")
    if not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id):
        return None
    return f"{JOB_SOURCE_REF_PREFIX}{lease_id}"


def _remove_job_source_ref(managed, lease):
    ref = lease.get("job_source_ref")
    if ref is None:
        return True
    try:
        if ref != _job_source_ref(lease):
            return False
        mirror = Path(managed) / "repos" / safe_repo(
            lease.get("repo"),
        ) / "mirror.git"
        if mirror.parent.is_symlink() or mirror.is_symlink():
            return False
        return not mirror.exists() or (mirror.is_dir() and (
            _pool_ref_target(mirror, ref) is None
            or _pool_git(mirror, ["update-ref", "-d", ref]).returncode == 0
        ))
    except (OSError, RuntimeError, ValueError):
        return False


def _job_source_checkout(managed, lease):
    lease_id = lease.get("lease_id")
    checkout_basename = lease.get("checkout_basename", "")
    if (not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id)
            or lease.get("job_source_ref") != _job_source_ref(lease)
            or not isinstance(checkout_basename, str)
            or checkout_basename in {".", ".."}
            or "/" in checkout_basename or "\\" in checkout_basename):
        return None
    return Path(managed) / "tmp" / lease_id / (checkout_basename or "source-checkout")


def _discard_job_source(managed, run, lease, request):
    checkout = _job_source_checkout(managed, lease)
    if checkout is not None and (checkout.exists() or checkout.is_symlink()):
        try:
            _remove_setup_tree(checkout)
        except (OSError, RuntimeError):
            return False
    if not _remove_job_source_ref(managed, lease):
        return False
    return _update_job_source_lease(
        managed, run, request,
        remove=("job_source_ref", "job_source_candidate_overlay",
                "job_source_verified"),
        reset_checkout=checkout,
    )


def _job_source_request_matches(lease, run, request):
    return (
        request.get("lease_token") == lease.get("lease_token")
        and lease.get("lease_id") == Path(run).name
        and lease.get("state") in {"admitted", "running"}
        and tuple(lease.get(key) for key in ("repo", "request_id", "arm"))
        == tuple(request.get(key) for key in ("repo", "request_id", "arm"))
    )


def _update_job_source_lease(
    managed, run, request, *, updates=None, remove=(), reset_checkout=None,
):
    root = Path(managed) / "admission"
    with _with_queue_lock(root):
        current = _read_run_lease(run)
        if not isinstance(current, dict) or not _job_source_request_matches(
                current, run, request):
            return None
        if (reset_checkout is not None
                and current.get("checkout_dir") == str(reset_checkout)):
            slot = current.get("slot")
            if isinstance(slot, str):
                current["checkout_dir"] = str(
                    Path(slot) / current.get("checkout_basename", "")
                )
            else:
                current.pop("checkout_dir", None)
        current.update(updates or {})
        for key in remove:
            current.pop(key, None)
        write_json(Path(run) / "lease.json", current)
    return True


def prepare_job_source(managed, run, lease, request):
    repo = safe_repo(request.get("repo"))
    sha = request.get("sha")
    ref = request.get("job_ref")
    expected_ref = _job_source_ref(lease)
    candidate_sha = request.get("candidate_sha")
    candidate_overlay = request.get("candidate_overlay")
    if (expected_ref is None or ref != expected_ref
            or not isinstance(sha, str)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha)
            or not isinstance(candidate_sha, str)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", candidate_sha)
            or not isinstance(candidate_overlay, bool)):
        return {"status": "refused", "code": JOB_SOURCE_REFUSED, "reason": "invalid-source"}

    if request.get("reserve") is True:
        try:
            with _repo_pool_lock(managed, repo) as (repo_root, lock_fd):
                mirror = repo_root / "mirror.git"
                if mirror.is_symlink() or not mirror.is_dir():
                    return {"status": "refused", "code": JOB_SOURCE_REFUSED,
                            "reason": "mirror-unavailable"}
                if _pool_ref_target(mirror, ref, lock_fd=lock_fd) is not None:
                    return {"status": "refused", "code": JOB_SOURCE_REFUSED,
                            "reason": "job-ref-exists"}
                if _update_job_source_lease(
                        managed, run, request,
                        updates={
                            "job_source_ref": ref,
                            "job_source_candidate_overlay": candidate_overlay,
                            "job_source_verified": False,
                            "candidate_sha": candidate_sha.lower(),
                        }) is None:
                    return {"status": "released"}
                return {"status": "reserved"}
        except (OSError, RuntimeError, ValueError):
            return {"status": "refused", "code": JOB_SOURCE_REFUSED,
                    "reason": "mirror-unavailable"}
    if (lease.get("job_source_ref") != ref
            or lease.get("candidate_sha") != candidate_sha.lower()
            or lease.get("job_source_candidate_overlay") is not candidate_overlay):
        return {"status": "refused", "code": JOB_SOURCE_REFUSED,
                "reason": "source-not-reserved"}
    scratch = _run_scratch_directory(Path(managed) / "admission", lease["lease_id"])
    checkout = None
    try:
        checkout_basename = lease.get("checkout_basename", "")
        if (not isinstance(checkout_basename, str) or checkout_basename in {".", ".."}
                or "/" in checkout_basename or "\\" in checkout_basename):
            raise ValueError("base checkout name is invalid")
        checkout = scratch / (checkout_basename or "source-checkout")
        repo_root = Path(managed) / "repos" / repo
        mirror = repo_root / "mirror.git"
        if checkout.exists() or checkout.is_symlink():
            raise ValueError("job checkout path already exists")
        deadline = time.monotonic() + SETUP_TIMEOUT_SECONDS
        with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
            mirror = repo_root / "mirror.git"
            if (mirror.is_symlink() or not mirror.is_dir()
                    or _pool_ref_target(mirror, ref, lock_fd=lock_fd) != sha.lower()):
                raise ValueError("pushed job ref is unavailable")
            if (candidate_overlay
                    and lease.get("arm") == "base" and candidate_sha.lower() != sha.lower()
                    and _pool_ref_target(
                        mirror,
                        f"refs/goalflight/remote-ci/leases/{lease['lease_id']}/candidate",
                        lock_fd=lock_fd,
                    ) != candidate_sha.lower()):
                raise ValueError("candidate test overlay commit was not pushed")
            bases = repo_root / "bases"
            bases.mkdir(parents=True, exist_ok=True, mode=0o700)
            generation = _build_base_generation(
                mirror, bases, sha.lower(), checkout_basename,
                deadline=deadline, lock_fd=lock_fd,
            )
            source = generation / checkout_basename if checkout_basename else generation
            if source.is_symlink() or not source.is_dir():
                raise ValueError("base checkout is unavailable")
            _run_cp_clone(
                source, checkout, deadline=deadline, lock_fd=lock_fd,
            )
            source_stat = os.stat(source, follow_symlinks=False)
            clone_stat = os.stat(checkout, follow_symlinks=False)
            if (source_stat.st_dev != clone_stat.st_dev
                    or source_stat.st_ino == clone_stat.st_ino
                    or not _clone_sharing_proven(source, checkout)):
                raise OSError("job checkout clone sharing could not be proven")
            if not _initialize_seat_git(
                    checkout, mirror, sha.lower(), deadline=deadline,
                    lock_fd=lock_fd):
                raise ValueError("job Git metadata setup failed")
            if not _seat_matches_fresh_checkout(
                    checkout, deadline=deadline, lock_fd=lock_fd):
                raise ValueError("job checkout does not match its commit")
        return {"status": "prepared", "checkout_dir": str(checkout)}
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        discarded = _discard_job_source(managed, run, lease, request)
        if discarded is None:
            return {"status": "released"}
        return {"status": "refused", "code": JOB_SOURCE_REFUSED, "reason": "source-unavailable"}


def verify_job_source(managed, run, lease, request):
    checkout = _job_source_checkout(managed, lease)
    expected_tree = request.get("expected_tree")
    if (checkout is None or not checkout.is_dir()
            or lease.get("job_source_ref") != _job_source_ref(lease)
            or not isinstance(expected_tree, str)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", expected_tree)):
        discarded = _discard_job_source(managed, run, lease, request)
        if discarded is None:
            return {"status": "released"}
        return {"status": "refused", "code": JOB_SOURCE_REFUSED, "reason": "invalid-source"}
    deadline = time.monotonic() + SETUP_TIMEOUT_SECONDS
    added = _run_setup(["git", "-C", str(checkout), "add", "-A"], deadline=deadline)
    written = _run_setup(
        ["git", "-C", str(checkout), "write-tree"], deadline=deadline,
    ) if added.returncode == 0 else added
    if written.returncode != 0 or written.stdout.strip().lower() != expected_tree.lower():
        discarded = _discard_job_source(managed, run, lease, request)
        if discarded is None:
            return {"status": "released"}
        return {"status": "refused", "code": JOB_SOURCE_REFUSED, "reason": "tree-mismatch"}
    if _update_job_source_lease(
            managed, run, request,
            updates={"job_source_verified": True, "checkout_dir": str(checkout)},
    ) is None:
        return {"status": "released"}
    return {"status": "verified", "tree": written.stdout.strip().lower()}


def job_source_rpc(managed, run, request, operation):
    with (Path(run) / "command.lock").open("a+") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        lease = _read_run_lease(run)
        if not isinstance(lease, dict) or not _job_source_request_matches(
                lease, run, request):
            if (isinstance(lease, dict)
                    and request.get("lease_token") == lease.get("lease_token")
                    and lease.get("state") not in {"admitted", "running"}):
                return {"status": "released"}
            return {"status": "refused", "code": JOB_SOURCE_REFUSED,
                    "reason": "lease-changed"}
        if operation == "prepare-source":
            return prepare_job_source(managed, run, lease, request)
        if operation == "verify-source":
            return verify_job_source(managed, run, lease, request)
        discarded = _discard_job_source(managed, run, lease, request)
        if discarded is None:
            return {"status": "released"}
        return {"status": "abandoned" if discarded else "pending"}


def _write_current_base(bases, sha, *, run=None, deadline=None):
    _check_setup_deadline(run, deadline)
    current = bases / "current"
    if current.is_symlink():
        raise ValueError("current base pointer must not be a symlink")
    temporary = bases / f".current-{uuid.uuid4().hex}.tmp"
    temporary.write_text(sha + "\n", encoding="ascii")
    _check_setup_deadline(run, deadline)
    if not _fsync_file(temporary):
        temporary.unlink(missing_ok=True)
        raise RuntimeError("current base pointer could not be made durable")
    os.replace(temporary, current)
    _check_setup_deadline(run, deadline)
    if not _fsync_file(current):
        raise RuntimeError("current base pointer replacement could not be made durable")


def _current_base_format(generation):
    stamp = generation.with_name(f".{generation.name}.format")
    if generation.is_symlink() or not generation.is_dir() or stamp.is_symlink():
        return False
    try:
        contents = stamp.read_text(encoding="ascii")
    except (OSError, UnicodeError):
        return False
    legacy_stamp = f"{MINT_BASE_FORMAT}\n"
    if contents == legacy_stamp:
        return True
    prefix = f"{legacy_stamp}seed_source="
    if not contents.startswith(prefix) or not contents.endswith("\n"):
        return False
    seed_source = contents[len(prefix):-1]
    return seed_source == "fresh" or re.fullmatch(
        r"[0-9a-f]{40}|[0-9a-f]{64}", seed_source,
    ) is not None


_BASE_CHECKOUT_ATTRIBUTES = (
    "text", "eol", "crlf", "filter", "ident", "working-tree-encoding",
)
_BASE_CHECK_ATTR_BATCH_BYTES = 64 * 1024


def _base_path_batches(paths):
    batch = []
    used = 0
    for path in paths:
        cost = len(path) + 1
        if batch and used + cost > _BASE_CHECK_ATTR_BATCH_BYTES:
            yield batch
            batch = []
            used = 0
        batch.append(path)
        used += cost
    if batch:
        yield batch


def _base_tree_paths(mirror, sha, *, env, run, deadline, lock_fd):
    listed = _pool_git(
        mirror, ["ls-tree", "-r", "-z", "--name-only", sha],
        env=env, run=run, deadline=deadline, lock_fd=lock_fd,
        text_output=False,
    )
    if listed.returncode != 0:
        detail = listed.stderr.strip() or listed.stdout.strip()
        raise RuntimeError(
            detail.decode("utf-8", "replace") if detail
            else "could not list new base paths"
        )
    if listed.stdout and not listed.stdout.endswith(b"\0"):
        raise RuntimeError("malformed NUL-terminated path list for new base")
    return [path for path in listed.stdout.split(b"\0") if path]


def _base_checkout_attributes(mirror, sha, paths, *, env, run, deadline, lock_fd):
    attributes = {}
    for batch in _base_path_batches(paths):
        checked = _pool_git(
            mirror,
            [
                "check-attr", "-z", f"--source={sha}",
                *_BASE_CHECKOUT_ATTRIBUTES, "--", *batch,
            ],
            env=env, run=run, deadline=deadline, lock_fd=lock_fd,
            text_output=False,
        )
        if checked.returncode != 0:
            detail = checked.stderr.strip() or checked.stdout.strip()
            raise RuntimeError(
                detail.decode("utf-8", "replace") if detail
                else f"git check-attr failed for base {sha}"
            )
        fields = checked.stdout.split(b"\0")
        if fields and fields[-1] == b"":
            fields.pop()
        expected_fields = len(batch) * len(_BASE_CHECKOUT_ATTRIBUTES) * 3
        if len(fields) != expected_fields:
            raise RuntimeError(f"malformed git check-attr output for base {sha}")
        offset = 0
        for path in batch:
            values = []
            for attribute in _BASE_CHECKOUT_ATTRIBUTES:
                returned_path, returned_attribute, value = fields[offset:offset + 3]
                offset += 3
                if returned_path != path or returned_attribute != attribute.encode("ascii"):
                    raise RuntimeError(f"malformed git check-attr row for base {sha}")
                values.append(value)
            attributes[path] = tuple(values)
    return attributes


def _changed_base_checkout_paths(
    mirror, previous_sha, sha, *, env, run, deadline, lock_fd,
):
    attribute_diff = _pool_git(
        mirror,
        [
            "diff", "--quiet", "--no-ext-diff", previous_sha, sha, "--",
            ".gitattributes", ":(glob)**/.gitattributes",
        ],
        env=env, run=run, deadline=deadline, lock_fd=lock_fd,
    )
    if attribute_diff.returncode == 0:
        return []
    if attribute_diff.returncode != 1:
        detail = attribute_diff.stderr.strip() or attribute_diff.stdout.strip()
        raise RuntimeError(detail or "could not compare base .gitattributes files")

    paths = _base_tree_paths(
        mirror, sha, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
    )
    previous_attributes = _base_checkout_attributes(
        mirror, previous_sha, paths, env=env, run=run, deadline=deadline,
        lock_fd=lock_fd,
    )
    new_attributes = _base_checkout_attributes(
        mirror, sha, paths, env=env, run=run, deadline=deadline,
        lock_fd=lock_fd,
    )
    return [
        path for path in paths
        if previous_attributes[path] != new_attributes[path]
    ]


def _build_base_generation(
    mirror, bases, sha, checkout_basename, *, env=None, run=None, deadline=None, lock_fd=None,
    refresh=False, retain_index=False,
):
    generation = bases / sha
    if generation.is_symlink():
        raise ValueError("base generation must not be a symlink")
    retained_index = bases / f".{sha}.index"
    if generation.exists():
        if not generation.is_dir():
            raise ValueError("base generation is not a directory")
        if (_current_base_format(generation) and not refresh
                and (not retain_index or retained_index.is_file())):
            if retain_index:
                return generation
            byte_record = bases / f".{sha}.plain-bytes"
            if not byte_record.is_file() or byte_record.is_symlink():
                _record_base_population_facts(
                    bases, generation, sha, checkout_basename,
                )
            return generation
    temporary = bases / f".{sha}.{uuid.uuid4().hex}.tmp"
    index_path = bases / f".{sha}.{uuid.uuid4().hex}.index"
    build_env = _clean_git_environment(env)
    build_env["GIT_INDEX_FILE"] = str(index_path)
    git = ["git", "--git-dir", str(mirror)]
    if retain_index:
        git += ["-c", "core.checkStat=minimal", "-c", "core.trustctime=false"]
    seed_source = "fresh"
    try:
        _check_setup_deadline(run, deadline)
        if refresh and _current_base_format(generation):
            # Refresh an unchanged clean base without breaking its shared blocks.
            try:
                _run_clonefile_process(
                    generation, temporary, env=env, run=run, deadline=deadline,
                    lock_fd=lock_fd,
                )
            except OSError as exc:
                raise SeatSetupFailure(
                    f"base generation clone failed: {exc}"
                ) from exc
            seed_source = sha.lower()
        else:
            current_path = bases / "current"
            previous_sha = None
            if not current_path.is_symlink():
                try:
                    candidate = current_path.read_text(encoding="ascii").strip().lower()
                except (OSError, UnicodeError):
                    candidate = ""
                if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", candidate):
                    previous = bases / candidate
                    if _current_base_format(previous):
                        previous_sha = candidate

            seeded = False
            if previous_sha is not None:
                previous = bases / previous_sha
                try:
                    _run_clonefile_process(
                        previous, temporary, env=env, run=run, deadline=deadline,
                        lock_fd=lock_fd,
                    )
                    checkout = temporary / checkout_basename if checkout_basename else temporary
                    if checkout.is_symlink() or not checkout.is_dir():
                        raise OSError("current base checkout layout does not match")
                    build_env["GIT_WORK_TREE"] = str(checkout)
                    changed_checkout_paths = _changed_base_checkout_paths(
                        mirror, previous_sha, sha, env=env, run=run,
                        deadline=deadline, lock_fd=lock_fd,
                    )
                    previous_index = bases / f".{previous_sha}.index"
                    if retain_index and previous_index.is_file():
                        shutil.copyfile(previous_index, index_path)
                        commands = []
                    else:
                        commands = [["read-tree", previous_sha], ["update-index", "--refresh"]]
                    commands.append(["read-tree", "-m", "-u", previous_sha, sha])
                    for args in commands:
                        result = _run_setup(
                            [*git, *args], env=build_env,
                            run=run, deadline=deadline,
                            pass_fds=(() if lock_fd is None else (lock_fd,)),
                        )
                        if result.returncode != 0:
                            raise RuntimeError(
                                result.stderr.strip() or "could not update seeded base generation"
                            )
                    if changed_checkout_paths and not retain_index:
                        result = _run_setup(
                            ["git", "--git-dir", str(mirror), "read-tree", sha],
                            env=build_env, run=run, deadline=deadline,
                            pass_fds=(() if lock_fd is None else (lock_fd,)),
                        )
                        if result.returncode != 0:
                            raise RuntimeError(
                                result.stderr.strip()
                                or "could not load new base index for attribute refresh"
                            )
                    for batch in _base_path_batches(changed_checkout_paths):
                        if retain_index:
                            for path in batch:
                                _check_setup_deadline(run, deadline)
                                (checkout / os.fsdecode(path)).unlink(missing_ok=True)
                        result = _run_setup(
                            [
                                *git, "checkout-index", "--force",
                                *(["--index"] if retain_index else []), "--", *batch,
                            ],
                            env=build_env, run=run, deadline=deadline,
                            pass_fds=(() if lock_fd is None else (lock_fd,)),
                        )
                        if result.returncode != 0:
                            raise RuntimeError(
                                result.stderr.strip()
                                or "could not refresh changed base attribute paths"
                            )
                    seeded = True
                    seed_source = previous_sha
                except SetupFailure:
                    raise
                except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    _check_setup_deadline(run, deadline)
                    raise SeatSetupFailure(
                        f"base generation seed failed: {exc}"
                    ) from exc

            if not seeded:
                temporary.mkdir(mode=0o700)
                checkout = temporary / checkout_basename if checkout_basename else temporary
                checkout.mkdir(parents=True, exist_ok=True, mode=0o700)
                build_env["GIT_WORK_TREE"] = str(checkout)
                checkout_args = ["checkout-index", "--all", "--force"]
                if retain_index:
                    checkout_args.append("--index")
                for args in (["read-tree", sha], checkout_args):
                    result = _run_setup(
                        [*git, *args], env=build_env,
                        run=run, deadline=deadline,
                        pass_fds=(() if lock_fd is None else (lock_fd,)),
                    )
                    if result.returncode != 0:
                        raise RuntimeError(result.stderr.strip() or "could not materialize base generation")
        _check_setup_deadline(run, deadline)
        if generation.exists() and _gc_move_to_trash(
                generation, deadline=deadline or time.monotonic() + 30) is None:
            raise SeatSetupFailure("could not retire the previous mint base")
        os.replace(temporary, generation)
        stamp = generation.with_name(f".{generation.name}.format")
        if stamp.is_symlink():
            raise SeatSetupFailure("mint base stamp is a symlink")
        stamp.write_text(
            f"{MINT_BASE_FORMAT}\nseed_source={seed_source}\n", encoding="ascii",
        )
        if not _fsync_file(stamp):
            raise SeatSetupFailure("mint base stamp could not be made durable")
        if retain_index:
            os.replace(index_path, retained_index)
        else:
            _record_base_population_facts(bases, generation, sha, checkout_basename)
        return generation
    except BaseException:
        with contextlib.suppress(OSError):
            _remove_setup_tree(temporary)
        raise
    finally:
        index_path.unlink(missing_ok=True)


def _clonefile(source, destination):
    if sys.platform != "darwin":
        raise OSError("APFS clonefile is only available on macOS")
    try:
        function = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True).clonefile
    except (OSError, AttributeError) as exc:
        raise OSError("clonefile is unavailable on this filesystem") from exc
    function.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
    function.restype = ctypes.c_int
    result = function(os.fsencode(source), os.fsencode(destination), 0)
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(destination))


def _stop_setup_child(process):
    if process.poll() is None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=0.1)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=PROCESS_REAP_TIMEOUT_SECONDS)


def _run_clonefile_process(source, destination, *, env=None, run=None,
                           deadline=None, lock_fd=None):
    """Run clonefile outside the holder so an expired setup can stop it."""
    if deadline is None:
        deadline = time.monotonic() + 30
    _check_setup_deadline(run, deadline)
    module_path = str(Path(__file__).resolve())
    module_root = str(Path(module_path).parent)
    child_env = dict(os.environ if env is None else env)
    search_path = [child_env.get("PYTHONPATH", ""), module_root]
    child_env["PYTHONPATH"] = os.pathsep.join(value for value in search_path if value)
    child_code = (
        "import importlib.util,sys\n"
        "sys.dont_write_bytecode=True\n"
        "spec=importlib.util.spec_from_file_location('_goalflight_clone_child',sys.argv[1])\n"
        "module=importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(module)\n"
        "module._clonefile(sys.argv[2],sys.argv[3])\n"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", child_code, module_path,
         str(source), str(destination)],
        env=child_env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE, start_new_session=True,
        pass_fds=(() if lock_fd is None else (lock_fd,)),
    )
    try:
        while True:
            _check_setup_deadline(run, deadline)
            if process.poll() is not None:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SetupDeadlineExceeded('remote setup deadline expired during APFS clone')
            time.sleep(min(0.05, remaining))
    except BaseException:
        _stop_setup_child(process)
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            process.communicate(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
        raise
    _stdout, stderr = process.communicate(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
    _check_setup_deadline(run, deadline)
    if process.returncode != 0:
        raise OSError(stderr.decode(errors="replace").strip() or
                      "APFS clone child failed")


def warm_seat_cap(plain_bytes):
    """Warm released seats to keep for one repo."""
    raw = os.environ.get(WARM_SEAT_CAP_ENV, "")
    cap = DEFAULT_WARM_SEATS_PER_REPO
    if raw.strip():
        try:
            parsed = int(raw)
        except ValueError:
            parsed = None
        if parsed is not None and parsed >= 0:
            cap = parsed
    if (isinstance(plain_bytes, int) and not isinstance(plain_bytes, bool)
            and plain_bytes > LARGE_PLAIN_SEAT_BYTES):
        cap = min(cap, LARGE_REPO_WARM_SEATS)
    return cap


def _apparent_tree_bytes(root):
    total = 0
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = [
            name for name in dirnames
            if not (Path(dirpath) / name).is_symlink()
        ]
        for name in filenames:
            path = Path(dirpath) / name
            if path.is_symlink():
                continue
            try:
                total += path.stat().st_size
            except OSError:
                continue
    return total


def _record_base_population_facts(
    bases, generation, sha, checkout_basename,
):
    """Remember the template size used to set the warm-seat cap."""
    checkout = generation / checkout_basename if checkout_basename else generation
    try:
        (bases / f".{sha}.plain-bytes").write_text(
            f"{_apparent_tree_bytes(checkout)}\n", encoding="ascii",
        )
    except OSError:
        pass


def _run_cp_clone(source, destination, *, env=None, run=None, deadline=None, lock_fd=None):
    """Clone a checkout with ``cp -c`` so an expired setup can stop it."""
    _check_setup_deadline(run, deadline)
    copied = _run_setup(
        ["/bin/cp", "-c", "-R", "-p", "--", str(source), str(destination)],
        env=env, run=run, deadline=deadline,
        pass_fds=(() if lock_fd is None else (lock_fd,)),
        reap_process_group=True,
    )
    if copied.returncode != 0:
        raise OSError(copied.stderr.strip() or "cp -c failed")


def _clone_id(path):
    """APFS clone id, or None when this file is not a proven clone."""
    if sys.platform != "darwin":
        return None
    class _AttrList(ctypes.Structure):
        _fields_ = (
            ("bitmapcount", ctypes.c_uint16),
            ("reserved", ctypes.c_uint16),
            ("commonattr", ctypes.c_uint32),
            ("volattr", ctypes.c_uint32),
            ("dirattr", ctypes.c_uint32),
            ("fileattr", ctypes.c_uint32),
            ("forkattr", ctypes.c_uint32),
        )
    attributes = _AttrList(5, 0, 0, 0, 0, 0, 0x00000100)
    buffer = ctypes.create_string_buffer(32)
    library = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
    function = getattr(library, "getattrlist", None)
    if function is None:
        return None
    function.argtypes = (
        ctypes.c_char_p, ctypes.POINTER(_AttrList), ctypes.c_void_p,
        ctypes.c_size_t, ctypes.c_ulong,
    )
    function.restype = ctypes.c_int
    if function(os.fsencode(path), ctypes.byref(attributes), buffer, len(buffer),
                0x00000020 | 0x00000001) != 0:
        return None
    if int.from_bytes(buffer.raw[:4], "little") < 12:
        return None
    value = int.from_bytes(buffer.raw[4:12], "little")
    return value or None


def _clone_sharing_proven(source, destination):
    """True when sampled payload files share clone ids with the base."""
    checked = 0
    for dirpath, dirnames, filenames in os.walk(source, followlinks=False):
        dirnames[:] = [
            name for name in dirnames
            if name != ".git" and not (Path(dirpath) / name).is_symlink()
        ]
        for name in filenames:
            src = Path(dirpath) / name
            if src.is_symlink():
                continue
            try:
                if src.stat().st_size <= 0:
                    continue
            except OSError:
                continue
            dst = destination / src.relative_to(source)
            src_id = _clone_id(src)
            dst_id = None
            if dst.is_file() and not dst.is_symlink():
                dst_id = _clone_id(dst)
            if not src_id or src_id != dst_id:
                return False
            checked += 1
            if checked >= 8:
                return True
    return checked > 0


def _stage_seat_tree(
    source, temporary, *, same_volume, env=None, run=None, deadline=None,
    lock_fd=None,
):
    """Clone a base checkout and require proof that payload blocks are shared."""
    try:
        if not same_volume:
            raise OSError("base generation and seat are on different volumes")
        _run_cp_clone(
            source, temporary, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
        )
        _check_setup_deadline(run, deadline)
        source_stat = os.stat(source, follow_symlinks=False)
        clone_stat = os.stat(temporary, follow_symlinks=False)
        if (not temporary.is_dir()
                or source_stat.st_dev != clone_stat.st_dev
                or source_stat.st_ino == clone_stat.st_ino):
            raise OSError("cp -c did not produce a same-volume checkout clone")
        if not _clone_sharing_proven(source, temporary):
            raise OSError("cp -c checkout clone sharing could not be proven")
        return "apfs-clone"
    except OSError as exc:
        _move_setup_staging_to_trash(temporary)
        raise SeatSetupFailure(f"copy-on-write seat clone failed: {exc}") from exc


def _seat_matches_fresh_checkout(checkout, *, env=None, run=None, deadline=None,
                                 lock_fd=None):
    """True when Git reports a clean tree whose bytes match ``HEAD``."""
    setup_env = _clean_git_environment(env)
    safety_checks = (
        ["config", "--bool", "core.sparseCheckout"],
        ["ls-files", "-v", "-z"],
        ["submodule", "status", "--recursive"],
    )
    for args in safety_checks:
        result = _run_setup(
            ["git", "-C", str(checkout), "-c", "core.hooksPath=/dev/null", *args],
            env=setup_env, run=run, deadline=deadline,
            pass_fds=(() if lock_fd is None else (lock_fd,)),
        )
        if args[0] == "config":
            if result.returncode not in (0, 1) or result.stdout.strip() == "true":
                return False
        elif args[0] == "ls-files":
            if result.returncode != 0 or any(
                    entry[0] == "S" or entry[0].islower()
                    for entry in result.stdout.split("\0") if entry):
                return False
        elif result.returncode != 0 or any(
                not line.startswith("-") for line in result.stdout.splitlines()):
            return False
    commands = (
        ["status", "--porcelain", "--untracked-files=all", "-z"],
        ["diff", "--quiet", "HEAD"],
        ["diff", "--cached", "--quiet"],
    )
    for args in commands:
        result = _run_setup(
            ["git", "-C", str(checkout), "-c", "core.hooksPath=/dev/null", *args],
            env=setup_env, run=run, deadline=deadline,
            pass_fds=(() if lock_fd is None else (lock_fd,)),
        )
        if args[0] == "status":
            rows = [row for row in result.stdout.split("\0") if row]
            dirty = [
                row for row in rows
                if not (row.startswith("?? ")
                        and row[3:].split("/", 1)[0]
                        in {"retained", GC_TRASH_NAME})
            ]
            if result.returncode != 0 or dirty:
                return False
        elif result.returncode != 0:
            return False
    return True


def _plain_seat_bytes(bases, commits, deadline):
    """Largest recorded plain checkout, or None when none could be read."""
    largest = None
    for commit in commits:
        if time.monotonic() >= deadline:
            return largest
        sidecar = Path(bases) / f".{commit}.plain-bytes"
        if not sidecar.is_symlink() and sidecar.is_file():
            try:
                value = int(sidecar.read_text(encoding="ascii").strip())
            except (OSError, ValueError):
                value = None
            if isinstance(value, int) and value >= 0:
                largest = value if largest is None else max(largest, value)
                continue
        checkout = Path(bases) / commit
        if checkout.is_symlink() or not checkout.is_dir():
            continue
        total = 0
        for dirpath, dirnames, filenames in os.walk(checkout, followlinks=False):
            if time.monotonic() >= deadline:
                return largest
            dirnames[:] = [
                name for name in dirnames
                if not (Path(dirpath) / name).is_symlink()
            ]
            for name in filenames:
                path = Path(dirpath) / name
                if path.is_symlink():
                    continue
                try:
                    total += path.stat().st_size
                except OSError:
                    continue
                if total > LARGE_PLAIN_SEAT_BYTES:
                    break
            if total > LARGE_PLAIN_SEAT_BYTES:
                break
        largest = total if largest is None else max(largest, total)
    return largest


def _install_base_overlays(
    generation, overlays, *, checkout_basename="", env=None, run=None,
    deadline=None, lock_fd=None,
):
    generation = Path(generation)
    checkout = generation / checkout_basename if checkout_basename else generation
    try:
        root = checkout.resolve(strict=True)
        for index, overlay in enumerate(overlays):
            _check_setup_deadline(run, deadline)
            destination = None
            if not isinstance(overlay, dict):
                raise ValueError(f"base overlay {index} must be an object")
            kind = overlay.get("kind")
            source_value = overlay.get("source")
            destination_value = overlay.get("destination")
            if (kind not in {"copy", "symlink"}
                    or not isinstance(source_value, str)
                    or not isinstance(destination_value, str)):
                raise ValueError(f"base overlay {index} is malformed")
            relative = Path(destination_value)
            if (not destination_value or relative.is_absolute()
                    or not relative.parts
                    or "\\" in destination_value
                    or any(part in {"", ".", ".."} for part in relative.parts)
                    or relative.parts[0] == ".git"):
                raise ValueError(f"base overlay {index} has an unsafe destination")
            destination = checkout / relative
            destination_parent = destination.parent.resolve(strict=False)
            if destination_parent != root and root not in destination_parent.parents:
                raise ValueError(f"base overlay {index} destination escapes the checkout")
            source = Path(source_value).expanduser()
            if not source.is_absolute() or not source.exists():
                raise ValueError(f"base overlay {index} source is unavailable")
            if destination.is_symlink() or destination.exists():
                _remove_setup_tree(destination, run=run, deadline=deadline)
            destination.parent.mkdir(parents=True, exist_ok=True)
            _check_setup_deadline(run, deadline)
            if kind == "symlink":
                os.symlink(str(source), destination)
            elif source.is_symlink():
                raise ValueError(f"base overlay {index} copy source is a symlink")
            elif source.is_dir():
                _run_cp_clone(
                    source, destination, env=env, run=run, deadline=deadline,
                    lock_fd=lock_fd,
                )
                source_stat = os.stat(source, follow_symlinks=False)
                clone_stat = os.stat(destination, follow_symlinks=False)
                if (source_stat.st_dev != clone_stat.st_dev
                        or source_stat.st_ino == clone_stat.st_ino
                        or not _clone_sharing_proven(source, destination)):
                    raise OSError("base overlay clone sharing could not be proven")
            elif source.is_file():
                _run_cp_clone(
                    source, destination, env=env, run=run, deadline=deadline,
                    lock_fd=lock_fd,
                )
                source_stat = os.stat(source, follow_symlinks=False)
                clone_stat = os.stat(destination, follow_symlinks=False)
                source_clone_id = _clone_id(source)
                if (source_stat.st_dev != clone_stat.st_dev
                        or source_stat.st_ino == clone_stat.st_ino
                        or not source_clone_id
                        or source_clone_id != _clone_id(destination)):
                    raise OSError("base overlay file clone sharing could not be proven")
            else:
                raise ValueError(f"base overlay {index} source is not a file or directory")
            _check_setup_deadline(run, deadline)
    except SetupFailure:
        if destination is not None and (destination.exists() or destination.is_symlink()):
            _move_setup_staging_to_trash(destination)
        raise
    except (OSError, RuntimeError, ValueError) as exc:
        if destination is not None and (destination.exists() or destination.is_symlink()):
            _move_setup_staging_to_trash(destination)
        raise BaseOverlayFailure(f"base overlay installation failed: {exc}") from exc


def _clone_base_generation(
    generation, seat, *, env=None, checkout_basename="",
    run=None, deadline=None, lock_fd=None,
):
    generation = Path(generation)
    seat = Path(seat)
    if generation.is_symlink() or not generation.is_dir():
        raise SeatSetupFailure("base generation is missing or unsafe")
    if seat.parent.is_symlink():
        raise SeatSetupFailure("seat root is a symlink")
    if seat.is_symlink():
        raise SeatSetupFailure("seat path is a symlink")
    try:
        _check_setup_deadline(run, deadline)
        seat.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        same_volume = (
            os.stat(generation, follow_symlinks=False).st_dev
            == os.stat(seat.parent, follow_symlinks=False).st_dev
        )
        if checkout_basename:
            if (checkout_basename in {".", ".."} or "/" in checkout_basename
                    or "\\" in checkout_basename):
                raise SeatSetupFailure("checkout name is unsafe")
            source = generation / checkout_basename
            if source.is_symlink() or not source.is_dir():
                raise SeatSetupFailure("base checkout is missing or unsafe")
            created_seat = False
            if seat.exists():
                if not seat.is_dir():
                    raise SeatSetupFailure("seat path is not a directory")
            else:
                seat.mkdir(mode=0o700)
                created_seat = True
            target = seat / checkout_basename
            if target.is_symlink():
                raise SeatSetupFailure("seat checkout path is a symlink")
            if checkout_basename == "retained":
                raise SeatSetupFailure("checkout name conflicts with preserved seat data")
            for child in seat.iterdir():
                _check_setup_deadline(run, deadline)
                if child.name in {"retained", GC_TRASH_NAME}:
                    # Legacy output directories may contain user data; preserve them by name only.
                    continue
                if child.is_symlink() or not child.is_dir():
                    child.unlink()
                else:
                    _remove_setup_tree(child, run=run, deadline=deadline)
            stale_glob = f".{seat.name}.checkout-clone-*"
            for stale in seat.parent.glob(stale_glob):
                _check_setup_deadline(run, deadline)
                if stale.is_symlink():
                    stale.unlink()
                elif stale.is_dir():
                    _remove_setup_tree(stale, run=run, deadline=deadline)
            temporary = seat.parent / f".{seat.name}.checkout-clone-{uuid.uuid4().hex}"
            try:
                method = _stage_seat_tree(
                    source, temporary, same_volume=same_volume,
                    env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                )
                if target.exists():
                    _remove_setup_tree(target)
                temporary.rename(target)
                _check_setup_deadline(run, deadline)
            except BaseException:
                _move_setup_staging_to_trash(temporary)
                if created_seat:
                    with contextlib.suppress(OSError):
                        seat.rmdir()
                raise
            return method
        seat_exists = seat.exists()
        preserved_retained_child = False
        if seat_exists:
            if not seat.is_dir():
                raise SeatSetupFailure("seat path is not a directory")
            for child in seat.iterdir():
                _check_setup_deadline(run, deadline)
                if child.name == "retained":
                    # Do not stat or remove data left by the retired output feature.
                    preserved_retained_child = True
                    continue
                if child.name == GC_TRASH_NAME:
                    continue
                if child.is_symlink() or not child.is_dir():
                    child.unlink()
                else:
                    _remove_setup_tree(child, run=run, deadline=deadline)
        for stale in seat.parent.glob(f".{seat.name}.clone-*"):
            _check_setup_deadline(run, deadline)
            if stale.is_symlink():
                stale.unlink()
            elif stale.is_dir():
                _remove_setup_tree(stale)
        temporary = seat.parent / f".{seat.name}.clone-{uuid.uuid4().hex}"
        try:
            _check_setup_deadline(run, deadline)
            method = _stage_seat_tree(
                generation, temporary, same_volume=same_volume,
                env=env, run=run, deadline=deadline, lock_fd=lock_fd,
            )
            _check_setup_deadline(run, deadline)
            if seat_exists:
                for child in temporary.iterdir():
                    if child.name == "retained" and preserved_retained_child:
                        retained = seat / child.name
                        if retained.is_symlink() or not retained.is_dir():
                            raise OSError("preserved seat data path is unsafe")
                        for root, dirs, files in os.walk(child, topdown=True,
                                                        followlinks=False):
                            source_root = Path(root)
                            relative_root = source_root.relative_to(child)
                            target_root = retained / relative_root
                            if target_root.is_symlink() or not target_root.is_dir():
                                if target_root.exists() or target_root.is_symlink():
                                    _remove_setup_tree(target_root, run=run,
                                                       deadline=deadline)
                                target_root.mkdir(parents=True, exist_ok=True)
                            for name in dirs:
                                source_dir = source_root / name
                                if source_dir.is_symlink():
                                    continue
                                target_dir = target_root / name
                                if target_dir.is_symlink() or (target_dir.exists()
                                                                and not target_dir.is_dir()):
                                    _remove_setup_tree(target_dir, run=run,
                                                       deadline=deadline)
                                target_dir.mkdir(parents=True, exist_ok=True)
                            for name in files:
                                source_file = source_root / name
                                target_file = target_root / name
                                if target_file.exists() or target_file.is_symlink():
                                    _remove_setup_tree(target_file, run=run,
                                                       deadline=deadline)
                                source_file.rename(target_file)
                            dirs[:] = [name for name in dirs
                                       if not (source_root / name).is_symlink()]
                        _remove_setup_tree(child, run=run, deadline=deadline)
                        continue
                    child.rename(seat / child.name)
                temporary.rmdir()
            else:
                temporary.rename(seat)
        except BaseException:
            _move_setup_staging_to_trash(temporary)
            raise
        return method
    except SetupFailure:
        raise
    except (OSError, RuntimeError) as exc:
        raise SeatSetupFailure(f"seat checkout preparation failed: {exc}") from exc


def _initialize_seat_git(checkout, mirror, sha, *, env=None, run=None, deadline=None, lock_fd=None):
    checkout = Path(checkout)
    setup_env = _clean_git_environment(env)
    initialized = _run_setup(["git", "-C", str(checkout), "init", "--quiet"],
                             env=setup_env, run=run, deadline=deadline,
                             pass_fds=(() if lock_fd is None else (lock_fd,)))
    if initialized.returncode != 0:
        return False
    alternates = checkout / ".git" / "objects" / "info" / "alternates"
    alternates.parent.mkdir(parents=True, exist_ok=True)
    alternates.write_text(str(Path(mirror).resolve() / "objects") + "\n", encoding="utf-8")
    for args in (["read-tree", sha], ["update-ref", "--no-deref", "HEAD", sha]):
        result = _run_setup(["git", "-C", str(checkout), *args], env=setup_env,
                            run=run, deadline=deadline,
                            pass_fds=(() if lock_fd is None else (lock_fd,)))
        if result.returncode != 0:
            return False
    refreshed = _run_setup(
        ["git", "-C", str(checkout), "update-index", "--refresh"],
        env=setup_env, run=run, deadline=deadline,
        pass_fds=(() if lock_fd is None else (lock_fd,)),
    )
    if refreshed.returncode != 0:
        return False
    actual = _run_setup(["git", "-C", str(checkout), "rev-parse", "HEAD"],
                        env=setup_env, run=run, deadline=deadline,
                        pass_fds=(() if lock_fd is None else (lock_fd,)))
    shallow = _run_setup(["git", "-C", str(checkout), "rev-parse", "--is-shallow-repository"],
                         env=setup_env, run=run, deadline=deadline,
                         pass_fds=(() if lock_fd is None else (lock_fd,)))
    return (actual.returncode == 0 and actual.stdout.strip().lower() == sha.lower()
            and shallow.returncode == 0 and shallow.stdout.strip() == "false")


def _seat_checkout_path(slot, checkout_basename=None):
    slot = Path(slot)
    if checkout_basename is not None:
        if (not isinstance(checkout_basename, str)
                or checkout_basename in {".", ".."}
                or "/" in checkout_basename or "\\" in checkout_basename):
            return None
        return slot / checkout_basename if checkout_basename else slot
    if (not slot.is_symlink() and slot.is_dir()
            and not (slot / ".git").is_symlink()
            and (slot / ".git").is_dir()):
        return slot
    candidates = []
    if not slot.is_symlink() and slot.is_dir():
        for child in slot.iterdir():
            if (child.name in {"retained", GC_TRASH_NAME}
                    or child.is_symlink() or not child.is_dir()):
                continue
            git_dir = child / ".git"
            if not git_dir.is_symlink() and git_dir.is_dir():
                candidates.append(child)
    return candidates[0] if len(candidates) == 1 else None


def _seat_checkout_head(checkout):
    checkout = Path(checkout)
    git_dir = checkout / ".git"
    head_path = git_dir / "HEAD"
    if (checkout.is_symlink() or git_dir.is_symlink()
            or not git_dir.is_dir() or head_path.is_symlink()):
        return None
    try:
        head = head_path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError):
        return None
    return head.lower() if re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", head) else None


def _record_seat_base(slot, lease_path, checkout_basename, mint_base_commit,
                      minted_at):
    marker = _slot_marker(slot)
    if marker is None or not marker.exists():
        return True
    if marker.is_symlink():
        return False
    try:
        state = read_json(marker)
    except (OSError, ValueError):
        return False
    if not isinstance(state, dict) or state.get("state") != "leased":
        return False
    if (lease_path is not None
            and state.get("lease_id") != Path(lease_path).parent.name):
        return False
    state.update(
        mint_base_commit=mint_base_commit,
        mint_base_format=MINT_BASE_FORMAT,
        seat_minted_at=minted_at,
        checkout_basename=checkout_basename,
    )
    write_json(marker, state)
    return _fsync_file(marker)


def _git_process_snapshot():
    """Complete (pid, names, uid, start_epoch) snapshot, or None if unknown."""
    try:
        if sys.platform == "darwin":
            pids = _all_pids()
            if not pids or os.getpid() not in pids: return None
            lib, rows = _libproc(), []
            for pid in pids:
                info = _ProcBsdInfo()
                ctypes.set_errno(0)
                size = lib.proc_pidinfo(pid, PROC_PIDTBSDINFO, 0,
                                        ctypes.byref(info), ctypes.sizeof(info))
                # EPERM is a process we cannot inspect. ESRCH is a pid that
                # exited during the scan. Neither makes the whole snapshot
                # unknown: a busy box always has a pid exit mid-scan, and
                # treating that as unknown skips mirror maintenance forever
                # while a stale ref lock remains.
                if size <= 0 and ctypes.get_errno() in (errno.EPERM, errno.ESRCH):
                    continue
                if size != ctypes.sizeof(info) or int(info.pbi_pid) != pid:
                    return None
                names = tuple(value.decode(errors="replace").rstrip("\0")
                              for value in (info.pbi_comm, info.pbi_name) if value)
                started = int(info.pbi_start_tvsec) + int(info.pbi_start_tvusec) / 1e6
                rows.append((pid, names, int(info.pbi_ruid), started))
            return rows
        if sys.platform.startswith("linux"):
            root = Path("/proc")
            pids = sorted(int(name) for name in os.listdir(root) if name.isdecimal())
            if not pids or os.getpid() not in pids: return None
            boot = next(int(line.split()[1]) for line in (root / "stat").read_text().splitlines()
                        if line.startswith("btime "))
            ticks, rows = os.sysconf("SC_CLK_TCK"), []
            for pid in pids:
                proc = root / str(pid)
                try:
                    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
                    uid = int(next(line.split()[1] for line in (proc / "status").read_text().splitlines()
                                   if line.startswith("Uid:")))
                    name = (proc / "comm").read_text().rstrip("\n")
                except FileNotFoundError:
                    continue
                rows.append((pid, (name,), uid, boot + int(fields[19]) / ticks))
            return rows
    except Exception:
        return None
    return None


def _recover_mirror_git_artifacts(mirror, *, apply, budget, deadline,
                                 failed_git_maintenance=False):
    """Remove known Git temporaries while the caller holds pool.lock."""
    mirror, uid = Path(mirror), os.getuid()
    if not apply: return 0
    if mirror.is_symlink() or time.monotonic() >= deadline: return None
    minimum_age_seconds = 0 if failed_git_maintenance else 86400
    scan_root = mirror
    if failed_git_maintenance:
        # The failed command has been reaped. Fetches pass the same lock_fd,
        # so the held pool.lock excludes another managed writer to this pack dir.
        scan_root = mirror / "objects" / "pack"
        if scan_root.is_symlink() or not scan_root.is_dir(): return 0
    def known(relative):
        parts, name = relative.parts, relative.name
        if parts[0] == "refs":
            return name.endswith(".lock")
        if len(parts) == 1:
            return name in {"packed-refs.lock", "HEAD.lock", "config.lock", "shallow.lock"}
        return ((parts[:2] == ("objects", "info") and len(parts) == 3 and name.endswith(".lock"))
                or (parts == ("objects", name) and re.fullmatch(r"tmp_obj_[A-Za-z0-9]{6}", name))
                or (len(parts) == 3 and parts[0] == "objects"
                    and re.fullmatch(r"[0-9a-fA-F]{2}", parts[1])
                    and name.startswith("tmp_obj_"))
                or (parts[:2] == ("objects", "pack") and len(parts) == 3
                    and re.fullmatch(r"tmp_(?:pack|idx)_[A-Za-z0-9]{6}", name)))

    candidates = []
    try:
        def failed_walk(error):
            raise error
        for directory, dirs, files in os.walk(scan_root, topdown=True, followlinks=False,
                                               onerror=failed_walk):
            if time.monotonic() >= deadline: return None
            dirs[:] = [name for name in dirs if not (Path(directory) / name).is_symlink()]
            for name in files:
                path = Path(directory) / name
                relative = path.relative_to(mirror)
                if not known(relative):
                    continue
                try:
                    info = os.lstat(path)
                except OSError:
                    continue
                age = time.time() - info.st_mtime
                if (stat.S_ISREG(info.st_mode) and info.st_uid == uid
                        and minimum_age_seconds <= age
                        and info.st_mtime <= time.time()):
                    candidates.append((path, relative.as_posix(), info))
    except OSError:
        return None
    if not candidates: return 0
    processes = None
    if not failed_git_maintenance:
        processes = _git_process_snapshot()
        if not processes or not any(row[0] == os.getpid() for row in processes): return None
    removed = 0
    for path, name, original in sorted(candidates, key=lambda item: item[1]):
        if time.monotonic() >= deadline:
            return removed or None
        if original.st_size > budget[0]:
            continue
        if (processes is not None
                and any(row[2] == uid and row[3] < original.st_mtime
                        and any(proc_name == "git" or proc_name.startswith("git-")
                                for proc_name in row[1]) for row in processes)):
            continue
        fd = None
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                         | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NONBLOCK", 0))
            current, named = os.fstat(fd), os.lstat(path)
            identity = lambda value: (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns)
            now = time.time()
            if (not stat.S_ISREG(current.st_mode) or current.st_uid != uid
                    or identity(current) != identity(original) or identity(named) != identity(original)
                    or named.st_uid != uid or not stat.S_ISREG(named.st_mode)
                    or current.st_mtime > now
                    or now - current.st_mtime < minimum_age_seconds):
                continue
            if time.monotonic() >= deadline:
                return removed or None
            trash_root = _gc_trash_parent(path.parent)
            trash_root_existed = trash_root.exists() or trash_root.is_symlink()
            staged = _gc_move_to_trash(path, deadline=deadline)
            if staged is not None:
                try:
                    staged.unlink()
                except OSError:
                    try:
                        os.rename(staged, path)
                        if not trash_root_existed:
                            _gc_remove_empty_trash_root(staged.parent)
                        continue
                    except OSError:
                        pass
                if not trash_root_existed:
                    _gc_remove_empty_trash_root(staged.parent)
            else:
                if time.monotonic() >= deadline:
                    return removed or None
                os.unlink(path)
                if not trash_root_existed:
                    _gc_remove_empty_trash_root(trash_root)
            age = now - current.st_mtime
            budget[0] -= current.st_size
            removed += 1
            print(f"remote-ci mirror recovery name={name} age_seconds={age:.0f} "
                  f"size_bytes={current.st_size}", file=sys.stderr, flush=True)
        except OSError:
            continue
        finally:
            if fd is not None:
                with contextlib.suppress(OSError): os.close(fd)
    return removed


def _mirror_pack_count(mirror):
    """Regular pack files only. A missing or symlinked pack directory is zero."""
    pack_dir = Path(mirror) / "objects" / "pack"
    if pack_dir.is_symlink() or not pack_dir.is_dir():
        return 0
    count = 0
    try:
        for entry in pack_dir.iterdir():
            if (entry.is_symlink() or not entry.is_file()
                    or not entry.name.startswith("pack-") or entry.suffix != ".pack"):
                continue
            count += 1
    except OSError:
        return 0
    return count


def _note_mirror_repack(mirror, *, packs_before, ok):
    """Persist how many bounded repacks have completed. Returns (passes, packs_after)."""
    path = Path(mirror).parent / ".mirror-maintenance.json"
    previous = {}
    try:
        loaded = read_json(path)
    except (OSError, ValueError):
        loaded = None
    if isinstance(loaded, dict):
        previous = loaded
    attempts = previous.get("attempts")
    passes = previous.get("passes")
    attempts = attempts + 1 if type(attempts) is int else 1
    passes = passes if type(passes) is int else 0
    if ok:
        passes += 1
    last_failure_at = None if ok else time.time()
    packs_after = _mirror_pack_count(mirror)
    try:
        write_json(path, {
            "passes": passes,
            "attempts": attempts,
            "packs_before": packs_before,
            "packs_after": packs_after,
            "last_failure_at": last_failure_at,
        })
    except OSError:
        pass
    return passes, packs_after


def _append_mirror_pack_alarm(rows, mirror):
    packs = _mirror_pack_count(mirror)
    if packs > MIRROR_PACK_REPACK_THRESHOLD:
        rows.append({
            "class": "ALARM",
            "gc_class": "mirror-packs",
            "bytes": 0,
            "path": str(mirror),
            "reason": f"packs={packs} threshold={MIRROR_PACK_REPACK_THRESHOLD}",
        })


def _cleanup_failed_mirror_pack_artifacts(mirror):
    return _recover_mirror_git_artifacts(
        mirror, apply=True, budget=[sys.maxsize],
        deadline=time.monotonic() + MIRROR_GC_TIMEOUT_SECONDS,
        failed_git_maintenance=True,
    )


def _repo_git_maintenance(mirror, lock_fd, *, env, run, deadline):
    started = time.monotonic()
    gc_deadline = min(deadline, started + MIRROR_GC_TIMEOUT_SECONDS)
    packs_before = _mirror_pack_count(mirror)
    operation = None
    try:
        if packs_before > MIRROR_PACK_REPACK_THRESHOLD:
            maintenance_path = Path(mirror).parent / ".mirror-maintenance.json"
            try:
                record = read_json(maintenance_path)
            except (OSError, ValueError):
                record = None
            failed_at = record.get("last_failure_at") if isinstance(record, dict) else None
            if (type(failed_at) in (int, float)
                    and 0 <= time.time() - failed_at < MIRROR_GC_TIMEOUT_SECONDS):
                return "mirror-repack skipped reason=failure-backoff"
            repack_started = time.monotonic()
            if deadline - repack_started < MIRROR_GC_TIMEOUT_SECONDS:
                return "mirror-repack skipped reason=insufficient-time-budget"
            repack_deadline = repack_started + MIRROR_GC_TIMEOUT_SECONDS
            operation = "repack"
            result = _pool_git(
                mirror, ["repack", "-A", "-d"], env=env, run=run,
                deadline=repack_deadline, lock_fd=lock_fd,
                reap_process_group=True,
            )
            if result.returncode != 0:
                _note_mirror_repack(mirror, packs_before=packs_before, ok=False)
                cleanup = _cleanup_failed_mirror_pack_artifacts(mirror)
                reason = result.stderr.strip()
                if cleanup is None:
                    reason = f"{reason}; temporary-pack-cleanup-unknown".strip("; ")
                return "failed", reason
            passes, packs_after = _note_mirror_repack(
                mirror, packs_before=packs_before, ok=True,
            )
            return (
                f"mirror-repack passes={passes} packs={packs_before}->{packs_after}"
            )
        for args in (["reflog", "expire", "--expire=now", "--all"],
                     ["gc", f"--prune={int(MIRROR_GC_PRUNE_GRACE_SECONDS)}.seconds.ago", "--quiet"]):
            operation = args[0]
            result = _pool_git(mirror, args, env=env, run=run, deadline=gc_deadline,
                               lock_fd=lock_fd, reap_process_group=True)
            if result.returncode != 0:
                cleanup = (_cleanup_failed_mirror_pack_artifacts(mirror)
                           if operation == "gc" else 0)
                reason = result.stderr.strip()
                if cleanup is None:
                    reason = f"{reason}; temporary-pack-cleanup-unknown".strip("; ")
                return "failed", reason
    except SetupDeadlineExceeded:
        cleanup = None
        if operation == "repack":
            _note_mirror_repack(mirror, packs_before=packs_before, ok=False)
        if operation in {"repack", "gc"}:
            cleanup = _cleanup_failed_mirror_pack_artifacts(mirror)
        if deadline <= started + MIRROR_GC_TIMEOUT_SECONDS: raise
        reason = "gc-time-budget-exhausted"
        if cleanup is None and operation in {"repack", "gc"}:
            reason += "; temporary-pack-cleanup-unknown"
        return "skipped", reason
    return None


def _repo_gc_locked(managed, repo, repo_root, mirror, lock_fd, *, env=None,
                    run=None, deadline=None, apply=True, budget=None,
                    collect_mirror=True):
    deadline = deadline or time.monotonic() + GC_PASS_DEADLINE_SECONDS
    budget = budget if isinstance(budget, list) else [
        GC_PASS_MAX_BYTES if budget is None else max(0, int(budget))
    ]
    # Caller holds pool.lock through recovery and its required maintenance.
    try:
        recovered = _recover_mirror_git_artifacts(
            mirror, apply=apply, budget=budget, deadline=deadline,
        )
    except SetupDeadlineExceeded:
        raise
    except Exception as exc: return {"status": "failed", "reason": f"mirror-recovery:{type(exc).__name__}", "rows": []}
    if recovered is None:
        return {"status": "skipped", "reason": "mirror-recovery-unknown", "rows": []}
    if recovered:
        return {"status": "recovered", "rows": []}
    rows = []
    bases = repo_root / "bases"
    seats = repo_root / "seats"
    rows.extend(_gc_prune_trash(
        _gc_trash_parent(seats), gc_class="seat_staging", apply=apply,
        budget=budget, deadline=deadline,
    ))
    active_generations = set()
    active_lease_ids = set()
    active_rsync_source_ids = set()
    lease_commit_refs = {}
    active_job_source_refs = set()
    unknown = False

    def retain_lease_commits(run_dir, lease_id, lease_state):
        nonlocal unknown
        job_ref = lease_state.get("job_source_ref")
        if job_ref is not None:
            if (lease_state.get("repo") == repo
                    and job_ref == _job_source_ref(lease_state)):
                active_job_source_refs.add(job_ref)
            else:
                unknown = True
        commits = {
            "base": lease_state.get("workload_commit") or lease_state.get("sha"),
            "mint": lease_state.get("mint_base_commit"),
            "candidate": lease_state.get("candidate_sha"),
        }
        try:
            command = read_json(run_dir / "command.json")
        except (OSError, ValueError):
            command = None
        if isinstance(command, dict) and isinstance(command.get("env"), dict):
            command_env = command["env"]
            commits["base"] = commits["base"] or command_env.get(
                "GOALFLIGHT_REMOTE_CI_SHA",
            )
            commits["candidate"] = commits["candidate"] or command_env.get(
                "GOALFLIGHT_REMOTE_CI_CANDIDATE_SHA",
            )
        commits["base"] = commits["base"] or lease_state.get("base_commit")
        if commits["mint"] == commits["base"]:
            commits["mint"] = None  # One ref pins both roles when their commits agree.
        for role, commit in commits.items():
            if commit in (None, ""):
                continue
            if (not isinstance(commit, str)
                    or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", commit)):
                unknown = True
                continue
            lease_commit_refs.setdefault(lease_id, {})[role] = commit.lower()

    for run_dir in (*iter_run_dirs(managed), *iter_upload_dirs(managed)):
        _check_setup_deadline(run, deadline)
        try:
            state = _read_run_lease(run_dir)
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            state = None
        if state is _LEASE_ABSENT:
            if run_dir.parent == Path(managed) / "uploads":
                sidecar = _lease_sidecar_state(managed, run_dir, run_dir.name)
                if sidecar is None and (run_dir / "source.json").exists():
                    unknown = True
                if (isinstance(sidecar, dict)
                        and sidecar.get("repo") == repo
                        and sidecar.get("rsync_upload") is True):
                    if re.fullmatch(r"[0-9a-f]{32}", run_dir.name):
                        active_rsync_source_ids.add(run_dir.name)
                    else:
                        unknown = True
            continue
        if isinstance(state, dict) and state.get("state") == "released":
            continue
        state_repo = None
        if isinstance(state, dict) and isinstance(state.get("repo"), str):
            try:
                state_repo = safe_repo(state["repo"])
            except ValueError:
                pass
        if state_repo is None:
            sidecar = _lease_sidecar_state(managed, run_dir, run_dir.name)
            if sidecar is None:
                unknown = True
                continue
            if sidecar.get("repo") != repo:
                continue
            if (run_dir.parent == managed / "uploads"
                    and sidecar.get("rsync_upload") is True):
                if re.fullmatch(r"[0-9a-f]{32}", run_dir.name):
                    active_rsync_source_ids.add(run_dir.name)
                else:
                    unknown = True
                continue
            lease_id = run_dir.name
            if not re.fullmatch(r"[0-9a-f]{32}", lease_id):
                unknown = True
                continue
            active_lease_ids.add(lease_id)
            lease_state = {**sidecar, **(state if isinstance(state, dict) else {})}
            retain_lease_commits(run_dir, lease_id, lease_state)
            generation = sidecar.get("base_generation") or sidecar.get("generation")
            commit = sidecar.get("mint_base_commit") or sidecar.get("base_commit")
            if generation is not None or commit is not None:
                if commit is None and isinstance(generation, str):
                    commit = Path(generation).name
                if (not isinstance(commit, str)
                        or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", commit)):
                    unknown = True
                    continue
                active_generations.add(commit.lower())
            else:
                # The lease pin is retained, but without a generation
                # identifier no base directory can be proved safe to collect.
                unknown = True
            continue
        if state_repo != repo:
            continue
        if state.get("state") == "released":
            continue
        lease_id = state.get("lease_id")
        if not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id):
            unknown = True
            continue
        active_lease_ids.add(lease_id)
        retain_lease_commits(run_dir, lease_id, state)
        generation = state.get("base_generation")
        commit = state.get("mint_base_commit") or state.get("base_commit")
        if generation is None and commit is None:
            continue
        if (not isinstance(commit, str)
                or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", commit)
                or not isinstance(generation, str)
                or Path(generation) != bases / commit.lower()):
            unknown = True
            continue
        active_generations.add(commit.lower())
    stale_seat_cwd_guard = _CwdSnapshotGuard()
    free_seat_bases = []
    for slot in seats.iterdir() if seats.is_dir() else ():
        _check_setup_deadline(run, deadline)
        if slot.is_symlink() or not slot.is_dir() or not re.fullmatch(r"s-[0-9]{2,}", slot.name):
            continue
        marker = _slot_marker(slot)
        marker_state = None
        if marker is not None and marker.exists():
            if marker.is_symlink():
                unknown = True
                continue
            try:
                marker_state = read_json(marker)
            except (OSError, ValueError):
                unknown = True
                continue
            if not isinstance(marker_state, dict):
                unknown = True
                continue
            if marker_state.get("state") not in {"free", "leased"}:
                unknown = True
                continue
        recorded = (marker_state or {}).get("mint_base_commit")
        checkout_name = (
            marker_state.get("checkout_basename")
            if marker_state is not None and "checkout_basename" in marker_state
            else None
        )
        checkout = _seat_checkout_path(slot, checkout_name)
        if recorded is not None:
            if (not isinstance(recorded, str)
                    or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", recorded)):
                unknown = True
                continue
            commit = recorded.lower()
        else:
            commit = _seat_checkout_head(checkout) if checkout is not None else None
        if commit is not None:
            generation = bases / commit
            if not generation.is_symlink() and generation.is_dir():
                if (marker_state is not None
                        and marker_state.get("state") == "free"):
                    free_seat_bases.append((
                        slot, marker, marker_state, checkout_name, checkout,
                        commit, generation,
                    ))
                else:
                    active_generations.add(commit)
            elif (marker_state is not None
                  and marker_state.get("state") == "free"
                  and checkout is not None
                  and (checkout.exists() or checkout.is_symlink())
                  and budget[0] > 0):
                meta_root = repo_root / "slot-meta"
                if not meta_root.is_symlink():
                    seat_lock = try_lock(meta_root / (slot.name + ".lock"))
                    if seat_lock is not None:
                        try:
                            try:
                                current_marker = read_json(marker)
                            except (OSError, ValueError):
                                current_marker = None
                            if (isinstance(current_marker, dict)
                                    and current_marker.get("state") == "free"
                                    and current_marker.get("lease_id")
                                    == marker_state.get("lease_id")):
                                current_checkout = _seat_checkout_path(
                                    slot, checkout_name,
                                )
                                intruders = (stale_seat_cwd_guard.intruders(
                                    [current_checkout], candidate=True,
                                ) if current_checkout is not None else None)
                                if intruders is not None and not intruders:
                                    if apply:
                                        intruders = stale_seat_cwd_guard.intruders(
                                            [current_checkout],
                                        )
                                        move_basename = (
                                            checkout_name if checkout_name is not None
                                            else current_checkout.name
                                            if current_checkout != slot else ""
                                        )
                                        moved = (
                                            intruders is not None and not intruders
                                            and _move_seat_checkout_to_trash(
                                                slot, move_basename,
                                                deadline=deadline,
                                            )
                                        )
                                    else:
                                        moved = True
                                    if moved:
                                        rows.append({
                                            "class": "ELIGIBLE",
                                            "gc_class": "checkout",
                                            "bytes": 0,
                                            "path": str(current_checkout),
                                        })
                        finally:
                            seat_lock.close()
    if unknown:
        return {"status": "skipped", "reason": "unreadable-or-unknown-lease",
                "rows": rows}
    _check_setup_deadline(run, deadline)
    pins = _pool_git(mirror, ["for-each-ref", "--format=%(objectname) %(refname)",
                             "refs/goalflight/remote-ci/bundle-bases",
                             "refs/goalflight/remote-ci/resident-bundle-bases"],
                     env=env, run=run, deadline=deadline, lock_fd=lock_fd)
    if pins.returncode != 0:
        return {"status": "failed", "reason": pins.stderr.strip(), "rows": rows}
    pinned_generations = set()
    if apply:
        pin_rows = pins.stdout.splitlines()
    else:
        pin_rows = pins.stdout.splitlines()
    for pin_row in pin_rows:
        pieces = pin_row.split(maxsplit=1)
        if (len(pieces) != 2
                or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", pieces[0])):
            return {"status": "skipped", "reason": "unreadable-bundle-basis-pin",
                    "rows": rows}
        commit, ref = pieces[0].lower(), pieces[1]
        lease_id = ref.rsplit("/", 1)[-1]
        if lease_id in active_lease_ids:
            if (bases / commit).is_dir():
                pinned_generations.add(commit)
        elif apply:
            _check_setup_deadline(run, deadline)
            removed = _delete_pool_ref(
                mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
            )
            if removed.returncode != 0:
                return {"status": "failed", "reason": removed.stderr.strip(),
                        "rows": rows}
    current_path = bases / "current"
    current_commit = None
    if current_path.exists():
        try:
            current_commit = current_path.read_text(encoding="ascii").strip().lower()
        except OSError:
            return {"status": "skipped", "reason": "unreadable-current-base",
                    "rows": rows}
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", current_commit):
            return {"status": "skipped", "reason": "invalid-current-base",
                    "rows": rows}
    newest_generations = []
    for generation in bases.iterdir() if bases.is_dir() else ():
        _check_setup_deadline(run, deadline)
        if (generation.is_symlink() or not generation.is_dir()
                or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", generation.name)):
            continue
        try:
            newest_generations.append((generation.stat().st_mtime_ns, generation.name))
        except OSError:
            return {"status": "skipped", "reason": "unreadable-base-generation",
                    "rows": rows}
    newest_generations.sort(reverse=True)
    current_generation = bases / current_commit if current_commit is not None else None
    capacity_generations = (
        {current_commit} if current_generation is not None
        and not current_generation.is_symlink() and current_generation.is_dir()
        else set()
    )
    for _mtime, commit in newest_generations:
        if len(capacity_generations) >= max(1, BASE_GENERATION_KEEP):
            break
        capacity_generations.add(commit)
    for (slot, marker, marker_state, checkout_name, checkout, commit,
         generation) in free_seat_bases:
        if commit in capacity_generations or commit in active_generations:
            active_generations.add(commit)
            continue
        if checkout is None or not (checkout.exists() or checkout.is_symlink()):
            continue
        if budget[0] <= 0:
            # Keep the generation if a free checkout could not be retired yet.
            active_generations.add(commit)
            continue
        meta_root = repo_root / "slot-meta"
        if meta_root.is_symlink():
            active_generations.add(commit)
            continue
        seat_lock = try_lock(meta_root / (slot.name + ".lock"))
        if seat_lock is None:
            active_generations.add(commit)
            continue
        try:
            try:
                current_marker = read_json(marker)
            except (OSError, ValueError):
                current_marker = None
            if (not isinstance(current_marker, dict)
                    or current_marker.get("state") != "free"
                    or current_marker.get("lease_id")
                    != marker_state.get("lease_id")):
                active_generations.add(commit)
                continue
            current_checkout = _seat_checkout_path(slot, checkout_name)
            intruders = (stale_seat_cwd_guard.intruders(
                [current_checkout], candidate=True,
            ) if current_checkout is not None else None)
            moved = False
            if intruders is not None and not intruders:
                if apply:
                    intruders = stale_seat_cwd_guard.intruders([current_checkout])
                    move_basename = (
                        checkout_name if checkout_name is not None
                        else current_checkout.name
                        if current_checkout != slot else ""
                    )
                    moved = (
                        intruders is not None and not intruders
                        and _move_seat_checkout_to_trash(
                            slot, move_basename, deadline=deadline,
                        )
                    )
                else:
                    moved = True
            if moved:
                rows.append({
                    "class": "ELIGIBLE",
                    "gc_class": "checkout",
                    "bytes": 0,
                    "path": str(current_checkout),
                })
            else:
                active_generations.add(commit)
        finally:
            seat_lock.close()
    keep = active_generations | pinned_generations | capacity_generations
    for commit in keep:
        _check_setup_deadline(run, deadline)
        if (not (bases / commit).is_dir()
                or not _mirror_has_commit(mirror, commit, env=env, run=run,
                                          deadline=deadline, lock_fd=lock_fd)):
            return {"status": "skipped", "reason": "pinned-commit-missing",
                    "rows": rows}
    # pool.lock excludes live mints through publication, clone and index copy.
    templates = repo_root / "rsync-templates"
    if templates.is_dir() and not templates.is_symlink():
        stamp = templates / "current"
        current = stamp.read_text().strip() if not stamp.is_symlink() and stamp.is_file() else None
        # Older stamps can differ in case from the names returned by APFS.
        live = []
        if current:
            _rsync_basis_id(current)
            for name in (current, f".{current}.index", f".{current}.format"):
                with contextlib.suppress(FileNotFoundError):
                    live.append((templates / name).stat())
        for entry in templates.iterdir():
            if time.monotonic() >= deadline or budget[0] <= 0:
                break
            if entry == stamp:
                continue
            try:
                info = entry.lstat()
            except FileNotFoundError:
                continue  # A preceding directory invalidated its format stamp.
            if any(os.path.samestat(info, target) for target in live):
                continue
            if entry.is_symlink():
                if apply:
                    entry.unlink(missing_ok=True)
                continue
            if apply and entry.is_dir():
                # A budget-limited sweep must never leave a reusable partial checkout.
                (templates / f".{entry.name}.format").unlink(missing_ok=True)
            freed, complete = _gc_prune_tree(entry, apply=apply, budget=budget, deadline=deadline)
            if freed or not complete:
                rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                             "gc_class": "base_generation", "bytes": freed,
                             "path": str(entry)})
    rows.extend(_gc_prune_trash(
        _gc_trash_parent(bases), gc_class="base_generation", apply=apply,
        budget=budget, deadline=deadline,
    ))
    base_temporary = re.compile(
        r"^\.(?:[0-9a-f]{40}|[0-9a-f]{64})\.[0-9a-f]{32}\.(?:tmp|index)$"
        r"|^\.current-[0-9a-f]{32}\.tmp$"
    )
    for generation in bases.iterdir() if bases.is_dir() else ():
        _check_setup_deadline(run, deadline)
        if budget[0] <= 0:
            break
        if generation.is_symlink():
            continue
        if base_temporary.fullmatch(generation.name):
            if apply:
                _remove_setup_tree(generation, run=run, deadline=deadline)
            continue
        if not generation.is_dir():
            continue
        commit = generation.name
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit) or commit in keep:
            continue
        if apply:
            moved = _gc_move_to_trash(generation, deadline=deadline)
            if moved is None:
                keep.add(commit)
                rows.append({"class": "BUDGET", "gc_class": "base_generation",
                             "bytes": 0, "path": str(generation)})
                continue
            removed = _delete_pool_ref(
                mirror, f"refs/goalflight/remote-ci/base-generations/{commit}",
                env=env, run=run, deadline=deadline, lock_fd=lock_fd,
            )
            if removed.returncode != 0:
                try:
                    os.rename(moved, generation)
                    with contextlib.suppress(OSError):
                        _fsync_file(bases)
                except OSError:
                    rows.append({"class": "UNKNOWN", "gc_class": "base_generation",
                                 "bytes": 0, "path": str(moved)})
                return {"status": "failed", "reason": removed.stderr.strip(),
                        "rows": rows}
            generation.with_name(f".{generation.name}.format").unlink(missing_ok=True)
            freed, complete = _gc_prune_staged_tree(
                moved, apply=True, budget=budget, deadline=deadline,
            )
        else:
            freed, complete = _gc_prune_target(
                generation, apply=False, budget=budget, deadline=deadline,
            )
        if freed or not complete:
            rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                         "gc_class": "base_generation", "bytes": freed,
                         "path": str(generation)})
    clone_temporary = re.compile(
        r"^\.s-[0-9]{2,}\.(?:checkout-)?clone-[0-9a-f]{32}$"
    )
    for staging in seats.iterdir() if seats.is_dir() else ():
        _check_setup_deadline(run, deadline)
        if budget[0] <= 0:
            break
        if (clone_temporary.fullmatch(staging.name) and not staging.is_symlink()
                and staging.is_dir()):
            freed, complete = _gc_prune_target(
                staging, apply=apply, budget=budget, deadline=deadline,
            )
            if freed or not complete:
                rows.append({
                    "class": "ELIGIBLE" if freed else "BUDGET",
                    "gc_class": "seat_staging", "bytes": freed,
                    "path": str(staging),
                })
    if apply:
        for commit in keep:
            _check_setup_deadline(run, deadline)
            _update_pool_ref(mirror, f"refs/goalflight/remote-ci/base-generations/{commit}",
                             commit, env=env, run=run, deadline=deadline, lock_fd=lock_fd)
        for lease_id, commits in lease_commit_refs.items():
            for role, commit in commits.items():
                _check_setup_deadline(run, deadline)
                if _mirror_has_commit(mirror, commit, env=env, run=run,
                                      deadline=deadline, lock_fd=lock_fd):
                    _update_pool_ref(
                        mirror,
                        f"refs/goalflight/remote-ci/leases/{lease_id}/{role}",
                        commit, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                    )
    refs = _pool_git(mirror, ["for-each-ref", "--format=%(refname)"],
                     env=env, run=run, deadline=deadline, lock_fd=lock_fd)
    if refs.returncode != 0:
        return {"status": "failed", "reason": refs.stderr.strip(), "rows": rows}
    basis_ref = "refs/goalflight/remote-ci/basis"
    generation_prefix = "refs/goalflight/remote-ci/base-generations/"
    lease_prefix = "refs/goalflight/remote-ci/leases/"
    job_source_prefix = JOB_SOURCE_REF_PREFIX
    bundle_pin_prefixes = (
        "refs/goalflight/remote-ci/bundle-bases/",
        "refs/goalflight/remote-ci/resident-bundle-bases/",
    )
    for ref in refs.stdout.splitlines():
        _check_setup_deadline(run, deadline)
        keep_ref = ref == basis_ref or ref.startswith(RETIRED_REF_PREFIX)
        if ref.startswith(generation_prefix):
            keep_ref = ref[len(generation_prefix):] in keep
        elif ref.startswith(lease_prefix):
            lease_id = ref[len(lease_prefix):].split("/", 1)[0]
            keep_ref = (
                lease_id in active_lease_ids
                or lease_id in active_rsync_source_ids
            )
        elif ref.startswith(job_source_prefix):
            keep_ref = ref in active_job_source_refs
        else:
            for prefix in bundle_pin_prefixes:
                if ref.startswith(prefix):
                    lease_id = ref[len(prefix):].split("/", 1)[0]
                    keep_ref = lease_id in active_lease_ids
                    break
        if keep_ref or not apply:
            continue
        if ref.startswith(job_source_prefix):
            lease_id = ref[len(job_source_prefix):]
            if not re.fullmatch(r"[0-9a-f]{32}", lease_id):
                continue
            lease_states = []
            with _with_queue_lock(Path(managed) / "admission", deadline=deadline):
                for lease_root in (Path(managed) / "runs",
                                   Path(managed) / "admission" / "runs"):
                    lease_run = lease_root / lease_id
                    if lease_run.is_symlink():
                        lease_states.append(_LEASE_CORRUPT)
                    else:
                        lease_states.append(_read_run_lease(lease_run))
            if any(
                    state is _LEASE_CORRUPT
                    or (isinstance(state, dict) and state.get("state") != "released")
                    for state in lease_states):
                continue
        removed = _delete_pool_ref(
            mirror, ref, env=env, run=run, deadline=deadline, lock_fd=lock_fd,
        )
        if removed.returncode != 0:
            return {"status": "failed", "reason": removed.stderr.strip(), "rows": rows}
    retired = _pool_git(
        mirror, ["for-each-ref", "--format=%(refname)", RETIRED_REF_PREFIX],
        env=env, run=run, deadline=deadline, lock_fd=lock_fd,
    )
    if retired.returncode != 0:
        return {"status": "failed", "reason": retired.stderr.strip(), "rows": rows}
    now = int(time.time())
    for ref in retired.stdout.splitlines():
        _check_setup_deadline(run, deadline)
        match = re.fullmatch(
            re.escape(RETIRED_REF_PREFIX)
            + r"([0-9]+)-([0-9a-f]{40}|[0-9a-f]{64})-[0-9a-f]{32}",
            ref,
        )
        if (apply and match
                and now - int(match.group(1)) >= MIRROR_GC_PRUNE_GRACE_SECONDS):
            removed = _pool_git(
                mirror, ["update-ref", "-d", ref], env=env, run=run,
                deadline=deadline, lock_fd=lock_fd,
            )
            if removed.returncode != 0:
                return {"status": "failed", "reason": removed.stderr.strip(), "rows": rows}
    if apply and collect_mirror:
        maintenance = _repo_git_maintenance(mirror, lock_fd, env=env, run=run, deadline=deadline)
        if isinstance(maintenance, tuple):
            return {"status": maintenance[0], "reason": maintenance[1], "rows": rows}
        if isinstance(maintenance, str):
            rows.append({
                "class": "PROGRESS",
                "gc_class": "mirror-repack",
                "bytes": 0,
                "path": str(mirror),
                "reason": maintenance,
            })
    return {"status": "complete", "retained_generations": sorted(keep),
            "rows": rows}


def _gc_released_checkouts(managed, repo, budget, deadline, *, apply,
                           cwd_guard):
    # The deadline is cooperative: an in-flight filesystem/kernel call or
    # subprocess reap may overrun by however long the OS blocks it. No hard
    # in-thread bound is possible; stop starting work once the clock expires.
    _, finished_at = _result_index_summary(managed, deadline=deadline)
    if finished_at is None:
        return [{"class": "UNKNOWN", "gc_class": "checkout", "bytes": 0,
                 "path": str(_result_index_paths(managed)[0])}]
    if time.monotonic() >= deadline:
        return [{"class": "UNKNOWN", "gc_class": "checkout", "bytes": 0,
                 "path": str(Path(managed) / "result-index.jsonl"),
                 "reason": "checkout deadline expired"}]
    rows = []
    warm = []
    now = time.time()
    seats_root = Path(managed) / "repos" / repo / "seats"
    meta_root = seats_root.parent / "slot-meta"

    def warm_base(marker, checkout):
        recorded_base = marker.get("mint_base_commit")
        if (isinstance(recorded_base, str)
                and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", recorded_base)
                and marker.get("mint_base_format") == MINT_BASE_FORMAT
                and _current_base_format(seats_root.parent / "bases" / recorded_base)
                and _seat_checkout_head(checkout) is not None):
            return recorded_base
        return None

    def retire(run, lease, slot, checkout, *, expected_warm_base=None):
        if time.monotonic() >= deadline or budget[0] <= 0:
            return
        if (meta_root.is_symlink() or not meta_root.is_dir()
                or not re.fullmatch(r"s-[0-9]{2,}", slot.name)):
            return
        lock_path = meta_root / (slot.name + ".lock")
        if lock_path.is_symlink():
            return
        try:
            slot_lock = try_lock(lock_path)
        except OSError:
            return
        if slot_lock is None:
            return
        try:
            try:
                current_lease = _read_run_lease(run)
            except (OSError, ValueError):
                return
            if (not isinstance(current_lease, dict)
                    or current_lease.get("lease_id") != lease.get("lease_id")
                    or current_lease.get("repo") != repo
                    or current_lease.get("slot") != lease.get("slot")
                    or not _released_run_is_gc_ready(
                        run, current_lease, finished_at, now)
                    or not _gc_workload_is_dead(current_lease, deadline=deadline)):
                return
            marker_path = _slot_marker(slot)
            if marker_path is None or marker_path.is_symlink():
                return
            try:
                marker = read_json(marker_path)
            except (OSError, ValueError):
                return
            if (not isinstance(marker, dict) or marker.get("state") != "free"
                    or marker.get("lease_id") != current_lease.get("lease_id")):
                return
            basename = current_lease.get("checkout_basename", "")
            if (marker.get("checkout_basename", basename) != basename
                    or not isinstance(basename, str) or basename in {".", ".."}
                    or "/" in basename or "\\" in basename):
                return
            current_checkout = slot / basename if basename else slot
            if (current_checkout != checkout or not current_checkout.exists()
                    or current_checkout.is_symlink()):
                return
            current_warm_base = warm_base(marker, current_checkout)
            if expected_warm_base is None:
                if current_warm_base is not None:
                    return
            elif current_warm_base != expected_warm_base:
                return
            if time.monotonic() >= deadline:
                return
            intruders = cwd_guard.intruders([current_checkout], candidate=True)
            if intruders is None or intruders:
                return
            if apply:
                if time.monotonic() >= deadline:
                    return
                intruders = cwd_guard.intruders([current_checkout])
                if (intruders is None or intruders
                        or not _gc_holder_unlocked(run)
                        or not _gc_workload_is_dead(
                            current_lease, deadline=deadline,
                        )):
                    return
            freed, complete = _gc_prune_target(
                current_checkout, apply=apply, budget=budget, deadline=deadline,
                preserve_root_names=("retained",) if current_checkout == slot else (),
            )
            if freed or not complete:
                rows.append({"class": "ELIGIBLE" if freed else "BUDGET",
                             "gc_class": "checkout", "bytes": freed,
                             "path": str(current_checkout)})
        finally:
            slot_lock.close()

    if (seats_root.is_dir() and not seats_root.is_symlink()
            and meta_root.is_dir() and not meta_root.is_symlink()):
        for slot in sorted(seats_root.iterdir()):
            if time.monotonic() >= deadline or budget[0] <= 0:
                break
            if slot.is_dir() and not slot.is_symlink():
                lock_path = meta_root / (slot.name + ".lock")
                if lock_path.is_symlink():
                    continue
                try:
                    slot_lock = try_lock(lock_path)
                except OSError:
                    continue
                if slot_lock is None:
                    continue
                try:
                    rows.extend(_gc_prune_trash(
                        _gc_trash_parent(slot), gc_class="checkout", apply=apply,
                        budget=budget, deadline=deadline,
                    ))
                finally:
                    slot_lock.close()
    for run in iter_run_dirs(managed):
        if time.monotonic() >= deadline or budget[0] <= 0:
            break
        try:
            lease = _read_run_lease(run)
        except (OSError, ValueError):
            continue
        if (not isinstance(lease, dict) or lease.get("repo") != repo
                or not _released_run_is_gc_ready(
                    run, lease, finished_at, now)
                or not _gc_workload_is_dead(lease, deadline=deadline)):
            continue
        slot_text = lease.get("slot")
        if not isinstance(slot_text, str) or not Path(slot_text).is_absolute():
            continue
        slot = Path(slot_text)
        if (slot.parent != seats_root or slot.is_symlink()
                or not re.fullmatch(r"s-[0-9]{2,}", slot.name)):
            continue
        marker_path = _slot_marker(slot)
        if marker_path is None or marker_path.is_symlink():
            continue
        try:
            marker = read_json(marker_path)
        except (OSError, ValueError):
            continue
        if (not isinstance(marker, dict) or marker.get("state") != "free"
                or marker.get("lease_id") != lease.get("lease_id")):
            continue
        basename = lease.get("checkout_basename", "")
        if (not isinstance(basename, str) or basename in {".", ".."}
                or "/" in basename or "\\" in basename
                or marker.get("checkout_basename", basename) != basename):
            continue
        checkout = slot / basename if basename else slot
        recorded_base = warm_base(marker, checkout)
        if recorded_base is not None:
            minted_at = marker.get("seat_minted_at")
            if isinstance(minted_at, bool) or not isinstance(minted_at, (int, float)):
                minted_at = 0
            warm.append((minted_at, slot.name, run, lease, slot, checkout, recorded_base))
            continue
        retire(run, lease, slot, checkout)
    if warm and time.monotonic() < deadline and budget[0] > 0:
        plain_bytes = _plain_seat_bytes(
            seats_root.parent / "bases",
            {item[6] for item in warm},
            deadline,
        )
        cap = warm_seat_cap(plain_bytes)
        warm.sort()
        excess = warm[:len(warm) - cap] if len(warm) > cap else []
        for _minted, _name, run, lease, slot, checkout, base in excess:
            if time.monotonic() >= deadline or budget[0] <= 0:
                break
            retire(run, lease, slot, checkout, expected_warm_base=base)
    return rows

def gc_managed_runs(managed, request, apply, *, deadline=None,
                    byte_budget=None, operator_pass=False):
    """One bounded node pass for released payloads, checkouts, bases, and bodies."""
    managed = Path(managed)
    pass_seconds = (GC_OPERATOR_REPO_PASS_SECONDS if operator_pass
                    else GC_PASS_DEADLINE_SECONDS)
    caller_deadline = deadline is not None
    deadline = deadline or time.monotonic() + pass_seconds
    pass_budget = GC_PASS_MAX_BYTES if byte_budget is None else max(0, int(byte_budget))
    budget = [pass_budget]
    repo_gc_budget = [pass_budget]
    # Checkouts and repo/base GC each retain the 2 GiB class cap; separate
    # budgets intentionally double the maximum per-pass byte allowance.
    repo_rows = []
    repack_pass_extension = False
    repos_root = managed / "repos"
    if repos_root.is_dir() and not repos_root.is_symlink():
        repo_roots = sorted(repos_root.iterdir())
        # This scan only reserves time; pack count and budget are checked again
        # under pool.lock before a repack starts.
        repack_due_any = apply and any(
            not repo_root.is_symlink()
            and not (repo_root / "mirror.git").is_symlink()
            and _mirror_pack_count(repo_root / "mirror.git") > MIRROR_PACK_REPACK_THRESHOLD
            for repo_root in repo_roots
        )
        repack_pass_extension = repack_due_any and not caller_deadline
        if repack_pass_extension:
            deadline += MIRROR_GC_TIMEOUT_SECONDS
        cursor_path = managed / ".remote-ci-run-gc-cursor"
        cursor_repo = None
        cursor_state = None
        if not cursor_path.is_symlink():
            try:
                cursor_state = read_json(cursor_path)
            except (OSError, ValueError):
                cursor_state = None
            if isinstance(cursor_state, dict):
                candidate = cursor_state.get("last_repo")
                if isinstance(candidate, str):
                    cursor_repo = candidate
        cursor_index = next(
            (index for index, repo_root in enumerate(repo_roots)
             if repo_root.name == cursor_repo),
            None,
        )
        if cursor_index is not None:
            repo_roots = repo_roots[cursor_index + 1:] + repo_roots[:cursor_index + 1]
        for repo_root in repo_roots:
            if (repo_root.is_symlink() or not repo_root.is_dir()
                    or not (repo_root / "mirror.git").is_dir()
                    or not (repo_root / "pool.lock").is_file()):
                continue
            repo = repo_root.name
            repack_due = (
                apply
                and _mirror_pack_count(repo_root / "mirror.git")
                > MIRROR_PACK_REPACK_THRESHOLD
            )
            now = time.monotonic()
            budget_exhausted = budget[0] <= 0 and repo_gc_budget[0] <= 0
            if now >= deadline or budget_exhausted:
                reason = ("pass-budget-expired-before-repo" if now >= deadline
                          else "byte-budget-exhausted-before-repo")
                print(
                    f"remote-ci-run-gc repo={repo} status=SKIPPED reason={reason}",
                    file=sys.stderr, flush=True,
                )
                repo_rows.append({"class": "SKIPPED", "gc_class": "repo",
                                  "bytes": 0, "path": str(repo_root),
                                  "reason": reason})
                continue
            repo_step = (GC_OPERATOR_STEP_SECONDS if operator_pass
                         else GC_PASS_DEADLINE_SECONDS)
            if operator_pass and repack_due:
                repo_step += MIRROR_GC_TIMEOUT_SECONDS
            if operator_pass:
                repo_deadline = min(deadline, now + repo_step)
            elif repack_due:
                # Mirror repacks need their own maintenance window; the pass
                # deadline already includes any permitted extension.
                repo_deadline = deadline
            else:
                repo_deadline = min(deadline, now + repo_step)
            if repo_deadline - now < 0.1:
                reason = "pass-budget-expired-before-repo"
                print(
                    f"remote-ci-run-gc repo={repo} status=SKIPPED reason={reason}",
                    file=sys.stderr, flush=True,
                )
                repo_rows.append({"class": "SKIPPED", "gc_class": "repo",
                                  "bytes": 0, "path": str(repo_root),
                                  "reason": reason})
                continue
            checkout_budget = budget if apply else budget.copy()
            repo_budget = repo_gc_budget if apply else repo_gc_budget.copy()
            # Checkout reclamation and base/seat reclamation have separate
            # budgets so checkout bytes cannot starve base retirement.
            repo_report = repo_rows if apply else []
            repo_complete = False
            try:
                if apply:
                    try:
                        write_json(cursor_path, {"last_repo": repo})
                    except OSError as exc:
                        reason = f"{type(exc).__name__}: {exc}"
                        print(
                            f"remote-ci-run-gc repo={repo} cursor=UNKNOWN "
                            f"reason={reason}",
                            file=sys.stderr, flush=True,
                        )
                        repo_rows.append({
                            "class": "UNKNOWN", "gc_class": "repo-cursor",
                            "bytes": 0, "path": str(cursor_path),
                            "reason": reason,
                        })
                # Admission takes slot.lock before prepare_slot takes pool.lock.
                # Finish slot-locked checkout GC before entering the pool lock.
                checkout_started = time.monotonic()
                if repack_due:
                    premaintenance_budget = (
                        GC_OPERATOR_STEP_SECONDS if operator_pass
                        else GC_PASS_DEADLINE_SECONDS
                    )
                    checkout_budget_seconds = max(0.0, min(
                        premaintenance_budget / 2,
                        repo_deadline - checkout_started - MIRROR_GC_TIMEOUT_SECONDS,
                    ))
                    checkout_deadline = checkout_started + checkout_budget_seconds
                else:
                    checkout_deadline = checkout_started + max(
                        0.0, (repo_deadline - checkout_started) / 2,
                    )
                cwd_guard = _CwdSnapshotGuard(deadline=checkout_deadline)
                try:
                    repo_report.extend(_gc_released_checkouts(
                        managed, repo, checkout_budget, checkout_deadline,
                        apply=apply, cwd_guard=cwd_guard,
                    ))
                except SetupDeadlineExceeded as exc:
                    repo_rows.append({"class": "UNKNOWN", "gc_class": "checkout",
                                      "bytes": 0, "path": str(repo_root),
                                      "reason": str(exc)})
                with _repo_pool_lock(managed, repo, deadline=repo_deadline) as (
                        locked_root, lock_fd):
                    collect_mirror = (
                        apply and _mirror_pack_count(locked_root / "mirror.git")
                        > MIRROR_PACK_REPACK_THRESHOLD
                    )
                    result = _repo_gc_locked(
                        managed, repo, locked_root, locked_root / "mirror.git", lock_fd,
                        deadline=repo_deadline, apply=apply, budget=repo_budget,
                        collect_mirror=collect_mirror,
                    )
                    repo_report.extend(result.get("rows", []))
                    result_status = result.get("status")
                    repo_complete = result_status == "complete"
                    if repo_complete:
                        print(
                            f"remote-ci-run-gc repo={repo} status=OK",
                            file=sys.stderr, flush=True,
                        )
                    elif result_status == "recovered":
                        reason = "mirror-artifact-recovered; ref retirement not run"
                        print(
                            f"remote-ci-run-gc repo={repo} status=ERROR "
                            f"reason={reason}", file=sys.stderr, flush=True,
                        )
                        repo_rows.append({"class": "UNKNOWN", "gc_class": "repo",
                                          "bytes": 0, "path": str(repo_root),
                                          "reason": reason})
                    elif (result_status == "skipped"
                            and result.get("reason") in {
                                "pass-budget-expired-before-repo",
                                "repo-gc-budget-expired",
                                "gc-time-budget-exhausted",
                            }):
                        reason = result.get("reason", result.get("status"))
                        print(
                            f"remote-ci-run-gc repo={repo} status=SKIPPED "
                            f"reason={reason}", file=sys.stderr, flush=True,
                        )
                        repo_rows.append({"class": "SKIPPED", "gc_class": "repo",
                                          "bytes": 0, "path": str(repo_root),
                                          "reason": reason})
                    else:
                        reason = result.get("reason", result_status)
                        print(
                            f"remote-ci-run-gc repo={repo} status=ERROR "
                            f"reason={reason}", file=sys.stderr, flush=True,
                        )
                        repo_rows.append({"class": "UNKNOWN", "gc_class": "repo",
                                          "bytes": 0, "path": str(repo_root),
                                          "reason": reason})
                    if not apply and repo_complete:
                        repo_rows.extend(repo_report)
                        budget[0] = checkout_budget[0]
                        repo_gc_budget[0] = repo_budget[0]
                _append_mirror_pack_alarm(repo_rows, repo_root / "mirror.git")
            except SetupDeadlineExceeded:
                reason = "repo-gc-budget-expired"
                print(
                    f"remote-ci-run-gc repo={repo} status=SKIPPED reason={reason}",
                    file=sys.stderr, flush=True,
                )
                repo_rows.append({"class": "SKIPPED", "gc_class": "repo",
                                  "bytes": 0, "path": str(repo_root),
                                  "reason": reason})
            except Exception as exc:
                reason = str(exc)
                print(
                    f"remote-ci-run-gc repo={repo} status=ERROR "
                    f"reason={type(exc).__name__}: {reason}",
                    file=sys.stderr, flush=True,
                )
                repo_rows.append({"class": "UNKNOWN", "gc_class": "repo",
                                  "bytes": 0, "path": str(repo_root),
                                  "reason": reason})
    rows = _gc_released_run_payloads(
        managed, apply, deadline=deadline, budget=budget,
    )
    rows.extend(repo_rows)
    # Keep checkout and payload cleanup first. Operator and repack passes give
    # the body census its usual independent slice after the repo window.
    body_deadline = (
        time.monotonic() + (
            GC_OPERATOR_STEP_SECONDS if operator_pass else GC_PASS_DEADLINE_SECONDS
        )
        if operator_pass or repack_pass_extension else deadline
    )
    rows.extend(gc_run_bodies(
        managed, request, apply, cap_deletions=True,
        deadline=body_deadline, budget=budget,
    ))
    return rows


def _gc_managed_runs_if_due(managed):
    stamp = Path(managed) / ".remote-ci-run-gc"
    lock = try_lock(Path(managed) / ".remote-ci-run-gc.lock")
    if lock is None:
        return []
    try:
        now = time.time()
        try:
            last_run = stamp.stat().st_mtime
        except FileNotFoundError:
            last_run = None
        if (last_run is not None
                and now - last_run < REMOTE_CI_RUN_GC_INTERVAL_SECONDS):
            return []
        freed = {}
        failures = []
        try:
            rows = gc_managed_runs(
                managed, {}, True,
            )
            failures = [
                {key: row.get(key) for key in ("gc_class", "path", "reason")}
                for row in rows if row.get("class") == "UNKNOWN"
            ]
            alarms = [
                {key: row.get(key) for key in ("gc_class", "path", "reason")}
                for row in rows if row.get("class") == "ALARM"
            ]
            for row in rows:
                if row.get("class") not in {"ELIGIBLE", "SCRATCH"}:
                    continue
                gc_class = row.get("gc_class", "other")
                freed[gc_class] = freed.get(gc_class, 0) + int(row.get("bytes", 0))
        except Exception as exc:
            failures.append(f"{type(exc).__name__}:{exc}")
            alarms = []
        stamp_body = {"time": now, "freed_bytes": freed, "errors": failures}
        if alarms:
            stamp_body["pack_alarms"] = alarms
        write_json(stamp, stamp_body)
        os.utime(stamp, (now, now))
        events = [(None, "gc-error=" + json.dumps(failures, sort_keys=True))] \
            if failures else []
        if alarms:
            events.append((None, "gc-alarm=" + json.dumps(alarms, sort_keys=True)))
        if freed:
            events.append((None, "gc-freed=" + json.dumps(freed, sort_keys=True)))
        return events
    except Exception as exc:
        return [(None, f"gc-error={type(exc).__name__}:{exc}")]
    finally:
        lock.close()


def _set_confirmed_basis(mirror, sha, *, env=None, run=None, deadline=None, lock_fd=None):
    if not _mirror_has_commit(mirror, sha, env=env, run=run,
                              deadline=deadline, lock_fd=lock_fd):
        return False
    _update_pool_ref(mirror, "refs/goalflight/remote-ci/basis", sha,
                     env=env, run=run, deadline=deadline, lock_fd=lock_fd)
    return True

def _begin_finalization(run, state):
    if (state.get("phase") == "finalization"
            and isinstance(state.get("phase_deadline_epoch"), (int, float))):
        return
    started_at = time.time()
    state["phase"] = "finalization"
    state["phase_started_at"] = started_at
    state["phase_deadline_epoch"] = started_at + FINALIZATION_MAX_S
    write_json(Path(run) / "lease.json", state)


def _reap_holder_children():
    """Reap every exited child without waiting for any live workload."""
    while True:
        try:
            pid, _status = os.waitpid(-1, os.WNOHANG)
        except InterruptedError:
            continue
        except ChildProcessError:
            return
        if pid == 0:
            return


def _publish_finalization_bound_result(run, state, *, workload_gone=False):
    """Publish a terminal result once an exited workload outlives finalization."""
    deadline = state.get("phase_deadline_epoch")
    if (state.get("phase") != "finalization"
            or isinstance(deadline, bool)
            or not isinstance(deadline, (int, float))
            or time.time() < deadline):
        return False
    exit_code = state.get("exit_code")
    exit_collected = (
        state.get("exit_known") is True
        and isinstance(exit_code, int)
        and not isinstance(exit_code, bool)
    )
    if not exit_collected and not workload_gone:
        return False

    latched = state.get("memory_limit_latched") is True
    pending = state.get("pending_result")
    result = (
        dict(pending) if isinstance(pending, dict) and pending.get("status")
        else _terminal_result(state)
    )
    result_path = Path(run) / "result.json"
    if not latched and result_path.is_file():
        try:
            existing = read_json(result_path)
        except (OSError, ValueError, TypeError):
            existing = None
        if isinstance(existing, dict):
            result = existing
    if not latched:
        result["reason"] = "finalization-bound-exceeded"
    result["finalization_bound_exceeded"] = True
    state["finalization_bound_exceeded"] = True
    if not state.get("release_reason"):
        state["release_reason"] = "finalization-bound-exceeded"
    state["pending_result"] = result
    _remember_identity(run, state)
    write_json(result_path, result)
    return True

def _publish_terminal_result(managed, run, state, pending, *, on_clear=None):
    if state.get("memory_limit_latched") is True:
        pending = state["pending_result"]
    else:
        state["pending_result"] = pending
    _remember_identity(run, state)
    _begin_finalization(run, state)
    cleared = (clear_tree(managed, state, run, on_step=on_clear) if on_clear
               else clear_tree(managed, state, run))
    if not cleared:
        return False
    if state.get("memory_limit_latched") is True:
        pending = state["pending_result"]
    write_json(Path(run) / "result.json", pending)
    return True

def _validated_seat_sibling_links(value, checkout_basename):
    if value is None:
        value = {}
    if not isinstance(value, dict):
        raise SeatSetupFailure("seat sibling link configuration must be an object")
    links = {}
    for name, target in value.items():
        if (not isinstance(name, str) or not name or name in {".", "..", "retained"}
                or "/" in name or "\\" in name):
            raise SeatSetupFailure("seat sibling link names must be safe path components")
        if name == checkout_basename:
            raise SeatSetupFailure("seat sibling link name conflicts with checkout")
        if (not isinstance(target, str) or not target or "\x00" in target
                or not Path(target).is_absolute()):
            raise SeatSetupFailure(f"seat sibling link {name!r} target must be absolute")
        links[name] = target
    if links and not checkout_basename:
        raise SeatSetupFailure("seat sibling links require checkout_basename")
    return links


def _install_seat_sibling_links(slot, links, checkout_basename):
    links = _validated_seat_sibling_links(links, checkout_basename)
    slot = Path(slot)
    for name, target in links.items():
        path = slot / name
        if path.is_symlink():
            if os.readlink(path) == target:
                continue
            path.unlink()
        elif path.exists():
            raise SeatSetupFailure(f"seat sibling link path {name!r} conflicts with existing data")
        path.symlink_to(target, target_is_directory=True)


def _mint_seat_from_base(
    generation, slot, mirror, sha, *, checkout_basename, env=None, run=None,
    deadline=None, lock_fd=None,
):
    """Clone and initialize a seat from the base built at its requested SHA."""
    slot = Path(slot)
    if Path(generation).name.lower() != sha.lower():
        raise SeatSetupFailure("base generation does not match the requested commit")
    method = _clone_base_generation(
        generation, slot, env=env, checkout_basename=checkout_basename,
        run=run, deadline=deadline, lock_fd=lock_fd,
    )
    checkout = slot / checkout_basename if checkout_basename else slot
    if not _initialize_seat_git(
            checkout, mirror, sha, env=env, run=run, deadline=deadline,
            lock_fd=lock_fd):
        _move_seat_checkout_to_trash(
            slot, checkout_basename, deadline=deadline or time.monotonic() + 30,
        )
        raise SeatSetupFailure("fresh copy-on-write seat Git setup failed")
    if not _seat_matches_fresh_checkout(
            checkout, env=env, run=run, deadline=deadline, lock_fd=lock_fd):
        _move_seat_checkout_to_trash(
            slot, checkout_basename, deadline=deadline or time.monotonic() + 30,
        )
        raise SeatSetupFailure("fresh copy-on-write seat does not match its commit")
    return method


def prepare_slot(
    managed, repo, slot, sha, *, checkout_basename="", repo_url="",
    source_bundle="", candidate_sha=None, base_overlays=(),
    seat_sibling_links=None, env=None, run=None, lease_path=None, deadline=None,
):
    """Update a persistent seat, minting it from a CoW base when needed."""
    _check_setup_deadline(run, deadline)
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha):
        return False
    lease_ref_prefix = None
    if lease_path is not None:
        lease_id = Path(lease_path).parent.name
        if not re.fullmatch(r"[0-9a-f]{32}", lease_id):
            return False
        lease_ref_prefix = f"refs/goalflight/remote-ci/leases/{lease_id}"
    elif run is not None and re.fullmatch(r"[0-9a-f]{32}", Path(run).name):
        lease_ref_prefix = f"refs/goalflight/remote-ci/leases/{Path(run).name}"
    commits = [("base", sha)]
    if candidate_sha is not None:
        if (not isinstance(candidate_sha, str)
                or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", candidate_sha)):
            return False
        commits.append(("candidate", candidate_sha))
    repo = safe_repo(repo)
    slot = Path(slot)
    seat_sibling_links = _validated_seat_sibling_links(
        seat_sibling_links, checkout_basename,
    )
    seats_root = Path(managed) / "repos" / repo / "seats"
    checkout_basename = str(checkout_basename or "")
    if seats_root.is_symlink():
        raise SeatSetupFailure("seat root is a symlink")
    if (slot.parent != seats_root or not re.fullmatch(r"s-[0-9]{2,}", slot.name)
            or checkout_basename in {".", ".."} or "/" in checkout_basename
            or "\\" in checkout_basename):
        return False
    if slot.is_symlink():
        raise SeatSetupFailure("seat path is a symlink")
    seats_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    _check_setup_deadline(run, deadline)
    trash_root = _gc_trash_parent(slot)
    if trash_root.is_symlink():
        print(
            f"remote-ci seat trash cleanup skipped for symlink: {trash_root}",
            file=sys.stderr, flush=True,
        )
    elif trash_root.exists():
        try:
            if not trash_root.is_dir():
                raise NotADirectoryError(str(trash_root))
            trash_children = list(trash_root.iterdir())
        except OSError as exc:
            print(
                f"remote-ci seat trash cleanup failed for {trash_root}: {exc}",
                file=sys.stderr, flush=True,
            )
        else:
            for child in trash_children:
                try:
                    _remove_setup_tree(child, run=None, deadline=None)
                except OSError as exc:
                    print(
                        f"remote-ci seat trash cleanup failed for {child}: {exc}",
                        file=sys.stderr, flush=True,
                    )
    with _repo_pool_lock(managed, repo, run=run, deadline=deadline) as (repo_root, lock_fd):
        mirror = _ensure_mirror(repo_root, env=env, run=run,
                                deadline=deadline, lock_fd=lock_fd)
        bases = repo_root / "bases"
        bases.mkdir(parents=True, exist_ok=True, mode=0o700)
        if bases.is_symlink():
            raise ValueError("base generations path must not be a symlink")
        try:
            if source_bundle:
                bundle = Path(source_bundle)
                if run is not None and bundle.resolve(strict=False).parent != Path(run).resolve():
                    return False
                try:
                    if not _verify_mirror_bundle(
                            mirror, bundle, env=env, run=run,
                            deadline=deadline, lock_fd=lock_fd):
                        return False
                    for role, commit in commits:
                        ref = f"{lease_ref_prefix}/{role}" if lease_ref_prefix else None
                        if _mirror_has_commit(
                                mirror, commit, env=env, run=run,
                                deadline=deadline, lock_fd=lock_fd):
                            if ref is not None:
                                _update_pool_ref(
                                    mirror, ref, commit.lower(), env=env, run=run,
                                    deadline=deadline, lock_fd=lock_fd,
                                )
                            continue
                        if ref is not None:
                            _retire_pool_ref_target(
                                mirror, ref, env=env, run=run,
                                deadline=deadline, lock_fd=lock_fd,
                            )
                        if not _fetch_mirror_bundle_commit(
                                mirror, bundle, commit, ref, env=env, run=run,
                                deadline=deadline, lock_fd=lock_fd):
                            return False
                finally:
                    bundle.unlink(missing_ok=True)
            else:
                for role, commit in commits:
                    ref = f"{lease_ref_prefix}/{role}" if lease_ref_prefix else None
                    if _mirror_has_commit(mirror, commit, env=env, run=run,
                                          deadline=deadline, lock_fd=lock_fd):
                        if ref is not None:
                            _update_pool_ref(
                                mirror, ref, commit.lower(), env=env, run=run,
                                deadline=deadline, lock_fd=lock_fd,
                            )
                        continue
                    if not repo_url:
                        return False
                    fetch_refspec = f"+{commit}:{ref}" if ref is not None else commit
                    if ref is not None:
                        _retire_pool_ref_target(
                            mirror, ref, env=env, run=run,
                            deadline=deadline, lock_fd=lock_fd,
                        )
                    fetched = _pool_git(
                        mirror, ["fetch", "--no-tags", repo_url, fetch_refspec],
                        env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                    )
                    if fetched.returncode != 0:
                        return False
            if not _set_confirmed_basis(mirror, sha, env=env, run=run,
                                        deadline=deadline, lock_fd=lock_fd):
                return False
            sha = sha.lower()
            current_path = bases / "current"
            current_commit = None
            if current_path.is_symlink():
                return False
            if current_path.exists():
                try:
                    candidate = current_path.read_text(encoding="ascii").strip().lower()
                except OSError:
                    return False
                if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", candidate):
                    return False
                current_generation = bases / candidate
                if (not current_generation.is_symlink()
                        and current_generation.is_dir()
                        and _current_base_format(current_generation)):
                    current_commit = candidate
            marker_path = _slot_marker(slot)
            marker_state = {}
            if marker_path is not None and marker_path.exists():
                if marker_path.is_symlink():
                    return False
                try:
                    marker_state = read_json(marker_path)
                except (OSError, ValueError):
                    return False
                if not isinstance(marker_state, dict):
                    return False
                if (lease_path is not None
                        and marker_state.get("lease_id") != Path(lease_path).parent.name):
                    return False
            checkout = _seat_checkout_path(slot, checkout_basename)
            if checkout is None or checkout.is_symlink():
                checkout = slot / checkout_basename if checkout_basename else slot
            recorded_base = marker_state.get("mint_base_commit")
            if recorded_base is None:
                recorded_base = _seat_checkout_head(checkout)
            if (not isinstance(recorded_base, str)
                    or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", recorded_base)):
                recorded_base = None
            else:
                recorded_base = recorded_base.lower()
            recorded_generation = bases / recorded_base if recorded_base else None
            checkout_usable = (
                not checkout.is_symlink() and checkout.is_dir()
                and not (checkout / ".git").is_symlink()
                and (checkout / ".git").is_dir()
                and _seat_checkout_head(checkout) is not None
            )
            current_lease_method = None
            if lease_path is not None:
                try:
                    current_lease = read_json(Path(lease_path))
                except (OSError, ValueError):
                    current_lease = None
                if isinstance(current_lease, dict):
                    current_lease_method = current_lease.get("seat_checkout_method")
            existing_seat = checkout_usable or recorded_base is not None
            needs_mint = (
                not checkout_usable or recorded_base is None
                or recorded_generation is None
                or recorded_generation.is_symlink()
                or not _current_base_format(recorded_generation)
                or marker_state.get("mint_base_format") != MINT_BASE_FORMAT
                or (existing_seat and recorded_base != sha)
                or (lease_path is not None
                    and current_lease_method != "apfs-clone")
                or (lease_path is None and existing_seat)
            )
            checkout_method = "apfs-clone"
            minted_at = marker_state.get("seat_minted_at")
            if (isinstance(minted_at, bool)
                    or not isinstance(minted_at, (int, float))):
                minted_at = None
            aged_out = (not needs_mint and (
                minted_at is None
                or time.time() - minted_at >= SEAT_MINT_BASE_MAX_AGE_SECONDS
            ))
            needs_mint = needs_mint or aged_out
            if not needs_mint and (
                    _seat_checkout_head(checkout) != sha
                    or not _seat_matches_fresh_checkout(
                        checkout, env=env, run=run, deadline=deadline,
                        lock_fd=lock_fd)):
                needs_mint = True
            if needs_mint:
                mint_base_commit = sha
                generation = _build_base_generation(
                    mirror, bases, mint_base_commit, checkout_basename,
                    env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                    refresh=aged_out and mint_base_commit == recorded_base,
                )
                _update_pool_ref(
                    mirror,
                    f"refs/goalflight/remote-ci/base-generations/{mint_base_commit}",
                    mint_base_commit, env=env, run=run, deadline=deadline,
                    lock_fd=lock_fd,
                )
                if current_commit != mint_base_commit:
                    _write_current_base(bases, mint_base_commit, run=run,
                                        deadline=deadline)
                if not _move_seat_checkout_to_trash(
                        slot, checkout_basename,
                        deadline=deadline or time.monotonic() + 30):
                    return False
                checkout_method = _mint_seat_from_base(
                    generation, slot, mirror, sha,
                    checkout_basename=checkout_basename,
                    env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                )
                checkout = slot / checkout_basename if checkout_basename else slot
                minted_at = time.time()
            elif minted_at is None:
                minted_at = time.time()
            seat_base_commit = sha if needs_mint else recorded_base
            if checkout_basename:
                for child in slot.iterdir():
                    _check_setup_deadline(run, deadline)
                    if child.name in {
                            checkout_basename, "retained", GC_TRASH_NAME}:
                        continue
                    if child.is_symlink() or not child.is_dir():
                        child.unlink()
                    else:
                        _remove_setup_tree(child, run=run, deadline=deadline)
            if base_overlays:
                _install_base_overlays(
                    slot, base_overlays, checkout_basename=checkout_basename,
                    env=env, run=run, deadline=deadline, lock_fd=lock_fd,
                )
            if not _record_seat_base(
                    slot, lease_path, checkout_basename, seat_base_commit,
                    minted_at):
                return False
            if lease_path is not None:
                lease = read_json(Path(lease_path))
                if not isinstance(lease, dict):
                    raise ValueError("seat checkout lease is unreadable")
                lease["base_generation"] = str(bases / seat_base_commit)
                lease["base_commit"] = sha
                lease["mint_base_commit"] = seat_base_commit
                lease["workload_commit"] = sha
                lease["seat_checkout_method"] = checkout_method
                write_json(Path(lease_path), lease)
                if not _fsync_file(Path(lease_path)):
                    raise RuntimeError("seat checkout method could not be made durable")
            _install_seat_sibling_links(
                slot, seat_sibling_links, checkout_basename,
            )
            _repo_gc_locked(managed, repo, repo_root, mirror, lock_fd,
                            env=env, run=run, deadline=deadline)
            return True
        except SetupFailure:
            raise
        except (OSError, RuntimeError, ValueError, TimeoutError):
            return False


def _bundle_basis_prerequisite(mirror, commit, *, deadline, lock_fd):
    if not _mirror_has_commit(mirror, commit, deadline=deadline, lock_fd=lock_fd):
        return None
    details = _pool_git(
        mirror, ["show", "-s", "--format=%s%x00%P", commit],
        deadline=deadline, lock_fd=lock_fd,
    )
    if details.returncode != 0:
        return None
    subject, separator, parent_text = details.stdout.partition("\0")
    if not separator or subject.strip() != "Remote CI worktree snapshot":
        return commit.lower()
    parents = parent_text.strip().split()
    if not parents:
        return None
    source_commit = parents[0].lower()
    if not _mirror_has_commit(
            mirror, source_commit, deadline=deadline, lock_fd=lock_fd):
        return None
    return source_commit


def _verify_mirror_bundle(mirror, bundle, *, env=None, run=None, deadline=None,
                          lock_fd=None):
    verified = _pool_git(
        mirror, ["bundle", "verify", str(bundle)], env=env, run=run,
        deadline=deadline, lock_fd=lock_fd,
    )
    return verified.returncode == 0


def _fetch_mirror_bundle_commit(mirror, bundle, commit, ref=None, *, env=None,
                                run=None, deadline=None, lock_fd=None):
    refspec = f"+{commit}:{ref}" if ref is not None else commit
    fetched = _pool_git(
        mirror, ["fetch", "--no-tags", str(bundle), refspec], env=env,
        run=run, deadline=deadline, lock_fd=lock_fd,
    )
    return fetched.returncode == 0


def _rsync_upload(managed, source_id):
    if not isinstance(source_id, str) or not re.fullmatch(r"[0-9a-f]{32}", source_id):
        raise ValueError("invalid rsync upload id")
    upload = managed / "uploads" / source_id
    if upload.is_symlink() or not upload.is_dir():
        raise ValueError("rsync upload is unavailable")
    metadata = read_json(upload / "upload-start.json")
    if (not isinstance(metadata, dict) or metadata.get("rsync_upload") is not True
            or metadata.get("lease_id") != source_id):
        raise ValueError("upload does not hold rsync source")
    return upload


def _rsync_basis_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", value):
        raise ValueError("invalid rsync basis commit")
    return value.lower()


def _rsync_source(managed, request):
    """Stage and verify an rsync checkout before accepting a CI ticket."""
    operation = request["operation"]
    if operation == "rsync-open":
        repo = safe_repo(request.get("repo"))
        uploads = managed / "uploads"
        uploads.mkdir(mode=0o700, exist_ok=True)
        upload = uploads / uuid.uuid4().hex
        upload.mkdir(mode=0o700)
        with try_lock(upload / "upload.lock"):
            write_json(upload / "upload-start.json", {
                "lease_id": upload.name,
                "repo": repo,
                "rsync_upload": True,
                "ticket_awake_started": awake_monotonic(),
                "ticket_boot_session": _boot_session_id(),
            })
        # openrsync protocol 29 splits --rsync-path on spaces. Give it
        # a single executable path and hold the upload lock through exec.
        receiver = upload / "receive"
        receiver.write_text(
            "#!/bin/sh\nexec " + shlex.join([
                sys.executable, "-c",
                "import fcntl,os,sys;"
                "f=open(sys.argv[1],'r+');"
                "fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);"
                "os.path.exists(os.path.join(os.path.dirname(sys.argv[1]),'source.json')) and sys.exit(2);"
                "os.set_inheritable(f.fileno(),True);"
                "os.execvp('rsync',['rsync',*sys.argv[2:]])",
                str(upload / "upload.lock"),
            ]) + ' "$@"\n',
            encoding="utf-8",
        )
        receiver.chmod(0o700)
        return {"source_id": upload.name, "directory": str(upload)}

    upload = _rsync_upload(managed, request.get("source_id"))
    with (upload / "upload.lock").open("r+") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if operation == "rsync-discard":
            shutil.rmtree(upload)
            return {}
        if (upload / "source.json").exists():
            raise ValueError("rsync source is already sealed")
        repo = safe_repo(request.get("repo"))
        checkout = upload / "checkout"
        deadline = time.monotonic() + _limit(
            request, "source_timeout", BUNDLE_TRANSFER_TIMEOUT_SECONDS, (int, float),
        )
        if operation == "rsync-prerequisites":
            commits = request.get("commits")
            if (not isinstance(commits, list) or not commits
                    or any(not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}", sha)
                           for sha in commits)):
                raise ValueError("invalid rsync prerequisite commits")
            with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
                mirror = repo_root / "mirror.git"
                bundle = upload / "source.bundle"
                repo_url = request.get("repo_url")
                if not bundle.exists() and repo_url:
                    for sha in commits:
                        if not _mirror_has_commit(mirror, sha, deadline=deadline, lock_fd=lock_fd):
                            _pool_git(
                                mirror, ["fetch", "--no-tags", "--", repo_url, sha],
                                deadline=deadline, lock_fd=lock_fd,
                            )
                missing = _rsync_missing_commits(mirror, upload, commits, deadline, lock_fd)
                for index, sha in enumerate(commits):
                    if sha not in missing:
                        _update_pool_ref(
                            mirror, f"refs/goalflight/remote-ci/leases/{upload.name}/rsync-ancestry/{index}",
                            sha, deadline=deadline, lock_fd=lock_fd,
                        )
                return {"missing": missing}
        if operation == "rsync-mint":
            with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
                mirror = repo_root / "mirror.git"
                basis = _rsync_basis_id(request.get("basis_commit"))
                if request.get("basis_negotiated") is True:
                    valid = _mirror_has_commit(mirror, basis, deadline=deadline, lock_fd=lock_fd)
                else:
                    valid = basis == _confirmed_bundle_basis_locked(
                        mirror, deadline, lock_fd,
                    )
                if not valid:
                    raise ValueError("confirmed rsync basis changed before mint")
                overlay = request.get("overlay_sha")
                if overlay is not None and not _mirror_has_commit(
                        mirror, overlay, deadline=deadline, lock_fd=lock_fd):
                    raise ValueError("rsync base test overlay requires candidate Git objects in the mirror")
                # Legacy helpers own rsync/current and rsync/.template as a pair.
                bases = repo_root / "rsync-templates"
                bases.mkdir(mode=0o700, exist_ok=True)
                if bases.is_symlink():
                    raise ValueError("rsync template path must not be a symlink")
                stamp = bases / "current"
                old_basis = stamp.read_text().strip() if stamp.is_file() else None
                template = _build_base_generation(
                    mirror, bases, basis, "", deadline=deadline, lock_fd=lock_fd,
                    retain_index=True,
                )
                if old_basis != basis:
                    _write_current_base(bases, basis, deadline=deadline)
                _run_clonefile_process(template, upload / "minted", deadline=deadline, lock_fd=lock_fd)
                shutil.copyfile(bases / f".{basis}.index", upload / "index")
            (upload / "basis").write_text(basis, encoding="ascii")
            if overlay is not None:
                (upload / "overlay").write_text(overlay, encoding="ascii")
            checkout.mkdir(mode=0o700)
            return {"basis_commit": basis}
        return _seal_rsync_source(managed, repo, upload, upload / "minted", request, deadline)


def _rsync_missing_commits(mirror, upload, parents, deadline, lock_fd):
    missing = [parent for parent in parents if not _mirror_has_commit(
        mirror, parent, deadline=deadline, lock_fd=lock_fd,
    )]
    bundle = upload / "source.bundle"
    ancestry_bundle_received = bundle.exists() or bundle.is_symlink()
    if ancestry_bundle_received:
        if bundle.is_symlink() or not bundle.is_file():
            raise ValueError("rsync ancestry bundle is not a regular file")
        if bundle.stat().st_size > MAX_SUBMIT_BUNDLE_BYTES:
            raise ValueError("rsync ancestry bundle exceeds the 512 MiB limit")
        if missing:
            heads = _pool_git(
                mirror, ["bundle", "list-heads", str(bundle)],
                deadline=deadline, lock_fd=lock_fd,
            )
            if heads.returncode != 0:
                raise ValueError("could not read rsync ancestry bundle refs")
            bundle_heads = {
                line.split(maxsplit=1)[0].lower()
                for line in heads.stdout.splitlines()
                if line.split(maxsplit=1)
            }
            if not set(missing) <= bundle_heads <= set(parents):
                raise ValueError("rsync ancestry bundle heads do not match commit parents")
            if not _verify_mirror_bundle(
                    mirror, bundle, deadline=deadline, lock_fd=lock_fd):
                raise ValueError("rsync ancestry bundle prerequisites are unavailable")
            for parent in missing:
                index = parents.index(parent)
                ref = (
                    f"refs/goalflight/remote-ci/leases/"
                    f"{upload.name}/rsync-ancestry/{index}"
                )
                if not _fetch_mirror_bundle_commit(
                        mirror, bundle, parent, ref,
                        deadline=deadline, lock_fd=lock_fd):
                    raise ValueError("could not import rsync ancestry bundle")
            bundle.unlink(missing_ok=True)
            missing = [parent for parent in parents if not _mirror_has_commit(
                mirror, parent, deadline=deadline, lock_fd=lock_fd,
            )]
        else:
            bundle.unlink(missing_ok=True)
    return missing


def _rsync_paths(upload, payload):
    """Legacy uploads carry deletions only. Enumerate only their isolated delta."""
    delta = upload / "delta-v1"
    legacy = upload / "deletions"
    old_format = legacy.exists()
    if delta.is_symlink() or legacy.is_symlink() or delta.exists() == old_format:
        raise ValueError("invalid rsync manifest")
    manifest = (legacy if old_format else delta).read_bytes()
    if manifest and not manifest.endswith(b"\0"):
        raise ValueError("unterminated rsync manifest")
    deleted, changed = [], []
    for row in manifest.split(b"\0")[:-1]:
        if old_format:
            deleted.append(row)
        elif row.startswith(b"D"):
            deleted.append(row[1:])
        elif row.startswith(b"M"):
            changed.append(row[1:])
        else:
            raise ValueError("unknown rsync manifest operation")
    if old_format:
        for parent, dirs, files in os.walk(payload):
            for name in list(dirs):
                if (Path(parent) / name).is_symlink():
                    dirs.remove(name)
                    files.append(name)
            changed.extend(os.fsencode((Path(parent) / name).relative_to(payload)) for name in files)
    return deleted, changed


def _rsync_leaf(root, raw):
    parts = os.fsdecode(raw).split("/")
    if any(part.lower() in {"", ".", "..", ".git"} for part in parts):
        raise ValueError("invalid rsync manifest path")
    parent = root
    for part in parts[:-1]:
        parent /= part
        if parent.is_symlink():
            raise ValueError("invalid rsync symlink ancestor")
    return parent / parts[-1]


def _seal_rsync_source(managed, repo, upload, checkout, request, deadline):
    sha, tree = request.get("sha"), request.get("tree")
    if not all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value)
               for value in (sha, tree)):
        raise ValueError("rsync source requires full commit and tree ids")
    commit = (upload / "commit").read_bytes()
    header, sep, _message = commit.partition(b"\n\n")
    headers = header.split(b"\n")
    if not sep or headers[0] != b"tree " + tree.encode("ascii"):
        raise ValueError("rsync commit metadata does not name expected tree")
    digest = hashlib.sha1(b"commit " + str(len(commit)).encode() + b"\0" + commit)
    if digest.hexdigest() != sha:
        raise ValueError("rsync commit metadata does not match claimed SHA")
    git_dir = checkout / ".git"
    if git_dir.is_symlink() or (git_dir.exists() and not git_dir.is_dir()):
        raise ValueError("rsync checkout Git metadata is unsafe")
    seal_state_path = upload / "rsync-seal-state.json"
    seal_state = None
    if git_dir.exists():
        if seal_state_path.is_symlink() or not seal_state_path.is_file():
            raise ValueError("rsync checkout contains uploaded Git metadata")
        try:
            seal_state = read_json(seal_state_path)
        except (OSError, ValueError, TypeError):
            raise ValueError("rsync seal state is invalid") from None
        git_dir_stat = git_dir.stat(follow_symlinks=False)
        if (not isinstance(seal_state, dict)
                or seal_state.get("source_id") != upload.name
                or seal_state.get("sha") != sha
                or seal_state.get("tree") != tree
                or seal_state.get("git_dir_device") != git_dir_stat.st_dev
                or seal_state.get("git_dir_inode") != git_dir_stat.st_ino):
            raise ValueError("rsync checkout contains uploaded Git metadata")
    elif seal_state_path.exists() or seal_state_path.is_symlink():
        raise ValueError("rsync seal state exists without Git metadata")

    mirror = managed / "repos" / repo / "mirror.git"
    env = _clean_git_environment()

    def git(*args, paths=None):
        def run(stdin):
            return _run_setup(
                ["git", "-C", str(checkout), "-c", "core.filemode=true",
                 "-c", "core.autocrlf=false", "-c", "core.symlinks=true",
                 "-c", "core.precomposeunicode=true", *args],
                env=env, deadline=deadline, stdin=stdin,
            )

        if paths is None:
            result = run(subprocess.DEVNULL)
        else:
            with tempfile.TemporaryFile(dir=upload) as manifest:
                for path in paths:
                    manifest.write(os.fsencode(path) + b"\0")
                manifest.seek(0)
                result = run(manifest)
        if result.returncode:
            detail = result.stderr.strip()
            if isinstance(detail, bytes):
                detail = detail.decode("utf-8", "replace")
            raise ValueError(detail or "could not verify rsync checkout")
        return result.stdout.strip()

    if seal_state is None:
        payload = upload / "checkout"
        if payload.is_symlink():
            raise ValueError("invalid rsync payload directory")
        if (payload / ".git").exists() or (payload / ".git").is_symlink():
            raise ValueError("rsync checkout contains uploaded Git metadata")
        git("init", "--quiet")
        git("config", "core.checkStat", "minimal")
        git("config", "core.trustctime", "false")
        alternate = git_dir / "objects" / "info" / "alternates"
        alternate.write_text(str(mirror / "objects") + "\n", encoding="utf-8")
        shutil.copyfile(upload / "index", git_dir / "index")
        deleted, changed = _rsync_paths(upload, payload)
        for raw in deleted:
            _check_setup_deadline(None, deadline)
            leaf = _rsync_leaf(checkout, raw)
            leaf.unlink()
            parent = leaf.parent
            while parent != checkout:
                try:
                    parent.rmdir()
                except OSError as exc:
                    if exc.errno != errno.ENOTEMPTY:
                        raise
                    break
                parent = parent.parent
        if deleted:
            git("update-index", "--force-remove", "-z", "--stdin", paths=deleted)

        payload_dirs = set()
        for raw in changed:
            _check_setup_deadline(None, deadline)
            source = _rsync_leaf(payload, raw)
            target = _rsync_leaf(checkout, raw)
            if not (source.is_symlink() or source.is_file()):
                raise ValueError("rsync checkout contains a missing or non-file entry")
            target.parent.mkdir(parents=True, exist_ok=True)
            source.replace(target)
            parent = source.parent
            while parent != payload:
                payload_dirs.add(parent)
                parent = parent.parent
        # A nonempty directory means the upload contained an unlisted file.
        for directory in sorted(payload_dirs, key=lambda path: len(path.parts), reverse=True):
            directory.rmdir()
        payload.rmdir()
        if changed:
            git("update-index", "--force-remove", "-z", "--stdin", paths=changed)
            git("update-index", "--add", "-z", "--stdin", paths=changed)
        actual = git("write-tree")
        if actual != tree:
            raise ValueError(f"rsync tree mismatch: expected {tree}, got {actual}")
        basis = (upload / "basis").read_text(encoding="ascii")
        attributes = _changed_base_checkout_paths(
            git_dir, basis, tree, env=env, run=None, deadline=deadline, lock_fd=None,
        )
        uploaded_attributes = _base_checkout_attributes(
            git_dir, tree, list(map(os.fsencode, changed)),
            env=env, run=None, deadline=deadline, lock_fd=None,
        )
        attributed_uploads = [
            path for path, values in uploaded_attributes.items()
            if any(value not in (b"unspecified", b"unset") for value in values)
        ]
        materialize = dict.fromkeys([*attributed_uploads, *attributes])
        if materialize:
            # Git skips entries whose stat data still matches, even with
            # --force. Recreate only paths that need checkout conversion.
            for path in materialize:
                _check_setup_deadline(None, deadline)
                (checkout / os.fsdecode(path)).unlink()
            git("checkout-index", "--force", "--index", "-z", "--stdin", paths=materialize)
    parents = [line[7:].decode("ascii") for line in headers if line.startswith(b"parent ")]
    shallow = False
    with _repo_pool_lock(managed, repo, deadline=deadline) as (_repo_root, lock_fd):
        ancestry_bundle_received = (upload / "source.bundle").exists()
        missing = _rsync_missing_commits(mirror, upload, parents, deadline, lock_fd)
        if missing:
            if not ancestry_bundle_received and _confirmed_bundle_basis_locked(
                    mirror, deadline, lock_fd) is not None:
                # The client uses the existing shallow bit to learn that a
                # bundle is needed, then calls rsync-seal again after upload.
                if seal_state is None:
                    git_dir_stat = git_dir.stat(follow_symlinks=False)
                    write_json(seal_state_path, {
                        "source_id": upload.name,
                        "sha": sha,
                        "tree": tree,
                        "git_dir_device": git_dir_stat.st_dev,
                        "git_dir_inode": git_dir_stat.st_ino,
                    })
                    if not _fsync_file(seal_state_path):
                        raise ValueError("rsync seal state could not be made durable")
                return {"source_id": upload.name, "shallow": True}
            # No mirror-known ancestry basis is the one supported last resort.
            shallow = True
        actual_sha = git("hash-object", "-w", "-t", "commit", str(upload / "commit"))
        if actual_sha != sha:
            raise ValueError("rsync commit identity mismatch")
        if not shallow:
            for index, parent in enumerate(parents):
                if not _mirror_has_commit(
                        mirror, parent, deadline=deadline, lock_fd=lock_fd):
                    raise ValueError("rsync source parent is missing after bundle import")
                ref = (
                    f"refs/goalflight/remote-ci/leases/"
                    f"{upload.name}/rsync-ancestry/{index}"
                )
                _update_pool_ref(
                    mirror, ref, parent, deadline=deadline, lock_fd=lock_fd,
                )
            if parents and not _set_confirmed_basis(
                    mirror, parents[0], deadline=deadline, lock_fd=lock_fd):
                raise ValueError("rsync source parent could not become the confirmed basis")
        else:
            (git_dir / "shallow").write_text(sha + "\n", encoding="ascii")
        git("update-ref", "--no-deref", "HEAD", sha)
        seal_state_path.unlink(missing_ok=True)
        checkout.rename(upload / "checkout")
        # Old admitters transfer pins using only the parent_commits list.
        if (upload / "overlay").is_file():
            overlay = (upload / "overlay").read_text(encoding="ascii")
            if overlay not in parents:
                parents.append(overlay)
        write_json(upload / "source.json", {
            "repo": repo, "request_id": request.get("request_id"),
            "arm": request.get("arm"), "sha": sha, "tree": tree,
            "shallow": shallow, "parent_commits": parents,
        })
    if shallow:
        print(
            "WARNING: remote-ci rsync snapshot history is shallow; "
            f"parent commits are unavailable for {request.get('request_id')}/"
            f"{request.get('arm')}",
            file=sys.stderr, flush=True,
        )
    return {"source_id": upload.name, "shallow": shallow}


def _take_rsync_source(managed, source_id, run, request, sha):
    upload = _rsync_upload(managed, source_id)
    with (upload / "upload.lock").open("r+") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        metadata = read_json(upload / "source.json")
        for key in ("repo", "request_id", "arm"):
            if metadata.get(key) != request.get(key):
                raise ValueError("rsync source belongs to a different request")
        if metadata.get("sha") != sha or (run / "rsync-checkout").exists():
            raise ValueError("rsync source does not match requested commit")
        if not isinstance(metadata.get("shallow"), bool):
            raise ValueError("rsync source history status is invalid")
        if not metadata["shallow"]:
            lease_id = request.get("lease_id")
            if not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id):
                raise ValueError("rsync source lease id is invalid")
            parents = metadata.get("parent_commits")
            if (not isinstance(parents, list)
                    or any(not isinstance(parent, str)
                           or not re.fullmatch(r"[0-9a-f]{40}", parent)
                           for parent in parents)):
                raise ValueError("rsync source ancestry is invalid")
            repo = safe_repo(metadata.get("repo"))
            deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
            with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
                mirror = repo_root / "mirror.git"
                for index, parent in enumerate(parents):
                    if not _mirror_has_commit(
                            mirror, parent, deadline=deadline, lock_fd=lock_fd):
                        raise ValueError("rsync source parent is no longer in the mirror")
                    source_ref = (
                        f"refs/goalflight/remote-ci/leases/"
                        f"{source_id}/rsync-ancestry/{index}"
                    )
                    lease_ref = (
                        f"refs/goalflight/remote-ci/leases/"
                        f"{lease_id}/rsync-ancestry/{index}"
                    )
                    _update_pool_ref(
                        mirror, lease_ref, parent, deadline=deadline,
                        lock_fd=lock_fd,
                    )
                    if source_ref != lease_ref:
                        released = _delete_pool_ref(
                            mirror, source_ref, deadline=deadline,
                            lock_fd=lock_fd,
                        )
                        if released.returncode != 0:
                            raise ValueError("rsync source ancestry pin could not be released")
        (upload / "checkout").rename(run / "rsync-checkout")
        shutil.rmtree(upload)
    return metadata


def confirmed_bundle_basis(managed, repo):
    """Read a verified bundle prerequisite without reserving it for a lease."""
    repo = safe_repo(repo)
    deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
    with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
        return _confirmed_bundle_basis_locked(repo_root / "mirror.git", deadline, lock_fd)


def _confirmed_bundle_basis_locked(mirror, deadline, lock_fd):
    if mirror.is_symlink() or not mirror.is_dir():
        return None
    result = _pool_git(
        mirror, ["rev-parse", "--verify", "refs/goalflight/remote-ci/basis"],
        deadline=deadline, lock_fd=lock_fd,
    )
    if result.returncode != 0:
        return None
    commit = result.stdout.strip().lower()
    return _bundle_basis_prerequisite(
        mirror, commit, deadline=deadline, lock_fd=lock_fd,
    )


def pin_bundle_basis(managed, repo, lease_id, lease_token, basis_commit=None, *, run=None):
    repo = safe_repo(repo)
    if not isinstance(lease_id, str) or not re.fullmatch(r"[0-9a-f]{32}", lease_id):
        raise ValueError("bundle basis requires an active lease id")
    root = Path(managed) / "admission"
    with _with_queue_lock(root):
        if run is None:
            run = Path(managed) / "runs" / lease_id
        lease_path = run / "lease.json"
        if run.is_symlink() or lease_path.is_symlink():
            raise ValueError("bundle basis lease path is unsafe")
        lease = _read_run_lease(Path(lease_path).parent)
        if not isinstance(lease, dict):
            raise ValueError("bundle basis lease is unreadable")
        if (lease.get("lease_id") != lease_id or lease.get("lease_token") != lease_token
                or lease.get("repo") != repo or lease.get("state") == "released"):
            raise ValueError("bundle basis lease is not active or does not match")
    deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
    commit = None
    with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
        mirror = repo_root / "mirror.git"
        if mirror.is_symlink() or not mirror.is_dir():
            return None
        if basis_commit is None:
            result = _pool_git(
                mirror, ["rev-parse", "--verify", "refs/goalflight/remote-ci/basis"],
                deadline=deadline, lock_fd=lock_fd,
            )
            if result.returncode != 0:
                return None
            commit = _bundle_basis_prerequisite(
                mirror, result.stdout.strip().lower(),
                deadline=deadline, lock_fd=lock_fd,
            )
            if commit is None:
                return None
        else:
            if (not isinstance(basis_commit, str)
                    or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", basis_commit)):
                raise ValueError("bundle basis commit is invalid")
            commit = basis_commit.lower()
        if not _mirror_has_commit(mirror, commit, deadline=deadline, lock_fd=lock_fd):
            return None
        namespace = "resident-bundle-bases" if lease.get("resident_submission") is True else "bundle-bases"
        _update_pool_ref(
            mirror, f"refs/goalflight/remote-ci/{namespace}/{lease_id}",
            commit, deadline=deadline, lock_fd=lock_fd,
        )
    # Pin creation and lease validation use different locks. Revalidate only
    # after the pool lock is closed so no git work can extend the admission lock.
    with _with_queue_lock(root):
        current = _read_run_lease(Path(lease_path).parent)
        if not isinstance(current, dict):
            return False
        active = (
            current.get("lease_id") == lease_id
            and current.get("lease_token") == lease_token
            and current.get("repo") == repo
            and current.get("state") != "released"
        )
    if active:
        return commit
    _release_bundle_basis_pin(managed, lease)
    return None


def _release_bundle_basis_pin(managed, lease, *, deadline=None):
    repo = lease.get("repo")
    lease_id = lease.get("lease_id")
    if (not isinstance(repo, str) or not isinstance(lease_id, str)
            or not re.fullmatch(r"[0-9a-f]{32}", lease_id)):
        return False
    try:
        repo = safe_repo(repo)
    except ValueError:
        return False
    repo_root = Path(managed) / "repos" / repo
    mirror = repo_root / "mirror.git"
    if repo_root.is_symlink() or mirror.is_symlink():
        return False
    if not mirror.is_dir():
        return True
    try:
        deadline = (deadline if deadline is not None else
                    time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS)
        with _repo_pool_lock(managed, repo, deadline=deadline) as (_repo_root, lock_fd):
            namespace = "resident-bundle-bases" if lease.get("resident_submission") is True else "bundle-bases"
            ref = f"refs/goalflight/remote-ci/{namespace}/{lease_id}"
            if _pool_ref_target(mirror, ref, deadline=deadline, lock_fd=lock_fd) is None:
                return True
            result = _delete_pool_ref(
                mirror, ref, deadline=deadline, lock_fd=lock_fd,
            )
            return result.returncode == 0
    except (OSError, RuntimeError, ValueError):
        return False


def cleanup_legacy_slots(managed, repo, *, apply=False):
    repo = safe_repo(repo)
    admission_root = Path(managed) / "admission"
    admission_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    repo_root = Path(managed) / "repos" / repo
    legacy = repo_root / "slots"
    tombstone = repo_root / ".slots-cleanup"
    deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
    cleanup_path = None
    result = None
    cwd_guard = _CwdSnapshotGuard()
    try:
        # Never wait for provisioning's pool lock while holding box-wide
        # admission. The queue lock then protects the ownership check and
        # atomic rename that fences future legacy-slot admissions.
        with _repo_pool_lock(managed, repo, deadline=deadline):
            try:
                guard = _with_queue_lock(admission_root, deadline=deadline)
            except SetupDeadlineExceeded:
                return {"status": "unknown", "path": str(legacy),
                        "reason": "admission-lock-timeout"}
            try:
                if tombstone.is_symlink() or (tombstone.exists() and not tombstone.is_dir()):
                    return {"status": "unknown", "path": str(legacy),
                            "reason": "unknown-cleanup-tombstone"}
                if tombstone.exists():
                    # A prior cleanup stopped after detaching the old tree.
                    # Only this command can name the tombstone; admissions use
                    # the original slots path and cannot enter it.
                    cleanup_path = tombstone
                    result = {"status": "eligible", "path": str(legacy),
                              "cleanup_path": str(tombstone)}
                else:
                    if legacy.is_symlink():
                        return {"status": "unknown", "path": str(legacy)}
                    if not legacy.exists():
                        return {"status": "absent", "path": str(legacy)}
                    if not legacy.is_dir():
                        return {"status": "unknown", "path": str(legacy)}

                    legacy_abs = Path(os.path.abspath(legacy))
                    for run_dir in iter_run_dirs(managed):
                        try:
                            lease = _read_run_lease(run_dir)
                        except FileNotFoundError:
                            continue
                        except (OSError, ValueError):
                            lease = None
                        if lease is _LEASE_ABSENT:
                            continue
                        if not isinstance(lease, dict):
                            sidecar = _lease_sidecar_state(managed, run_dir, run_dir.name)
                            if sidecar is None:
                                return {"status": "unknown", "path": str(legacy),
                                        "reason": "unreadable-lease-ownership"}
                            lease_repo = sidecar.get("repo")
                            slot = sidecar.get("slot") or sidecar.get("slot_path")
                            slot_path = None
                            if isinstance(slot, str) and slot:
                                candidate = Path(slot)
                                if not candidate.is_absolute():
                                    candidate = Path(managed) / candidate
                                slot_path = Path(os.path.abspath(candidate))
                            if (lease_repo == repo
                                    or slot_path is None and lease_repo is None
                                    or slot_path == legacy_abs
                                    or slot_path is not None and legacy_abs in slot_path.parents):
                                return {"status": "unknown", "path": str(legacy),
                                        "lease_id": run_dir.name,
                                        "reason": "unreadable-lease-may-own-slots"}
                            continue
                        if lease.get("state") == "released":
                            continue
                        lease_repo = lease.get("repo")
                        slot = lease.get("slot")
                        if lease_repo is not None and not isinstance(lease_repo, str):
                            return {"status": "unknown", "path": str(legacy),
                                    "lease_id": lease.get("lease_id"),
                                    "reason": "invalid-lease-repo"}
                        slot_path = None
                        if isinstance(slot, str) and slot:
                            candidate = Path(slot)
                            if not candidate.is_absolute():
                                candidate = Path(managed) / candidate
                            slot_path = Path(os.path.abspath(candidate))
                            if slot_path == legacy_abs or legacy_abs in slot_path.parents:
                                return {"status": "active", "path": str(legacy),
                                        "slot": slot, "lease_id": lease.get("lease_id"),
                                        "reason": "active-lease"}
                        if lease_repo is None:
                            # Pre-repo leases used the default pool. A recorded slot
                            # path can also identify a non-default legacy pool.
                            if repo == "default" and slot_path is None:
                                return {"status": "active", "path": str(legacy),
                                        "lease_id": lease.get("lease_id"),
                                        "reason": "legacy-default-lease-without-slot"}
                            continue
                        if lease_repo != repo:
                            continue
                        if slot_path is None and lease.get("state") != "queued":
                            return {"status": "unknown", "path": str(legacy),
                                    "lease_id": lease.get("lease_id"),
                                    "reason": "active-lease-without-slot"}

                    try:
                        slots = sorted(legacy.iterdir())
                    except OSError:
                        return {"status": "unknown", "path": str(legacy),
                                "reason": "unreadable-legacy-slots"}
                    for slot in slots:
                        if slot.is_symlink() or not slot.is_dir():
                            return {"status": "unknown", "path": str(legacy),
                                    "slot": str(slot), "reason": "unknown-legacy-slot"}
                        lock_path = slot / "slot.lock"
                        if lock_path.is_symlink():
                            return {"status": "unknown", "path": str(legacy),
                                    "slot": str(slot), "reason": "unknown-legacy-slot-lock"}
                        try:
                            if lock_path.exists() and locked(lock_path):
                                return {"status": "active", "path": str(legacy),
                                        "slot": str(slot), "reason": "legacy-slot-lock-held"}
                        except OSError:
                            return {"status": "unknown", "path": str(legacy),
                                    "slot": str(slot), "reason": "unreadable-legacy-slot-lock"}

                        marker = slot / "SLOT.json"
                        if marker.is_symlink():
                            return {"status": "unknown", "path": str(legacy),
                                    "slot": str(slot), "reason": "unknown-legacy-slot-marker"}
                        if not marker.exists():
                            continue
                        try:
                            current = read_json(marker)
                            if not isinstance(current, dict):
                                raise ValueError("legacy slot marker is not an object")
                            if current.get("state") == "free":
                                continue
                            run = current.get("run_dir")
                            if not isinstance(run, str) or not run:
                                raise ValueError("legacy slot marker has no run directory")
                            previous = _read_run_lease(Path(run))
                            if not isinstance(previous, dict):
                                raise ValueError("legacy slot lease is not an object")
                        except (OSError, ValueError, TypeError):
                            return {"status": "unknown", "path": str(legacy),
                                    "slot": str(slot),
                                    "reason": "unreadable-legacy-slot-marker"}
                        if previous.get("state") != "released":
                            return {"status": "active", "path": str(legacy),
                                    "slot": str(slot), "lease_id": previous.get("lease_id"),
                                    "reason": "active-legacy-slot-marker"}

                    intruders = cwd_guard.intruders([legacy], candidate=True)
                    if intruders is None or intruders:
                        return {"status": "unknown" if intruders is None else "active",
                                "path": str(legacy)}
                    result = {"status": "eligible", "path": str(legacy)}
                    if apply:
                        intruders = cwd_guard.intruders([legacy])
                        if intruders is None or intruders:
                            return {"status": "unknown" if intruders is None else "active",
                                    "path": str(legacy)}
                        legacy.rename(tombstone)
                        cleanup_path = tombstone
            finally:
                guard.close()
            if cleanup_path is None:
                cleanup_path = legacy
            result["bytes"] = directory_bytes(cleanup_path)
            if apply and cleanup_path == tombstone:
                intruders = cwd_guard.intruders([tombstone])
                if intruders is None or intruders:
                    return {"status": "unknown" if intruders is None else "active",
                            "path": str(legacy), "cleanup_path": str(tombstone),
                            "bytes": result["bytes"]}
                try:
                    # Keep the repo lock to serialize recovery of this detached
                    # tree, but never hold box-wide admission during deletion.
                    shutil.rmtree(tombstone)
                except OSError:
                    return {"status": "unknown", "path": str(legacy),
                            "cleanup_path": str(tombstone),
                            "reason": "cleanup-failed", "bytes": result["bytes"]}
                result["status"] = "removed"
            return result
    except SetupDeadlineExceeded:
        return {"status": "unknown", "path": str(legacy),
                "reason": "pool-lock-timeout"}


def resource_floor_refuses(root):
    floor = Path(root).parent / 'admission' / 'resource-floor.json'
    if not floor.is_file():
        return False
    try:
        return read_json(floor).get('refuse') == 'capacity'
    except (OSError, ValueError, AttributeError):
        return True


def overlay_candidate_tests(slot, candidate_sha, test_files, *, env=None, run=None, deadline=None):
    """Overlay only the candidate's changed tests onto the checked-out base."""
    normalized = []
    for relative in test_files:
        path = Path(relative)
        if path.is_absolute() or '..' in path.parts:
            raise ValueError('candidate test path escapes the checkout')
        normalized.append(path.as_posix())
    if not normalized:
        return True
    listing = _run_setup(
        ['git', '-C', str(slot), 'ls-tree', '-r', '--name-only', '-z', candidate_sha],
        env=env, run=run, deadline=deadline,
    )
    if listing.returncode != 0:
        return False
    candidate_paths = set(listing.stdout.split('\0'))
    root = Path(slot).resolve()
    for relative in normalized:
        path = Path(slot) / relative
        parent = path.parent.resolve(strict=False)
        if parent != root and root not in parent.parents:
            raise ValueError('candidate test path escapes the checkout')
        _check_setup_deadline(run, deadline)
        if relative in candidate_paths:
            if path.is_symlink():
                path.unlink()
            restored = _run_setup(
                ['git', '-C', str(slot), 'restore', '--source', candidate_sha,
                 '--worktree', '--', relative],
                env=env, run=run, deadline=deadline,
            )
            if restored.returncode != 0:
                return False
            continue
        if path.is_symlink():
            path.unlink()
        elif path.is_dir():
            _remove_setup_tree(path, run=run, deadline=deadline)
        else:
            path.unlink(missing_ok=True)
    return True


def _requirement_inputs(source_root, relative):
    found = {}

    def visit(path):
        resolved = path.resolve()
        if resolved in found:
            return
        if source_root not in resolved.parents or not resolved.is_file():
            raise ValueError('included test requirements file is missing or escapes the checkout')
        content = resolved.read_bytes()
        found[resolved] = content
        for raw in content.decode('utf-8').splitlines():
            line = raw.split('#', 1)[0].strip()
            match = re.match(
                r'^(?:-r|--requirement|-c|--constraint)(?:\s*=\s*|\s+)?(\S+)', line,
            )
            if match:
                visit(resolved.parent / match.group(1))

    visit(source_root / relative)
    return sorted(found.items(), key=lambda item: str(item[0]))


def _check_pinned_requirements(inputs):
    for _path, content in inputs:
        for raw in content.decode('utf-8').splitlines():
            line = raw.split('#', 1)[0].strip()
            if not line or re.match(
                    r'^(?:-r|--requirement|-c|--constraint)(?:\s*=\s*|\s+)?\S+',
                    line):
                continue
            if not PINNED_REQUIREMENT.fullmatch(line):
                raise ValueError(
                    f'profile requirements must use exact == pins: {line!r}')


def _pinned_requirement_versions(inputs):
    versions = {}
    for _path, content in inputs:
        for raw in content.decode('utf-8').splitlines():
            line = raw.split('#', 1)[0].strip()
            match = PINNED_REQUIREMENT.fullmatch(line)
            if match:
                package, version = line.split('==', 1)
                package = package.split('[', 1)[0]
                normalized = re.sub(r'[-_.]+', '-', package).lower()
                versions[normalized] = version
    return versions


def _active_project_requirements(interpreter, requirements, *, setup_kwargs=None,
                                 marker_environment=None, extras=None):
    if not requirements:
        return []
    extras = extras if extras is not None else [''] * len(requirements)
    probe = (
        'import json, sys\n'
        'from pip._vendor.packaging.markers import Marker\n'
        'from pip._vendor.packaging.requirements import Requirement\n'
        'requirements = json.loads(sys.argv[1])\n'
        'environment = json.loads(sys.argv[2])\n'
        'extras = json.loads(sys.argv[3])\n'
        'environment = environment or {}\n'
        'active = []\n'
        'for raw, extra in zip(requirements, extras):\n'
        ' parsed = Requirement(raw)\n'
        ' marker = parsed.marker\n'
        ' marker_environment = dict(environment, extra=extra)\n'
        ' enabled = marker is None or Marker(str(marker)).evaluate(environment=marker_environment)\n'
        ' name = parsed.name\n'
        ' if parsed.extras:\n'
        '  name += "[" + ",".join(sorted(parsed.extras)) + "]"\n'
        ' if parsed.url is not None:\n'
        '  name += " @ " + parsed.url\n'
        ' else:\n'
        '  name += str(parsed.specifier)\n'
        ' active.append({"enabled": enabled, "requirement": name})\n'
        'print(json.dumps(active))\n'
    )
    result = _run_setup(
        [str(interpreter), '-c', probe, json.dumps(requirements),
         json.dumps(marker_environment), json.dumps(extras)],
        **(setup_kwargs or {}),
    )
    if result.returncode != 0:
        raise ValueError('could not evaluate project dependency markers: '
                         + result.stderr[-2000:])
    try:
        active = json.loads(result.stdout)
    except (TypeError, ValueError) as exc:
        raise ValueError('could not parse project dependency markers') from exc
    if (not isinstance(active, list) or len(active) != len(requirements)
            or any(not isinstance(value, dict)
                   or type(value.get('enabled')) is not bool
                   or not isinstance(value.get('requirement'), str)
                   for value in active)):
        raise ValueError('project dependency marker probe returned an invalid result')
    return active


def _project_environment_details(project_file, extras, interpreter=None, *,
                                 setup_kwargs=None, marker_environment=None):
    parse_project = (
        'import json, sys, tomllib\n'
        'with open(sys.argv[1], "rb") as source:\n'
        ' print(json.dumps(tomllib.load(source), default=str))\n'
    )
    parsed = _run_setup(
        [str(interpreter or sys.executable), '-c', parse_project, str(project_file)],
        **(setup_kwargs or {}),
    )
    if parsed.returncode != 0:
        raise ValueError('could not read project environment file: '
                         + parsed.stderr[-2000:])
    try:
        project_data = json.loads(parsed.stdout)
    except (TypeError, ValueError) as exc:
        raise ValueError('could not parse project environment file') from exc
    project = project_data.get('project', {})
    if not isinstance(project, dict):
        raise ValueError('project environment file must contain a [project] table')
    dependencies = project.get('dependencies', [])
    optional = project.get('optional-dependencies', {})
    if not isinstance(dependencies, list) or not isinstance(optional, dict):
        raise ValueError('project dependencies must be lists of requirement strings')
    selected = []
    selected_extras = []
    base_contexts = list(dict.fromkeys(['', *extras]))
    for requirement in dependencies:
        selected.extend([requirement] * len(base_contexts))
        selected_extras.extend(base_contexts)
    for extra in extras:
        values = optional.get(extra)
        if not isinstance(values, list):
            raise ValueError(f'project environment extra is unavailable: {extra}')
        selected.extend(values)
        selected_extras.extend([extra] * len(values))
    resolved_requirements = _active_project_requirements(
        interpreter or sys.executable, selected, setup_kwargs=setup_kwargs,
        marker_environment=marker_environment, extras=selected_extras,
    )
    uv = project_data.get('tool', {}).get('uv', {})
    sources = uv.get('sources', {}) if isinstance(uv, dict) else {}
    if not isinstance(sources, dict):
        sources = {}
    normalized_sources = {
        re.sub(r'[-_.]+', '-', name).lower(): value
        for name, value in sources.items() if isinstance(name, str)
    }
    pins = {}
    install_requirements = []
    for raw_requirement, resolved in zip(selected, resolved_requirements):
        if not isinstance(raw_requirement, str):
            raise ValueError('project dependencies must be requirement strings')
        if not resolved['enabled']:
            continue
        requirement = resolved['requirement']
        match = re.match(
            r'^\s*([A-Za-z0-9][A-Za-z0-9._-]*)(\[[A-Za-z0-9._,-]+\])?',
            requirement,
        )
        if match is None:
            continue
        name = re.sub(r'[-_.]+', '-', match.group(1)).lower()
        expected = None
        install_requirement = requirement
        source = normalized_sources.get(name)
        if (isinstance(source, dict) and isinstance(source.get('git'), str)
                and isinstance(source.get('rev'), str)):
            revision = source['rev']
            if re.fullmatch(r'[0-9a-fA-F]{7,40}', revision):
                expected = {'git_commit': revision.lower()}
                url = source['git']
                if not url.startswith('git+'):
                    url = 'git+' + url
                install_requirement = (
                    f'{match.group(1)}{match.group(2) or ""} @ {url}@{revision}'
                )
        if expected is None:
            direct = re.search(r'\s@\s*(\S+)', requirement)
            if direct:
                url = re.sub(r'\s*;.*$', '', direct.group(1))
                if url.startswith('git+'):
                    revision = re.search(r'@([0-9a-fA-F]{7,40})(?:#.*)?$', url)
                    if revision:
                        expected = {'git_commit': revision.group(1).lower()}
        if expected is None:
            exact = re.search(
                r'==\s*([A-Za-z0-9][A-Za-z0-9.!+_-]*)(?:\s*;.*)?$', requirement,
            )
            if exact:
                expected = {'version': exact.group(1)}
        if expected is not None:
            previous = pins.get(name)
            if previous is not None and previous != expected:
                raise ValueError(f'project declares conflicting pins for {name}')
            pins[name] = expected
        if install_requirement not in install_requirements:
            install_requirements.append(install_requirement)
    return pins, install_requirements


def _project_pinned_packages(project_file, extras, interpreter=None, *,
                             setup_kwargs=None, marker_environment=None):
    return _project_environment_details(
        project_file, extras, interpreter, setup_kwargs=setup_kwargs,
        marker_environment=marker_environment,
    )[0]


def _environment_pinned_packages(source_root, environment, interpreter=None, *,
                                 setup_kwargs=None):
    if 'project_file' in environment:
        relative = Path(environment['project_file'])
        selected = (source_root / relative).resolve()
        if source_root not in selected.parents or not selected.is_file():
            raise ValueError('project environment file is missing or escapes the checkout')
        return _project_pinned_packages(
            selected, environment.get('extras', []), interpreter,
            setup_kwargs=setup_kwargs,
        )
    if 'requirements_file' in environment:
        versions = _pinned_requirement_versions(
            _requirement_inputs(source_root, environment['requirements_file']),
        )
    elif 'requirements' in environment:
        versions = _pinned_requirement_versions([
            (Path('<inline>'), '\n'.join(environment['requirements']).encode())])
    else:
        return {}
    return {name: {'version': version} for name, version in versions.items()}


def _pinned_package_records(python, expected, *, setup_kwargs):
    if not expected:
        return {}
    probe = (
        'import importlib.metadata, json, sys\n'
        'expected = json.loads(sys.argv[1])\n'
        'records = {}\n'
        'for name in expected:\n'
        ' try:\n'
        '  dist = importlib.metadata.distribution(name)\n'
        ' except importlib.metadata.PackageNotFoundError:\n'
        '  records[name] = {"version": None}\n'
        '  continue\n'
        ' installed = {"version": dist.version}\n'
        ' direct_url = dist.read_text("direct_url.json")\n'
        ' if direct_url:\n'
        '  try:\n'
        '   vcs = json.loads(direct_url).get("vcs_info", {})\n'
        '   commit = vcs.get("commit_id")\n'
        '   if isinstance(commit, str) and commit:\n'
        '    installed["git_commit"] = commit.lower()\n'
        '  except (TypeError, ValueError):\n'
        '   pass\n'
        ' records[name] = installed\n'
        'print(json.dumps(records, sort_keys=True))\n'
    )
    result = _run_setup(
        [str(python), '-c', probe, json.dumps(expected, sort_keys=True)],
        **setup_kwargs,
    )
    if result.returncode != 0:
        raise ValueError('could not inspect installed pinned packages: ' + result.stderr[-2000:])
    try:
        installed = json.loads(result.stdout)
    except (TypeError, ValueError) as exc:
        raise ValueError('could not parse installed pinned package versions') from exc
    if not isinstance(installed, dict):
        raise ValueError('installed pinned package probe must return an object')
    records = {}
    for name, pin in expected.items():
        actual = installed.get(name)
        actual = actual if isinstance(actual, dict) else {}
        matches = False
        if 'version' in pin:
            matches = actual.get('version') == pin['version']
        elif 'git_commit' in pin:
            commit = actual.get('git_commit')
            matches = (isinstance(commit, str)
                       and commit.startswith(pin['git_commit'].lower()))
        records[name] = {
            'expected': dict(pin),
            'installed': {key: actual[key] for key in ('version', 'git_commit')
                          if key in actual},
            'matches': matches,
        }
    return records


def _venv_has_pinned_requirements(python, versions, *, setup_kwargs):
    if not versions:
        return True
    probe = (
        'import importlib.metadata, json, sys\n'
        'expected = json.loads(sys.argv[1])\n'
        'try:\n'
        ' actual = {name: importlib.metadata.version(name) for name in expected}\n'
        'except importlib.metadata.PackageNotFoundError:\n'
        ' sys.exit(1)\n'
        'sys.exit(0 if actual == expected else 1)\n'
    )
    result = _run_setup(
        [str(python), '-c', probe, json.dumps(versions, sort_keys=True)],
        **setup_kwargs,
    )
    return result.returncode == 0


def _base_site_packages_identity(site_packages):
    entries = sorted(
        path.name for path in Path(site_packages).glob('*.dist-info')
        if path.is_dir()
    )
    identity = hashlib.sha256(json.dumps(
        entries, separators=(',', ':'), ensure_ascii=True,
    ).encode('ascii')).hexdigest()
    return identity


def _python_xy(interpreter, *, setup_kwargs, label):
    result = _run_setup(
        [str(interpreter), '-c',
         'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")'],
        **setup_kwargs,
    )
    version = result.stdout.strip()
    if result.returncode != 0 or not re.fullmatch(r'\d+\.\d+', version):
        detail = result.stderr[-1000:].strip()
        raise ValueError(
            f'could not determine {label} Python version'
            + (f': {detail}' if detail else '')
        )
    return version


def _base_site_packages_python_version(site_packages, *, setup_kwargs):
    base = Path(site_packages)
    for ancestor in (base, *base.parents):
        config = ancestor / 'pyvenv.cfg'
        if not config.is_file():
            continue
        for candidate in (ancestor / 'bin' / 'python', ancestor / 'bin' / 'python3'):
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return _python_xy(
                    candidate, setup_kwargs=setup_kwargs,
                    label='base_site_packages',
                )
        raise ValueError(
            f'could not probe base_site_packages Python interpreter beside {config}'
        )
    raise ValueError(
        'could not determine base_site_packages Python version: '
        'the base environment must contain pyvenv.cfg'
    )


def _layer_base_site_packages(python, base_site_packages, *, setup_kwargs):
    """Layer base packages and return their receipt identity.

    The identity hashes immediate dist-info directory names only, so an
    editable checkout's commit is not included; engine receipt probes carry
    the engine checkout identities.
    """
    base = Path(base_site_packages).resolve(strict=True)
    if not base.is_dir():
        raise ValueError('base_site_packages must be an existing directory')
    purelib = _run_setup(
        [str(python), '-c', 'import sysconfig; print(sysconfig.get_paths()["purelib"])'],
        **setup_kwargs,
    )
    if purelib.returncode != 0:
        raise ValueError('could not locate private venv site-packages: '
                         + purelib.stderr[-2000:])
    site_packages = Path(purelib.stdout.strip())
    if not site_packages.is_absolute() or not site_packages.is_dir():
        raise ValueError('private venv site-packages directory is unavailable')
    layer_file = site_packages / 'goalflight_base_site_packages.pth'
    layer_file.write_text(
        f'import site; site.addsitedir({str(base)!r})\n', encoding='utf-8',
    )
    return {
        'path': str(base),
        'identity_sha256': _base_site_packages_identity(base),
    }


def prepare_venv(managed, repo, slot, requirements, interpreter, *, env=None,
                 run=None, deadline=None):
    """Create or reuse a project venv keyed by its input files and interpreter."""
    if isinstance(requirements, dict) and 'project_file' in requirements:
        if ('base_site_packages' in requirements
                and 'interpreter' not in requirements):
            raise ValueError(
                'layered project environments require an explicit interpreter; '
                'set environment.interpreter to the base environment Python'
            )
        if 'interpreter' in requirements:
            interpreter = requirements['interpreter']
    if (not isinstance(interpreter, str) or not interpreter
            or not Path(interpreter).is_absolute() or not os.access(interpreter, os.X_OK)):
        raise ValueError('configured Python interpreter is unavailable')
    setup_kwargs = {
        'env': _venv_setup_environment(env), 'run': run, 'deadline': deadline,
    }
    source_root = slot.resolve()
    project_root = source_root
    base_site_packages = None
    if isinstance(requirements, dict) and 'project_file' in requirements:
        relative = Path(requirements['project_file'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('project environment file must be repository-relative')
        project_file = (source_root / relative).resolve()
        if source_root not in project_file.parents or not project_file.is_file():
            raise ValueError('project environment file is missing or escapes the checkout')
        if 'base_site_packages' in requirements:
            base_value = requirements['base_site_packages']
            if not isinstance(base_value, str) or not Path(base_value).is_absolute():
                raise ValueError('base_site_packages must resolve to an absolute path')
            try:
                base_site_packages = Path(base_value).resolve(strict=True)
            except (OSError, RuntimeError) as exc:
                raise ValueError('base_site_packages is unavailable on this box') from exc
            if not base_site_packages.is_dir():
                raise ValueError('base_site_packages must be an existing directory')
            interpreter_version = _python_xy(
                interpreter, setup_kwargs=setup_kwargs,
                label='configured interpreter',
            )
            base_version = _base_site_packages_python_version(
                base_site_packages, setup_kwargs=setup_kwargs,
            )
            if interpreter_version != base_version:
                raise ValueError(
                    'layered environment interpreter Python '
                    f'{interpreter_version} does not match base_site_packages Python '
                    f'{base_version}'
                )
        extras = requirements.get('extras', [])
        if (not isinstance(extras, list)
                or any(not isinstance(item, str)
                       or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*', item)
                       for item in extras)):
            raise ValueError('project environment extras must be valid names')
        project_root = project_file.parent
        pinned_packages, project_requirements = _project_environment_details(
            project_file, extras, interpreter, setup_kwargs=setup_kwargs,
        )
        install_requirements = project_requirements
        digest_inputs = [
            (str(project_file.relative_to(source_root)), project_file.read_bytes()),
            ('project-extras', json.dumps(extras, separators=(',', ':')).encode()),
        ]
        requirements_mode = 'project'
    elif isinstance(requirements, str):
        relative = Path(requirements)
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('test requirements must be repository-relative')
        requirements_path = (source_root / relative).resolve()
        if source_root not in requirements_path.parents or not requirements_path.is_file():
            raise ValueError('test requirements file is missing or escapes the checkout')
        inputs = _requirement_inputs(source_root, relative)
        if env is not None and env.get('GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED') == '1':
            _check_pinned_requirements(inputs)
        pinned_versions = _pinned_requirement_versions(inputs)
        pinned_packages = {name: {'version': version}
                           for name, version in pinned_versions.items()}
        install_requirements = ['-r', str(relative)]
        digest_inputs = [(str(path.relative_to(source_root)), content) for path, content in inputs]
        requirements_mode = 'requirements'
    elif isinstance(requirements, (list, tuple)):
        if (not requirements
                or any(not isinstance(item, str) or not item or item.startswith('-')
                       or '\x00' in item or '\n' in item or '\r' in item
                       for item in requirements)):
            raise ValueError('inline requirements must be package requirement strings')
        install_requirements = list(requirements)
        if env is not None and env.get('GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED') == '1':
            _check_pinned_requirements([
                (Path('<inline>'), '\n'.join(install_requirements).encode())])
        pinned_versions = _pinned_requirement_versions([
            (Path('<inline>'), '\n'.join(install_requirements).encode())])
        pinned_packages = {name: {'version': version}
                           for name, version in pinned_versions.items()}
        digest_inputs = [('inline', json.dumps(install_requirements, separators=(',', ':')).encode())]
        requirements_mode = 'requirements'
    else:
        raise ValueError('test environment must be a project file, requirements path, or package list')
    version = _run_setup([interpreter, '--version'], **setup_kwargs)
    if version.returncode != 0:
        raise ValueError('configured Python interpreter could not report its version')
    digest_builder = hashlib.sha256()
    interpreter_path = Path(interpreter).resolve()
    if base_site_packages is None:
        digest_builder.update(str(interpreter_path).encode())
    else:
        interpreter_stat = interpreter_path.stat()
        digest_builder.update(json.dumps(
            (str(interpreter_path), interpreter_stat.st_dev, interpreter_stat.st_ino,
             interpreter_stat.st_size, interpreter_stat.st_mtime_ns),
            separators=(',', ':'),
        ).encode())
    digest_builder.update(version.stdout.encode())
    if requirements_mode == 'project':
        digest_builder.update(PROJECT_VENV_SCHEME_VERSION.encode())
    for path, content in digest_inputs:
        digest_builder.update(path.encode())
        normalized_content = content.decode('utf-8').replace('\r\n', '\n').replace('\r', '\n')
        digest_builder.update(normalized_content.encode('utf-8'))
    digest = digest_builder.hexdigest()
    venv_root = managed / 'venvs' / safe_repo(repo)
    venv_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    target = venv_root / digest
    if base_site_packages is not None:
        cached_venv = target.resolve()
        managed_venvs = venv_root.resolve()
        if (base_site_packages == cached_venv
                or cached_venv in base_site_packages.parents
                or managed_venvs in base_site_packages.parents):
            raise ValueError(
                'base_site_packages must not be inside the cached project venv'
            )
    lock_path = venv_root / (digest + '.lock')
    with lock_path.open('a+') as lock:
        while True:
            _check_setup_deadline(run, deadline)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = (deadline - time.monotonic()) if deadline is not None else 0.05
                if remaining <= 0:
                    raise SetupDeadlineExceeded(
                        'remote setup deadline expired waiting for the test venv lock')
                time.sleep(min(0.05, remaining))
        python = target / 'bin' / 'python'
        marker = target / '.goalflight-complete'
        try:
            complete = marker.read_text(encoding='ascii').strip() == digest and python.is_file()
        except OSError:
            complete = False
        if complete:
            if requirements_mode == 'project':
                records = _pinned_package_records(
                    python, pinned_packages, setup_kwargs=setup_kwargs,
                )
                complete = all(record['matches'] for record in records.values())
            else:
                complete = _venv_has_pinned_requirements(
                    python, pinned_versions, setup_kwargs=setup_kwargs,
                )
        if not complete:
            _check_setup_deadline(run, deadline)
            _remove_setup_tree(target, run=run, deadline=deadline)
            try:
                created = _run_setup([interpreter, '-m', 'venv', str(target)], **setup_kwargs)
                if created.returncode != 0:
                    raise ValueError('could not create project virtualenv: ' + created.stderr[-2000:])
                if install_requirements:
                    installed = _run_setup(
                        [str(python), '-m', 'pip', 'install',
                         '--disable-pip-version-check', *install_requirements],
                        cwd=str(project_root), **setup_kwargs)
                    if installed.returncode != 0:
                        label = ('project environment' if requirements_mode == 'project'
                                 else 'project test requirements')
                        raise ValueError(f'could not install {label}: ' + installed.stderr[-2000:])
                if requirements_mode == 'project':
                    records = _pinned_package_records(
                        python, pinned_packages, setup_kwargs=setup_kwargs,
                    )
                    pins_match = all(record['matches'] for record in records.values())
                else:
                    pins_match = _venv_has_pinned_requirements(
                        python, pinned_versions, setup_kwargs=setup_kwargs,
                    )
                if not pins_match:
                    raise ValueError('project environment has missing or mismatched pinned packages')
                marker.write_text(digest + '\n', encoding='ascii')
                if not _fsync_file(marker):
                    raise ValueError('could not verify completed project virtualenv')
            except BaseException:
                with contextlib.suppress(OSError):
                    _remove_setup_tree(target)
                raise
        return target, digest


def _clone_private_project_venv(cached, scratch, project_root, *, env=None,
                                run=None, deadline=None):
    setup_kwargs = {
        'env': _venv_setup_environment(env), 'run': run, 'deadline': deadline,
    }
    scratch = Path(scratch)
    scratch.mkdir(parents=True, exist_ok=True, mode=0o700)
    private = scratch / 'project-venv'
    _remove_setup_tree(private, run=run, deadline=deadline)
    clone = _run_setup(
        ['/bin/cp', '-c', '-R', str(cached), str(private)], **setup_kwargs,
    )
    copy_method = 'apfs-clone'
    if clone.returncode != 0:
        _remove_setup_tree(private, run=run, deadline=deadline)
        copied = _run_setup(
            ['/bin/cp', '-R', str(cached), str(private)], **setup_kwargs,
        )
        if copied.returncode != 0:
            _remove_setup_tree(private, run=run, deadline=deadline)
            raise ValueError('could not copy cached venv for this run: '
                             + copied.stderr[-2000:])
        copy_method = 'full-copy-fallback'
    python = private / 'bin' / 'python'
    if not python.is_file():
        _remove_setup_tree(private, run=run, deadline=deadline)
        raise ValueError('private project venv is missing its Python interpreter')
    _relocate_private_venv(cached, private, run=run, deadline=deadline)
    installed = _run_setup(
        [str(python), '-m', 'pip', 'install', '--no-deps', '--editable',
         str(project_root)],
        cwd=str(project_root), **setup_kwargs,
    )
    if installed.returncode != 0:
        _remove_setup_tree(private, run=run, deadline=deadline)
        raise ValueError('could not install project into its private venv: '
                         + installed.stderr[-2000:])
    return private, copy_method


def _relocate_private_venv(cached, private, *, run=None, deadline=None):
    cached = Path(cached).resolve()
    private = Path(private).resolve()
    old_prefix = os.fsencode(str(cached))
    new_prefix = os.fsencode(str(private))
    bin_directory = private / 'bin'
    cached_bin = os.fsencode(str(cached / 'bin'))
    interpreter_shebang = re.compile(
        rb'^#!' + re.escape(cached_bin)
        + rb'/python(?:[0-9]+(?:\.[0-9]+)*)?(?=[ \t\r\n]|$)'
    )
    distlib_shell_wrapper = re.compile(
        rb"^#!/bin/sh\r?\n'''exec' (?P<quote>['\"])" + re.escape(cached_bin)
        + rb"/python(?:[0-9]+(?:\.[0-9]+)*)?(?P=quote) \"\$0\" \"\$@\"\r?\n"
    )
    for script in bin_directory.iterdir():
        _check_setup_deadline(run, deadline)
        if script.is_symlink() or not script.is_file():
            continue
        with script.open('rb') as source:
            first_line = source.readline(4096)
            second_line = (
                source.readline(4096)
                if first_line.rstrip(b'\r\n') == b'#!/bin/sh' else b''
            )
        if interpreter_shebang.match(first_line):
            contents = script.read_bytes()
            script.write_bytes(
                first_line.replace(old_prefix, new_prefix, 1)
                + contents[len(first_line):]
            )
        elif distlib_shell_wrapper.match(first_line + second_line):
            contents = script.read_bytes()
            header = first_line + second_line
            script.write_bytes(
                header.replace(old_prefix, new_prefix, 1)
                + contents[len(header):]
            )

    text_paths = [private / 'pyvenv.cfg']
    text_paths.extend(
        path for path in bin_directory.iterdir()
        if path.name.lower().startswith('activate')
    )
    for path in text_paths:
        _check_setup_deadline(run, deadline)
        if path.is_symlink() or not path.is_file():
            continue
        contents = path.read_bytes()
        relocated = contents.replace(old_prefix, new_prefix)
        if relocated != contents:
            path.write_bytes(relocated)


def _profile_pythonpath(checkout, box_pythonpath, runner_pythonpath=''):
    paths = [str(Path(checkout).parent)]
    for entry in runner_pythonpath.split(os.pathsep):
        if entry:
            path = Path(entry)
            paths.append(str(path if path.is_absolute() else Path(checkout) / path))
    if box_pythonpath:
        paths.append(box_pythonpath)
    return os.pathsep.join(paths)


def _env_check(managed, request):
    stream = request.get('_candidate_bundle_stream')
    bundle_size = request.get('candidate_bundle_size')
    bundle_digest = request.get('candidate_bundle_sha256')
    source_id = request.get("rsync_source_id")
    if source_id is None and (not hasattr(stream, 'read') or isinstance(bundle_size, bool)
            or not isinstance(bundle_size, int) or bundle_size < 1
            or bundle_size > MAX_SUBMIT_BUNDLE_BYTES
            or not isinstance(bundle_digest, str)
            or not re.fullmatch(r'[0-9a-f]{64}', bundle_digest)):
        raise ValueError('env-check requires a bounded candidate source bundle')
    candidate_sha = request.get('candidate_sha')
    if (not isinstance(candidate_sha, str)
            or not re.fullmatch(r'[0-9a-fA-F]{40}|[0-9a-fA-F]{64}', candidate_sha)):
        raise ValueError('env-check requires a full candidate commit id')
    repo = safe_repo(request.get('repo'))
    environment = request.get('environment_recipe')
    if not isinstance(environment, dict):
        raise ValueError('env-check requires an environment recipe')
    test_file = request.get('test_file')
    if (not isinstance(test_file, str) or not test_file or '\x00' in test_file
            or Path(test_file).is_absolute() or '..' in Path(test_file).parts):
        raise ValueError('env-check requires one repository-relative test file')
    raw_test_environment = request.get('test_environment', {})
    if (not isinstance(raw_test_environment, dict)
            or any(not isinstance(key, str) or not isinstance(value, str)
                   or '\x00' in key or '\x00' in value
                   for key, value in raw_test_environment.items())):
        raise ValueError('env-check test_environment must contain string values')
    profile_enabled = request.get('profile_enabled', False)
    if type(profile_enabled) is not bool:
        raise ValueError('env-check profile_enabled must be a boolean')
    box_pythonpath = request.get('box_pythonpath', '')
    if not isinstance(box_pythonpath, str) or '\x00' in box_pythonpath:
        raise ValueError('env-check Python paths must be strings')
    runner_pythonpath = request.get('runner_pythonpath', '')
    if not isinstance(runner_pythonpath, str) or '\x00' in runner_pythonpath:
        raise ValueError('env-check Python paths must be strings')
    timeout = request.get('timeout', DEFAULT_REMOTE_RUN_TIMEOUT_SECONDS)
    if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0):
        raise ValueError('env-check timeout must be positive and finite')
    deadline = time.monotonic() + timeout
    Path(managed).mkdir(parents=True, exist_ok=True, mode=0o700)

    with tempfile.TemporaryDirectory(
            prefix='.env-check-', dir=str(managed)) as temporary:
        work = Path(temporary)
        scratch = work / 'scratch'
        scratch.mkdir(mode=0o700)
        temporary_files = scratch / 'tmp'
        temporary_files.mkdir(mode=0o700)
        setup_environment = _minimal_environment()
        setup_environment['TMPDIR'] = str(temporary_files)
        if profile_enabled:
            setup_environment['GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED'] = '1'
        slot = work / 'slot'
        checkout_basename = request.get('checkout_basename', '')
        if (not isinstance(checkout_basename, str)
                or checkout_basename in {'.', '..'}
                or '/' in checkout_basename or '\\' in checkout_basename):
            raise ValueError('env-check checkout_basename must be one directory name')
        checkout = slot / checkout_basename if checkout_basename else slot
        if source_id is not None:
            if request.get("arm") != "env-check":
                raise ValueError("env-check requires a dedicated rsync upload")
            _take_rsync_source(
                managed, source_id, work, dict(request, lease_id=source_id), candidate_sha,
            )
            if checkout_basename:
                slot.mkdir(mode=0o700)
            (work / "rsync-checkout").rename(checkout)
        else:
            slot.mkdir(mode=0o700)
            bundle_path = work / 'source.bundle'
            digest = hashlib.sha256()
            remaining = bundle_size
            with bundle_path.open('xb') as output:
                os.fchmod(output.fileno(), 0o600)
                while remaining:
                    chunk = stream.read(min(64 * 1024, remaining))
                    if not isinstance(chunk, bytes) or not chunk:
                        raise ValueError('candidate source bundle ended before its declared size')
                    if len(chunk) > remaining:
                        raise ValueError('candidate source bundle exceeded its declared size')
                    output.write(chunk)
                    digest.update(chunk)
                    remaining -= len(chunk)
                if stream.read(1):
                    raise ValueError('candidate source bundle exceeded its declared size')
                output.flush()
            if digest.hexdigest() != bundle_digest:
                raise ValueError('candidate source bundle SHA-256 digest mismatch')

            listed = _run_setup(
                ['git', 'bundle', 'list-heads', str(bundle_path)],
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
            if listed.returncode != 0:
                raise ValueError('could not read candidate source bundle refs: '
                                 + listed.stderr[-2000:])
            candidate_refs = [
                fields[1] for line in listed.stdout.splitlines()
                if len(fields := line.split()) == 2
                and fields[0].lower() == candidate_sha.lower()
                and fields[1].startswith('refs/goalflight/remote-ci/')
            ]
            if len(candidate_refs) != 1:
                raise ValueError('candidate bundle must expose exactly one remote-CI ref for its commit')
            candidate_ref = candidate_refs[0]
            mirror = work / 'mirror.git'
            initialized_mirror = _run_setup(
                ['git', 'init', '--bare', '--quiet', str(mirror)],
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
            if initialized_mirror.returncode != 0:
                raise ValueError('could not initialize candidate source mirror: '
                                 + initialized_mirror.stderr[-2000:])
            fetched = _run_setup(
                ['git', '--git-dir', str(mirror), 'fetch', '--quiet', '--no-tags',
                 str(bundle_path),
                 f'+{candidate_ref}:refs/goalflight/remote-ci/env-check/candidate'],
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
            if fetched.returncode != 0:
                raise ValueError('could not fetch candidate source bundle ref: '
                                 + fetched.stderr[-2000:])
            bases = work / 'bases'
            bases.mkdir(mode=0o700)
            generation = _build_base_generation(
                mirror, bases, candidate_sha.lower(), checkout_basename,
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
            try:
                _clone_base_generation(
                    generation, slot, checkout_basename=checkout_basename,
                    env=_venv_setup_environment(setup_environment), deadline=deadline,
                )
            except SetupFailure as exc:
                raise ValueError(f'could not clone candidate source checkout: {exc}') from exc
            if not _initialize_seat_git(
                    checkout, mirror, candidate_sha.lower(),
                    env=_venv_setup_environment(setup_environment), deadline=deadline):
                raise ValueError('could not initialize candidate source Git metadata')
            head = _run_setup(
                ['git', '-C', str(checkout), 'rev-parse', 'HEAD'],
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
            if head.returncode != 0 or head.stdout.strip().lower() != candidate_sha.lower():
                raise ValueError('candidate source checkout does not match its commit id')
            if not _seat_matches_fresh_checkout(
                    checkout, env=_venv_setup_environment(setup_environment),
                    deadline=deadline):
                raise ValueError('candidate source checkout does not match its commit')

        base_overlays = request.get('base_overlays', [])
        if not isinstance(base_overlays, list):
            raise ValueError('env-check base_overlays must be a list')
        if base_overlays:
            _install_base_overlays(
                slot, base_overlays, checkout_basename=checkout_basename,
                env=_venv_setup_environment(setup_environment), deadline=deadline,
            )
        sibling_links = request.get('seat_sibling_links', {})
        if not isinstance(sibling_links, dict):
            raise ValueError('env-check seat_sibling_links must be an object')
        if sibling_links:
            _install_seat_sibling_links(slot, sibling_links, checkout_basename)

        test_path = (checkout / test_file).resolve(strict=True)
        checkout_root = checkout.resolve(strict=True)
        if (checkout_root not in test_path.parents or not test_path.is_file()):
            raise ValueError('env-check test file is missing or escapes the checkout')
        interpreter = request.get('python_interpreter', '')
        if 'project_file' in environment:
            interpreter = environment.get('interpreter', interpreter)
            venv_deadline = min(
                deadline, time.monotonic() + SETUP_TIMEOUT_SECONDS,
            )
            cached, _digest = prepare_venv(
                managed, repo, checkout, environment, interpreter,
                env=setup_environment, deadline=venv_deadline,
            )
            project_root = (checkout / environment['project_file']).resolve().parent
            private, _copy_method = _clone_private_project_venv(
                cached, scratch, project_root,
                env=setup_environment, deadline=deadline,
            )
            python = private / 'bin' / 'python'
            if 'base_site_packages' in environment:
                _layer_base_site_packages(
                    python, environment['base_site_packages'],
                    setup_kwargs={
                        'env': _venv_setup_environment(setup_environment),
                        'deadline': deadline,
                    },
                )
            venv_path = private
        elif set(environment) == {'interpreter', 'version_probe'}:
            interpreter = environment['interpreter']
            if (not isinstance(interpreter, str) or not Path(interpreter).is_absolute()
                    or not os.access(interpreter, os.X_OK)):
                raise ValueError('declared project interpreter is unavailable')
            probe = _run_setup(
                environment['version_probe'], cwd=checkout,
                env=setup_environment, deadline=deadline,
            )
            if probe.returncode != 0:
                raise ValueError('declared project interpreter version probe failed: '
                                 + probe.stderr[-2000:])
            python = Path(interpreter)
            venv_path = None
        else:
            requirements = environment.get(
                'requirements_file', environment.get('requirements'),
            )
            venv_deadline = min(
                deadline, time.monotonic() + SETUP_TIMEOUT_SECONDS,
            )
            cached, _digest = prepare_venv(
                managed, repo, checkout, requirements, interpreter,
                env=setup_environment, deadline=venv_deadline,
            )
            python = cached / 'bin' / 'python'
            venv_path = cached

        test_env = _minimal_environment()
        test_env['TMPDIR'] = str(temporary_files)
        test_env.update(raw_test_environment)
        if venv_path is not None:
            test_env['VIRTUAL_ENV'] = str(venv_path)
        test_env['PATH'] = (
            str(python.parent) + os.pathsep
            + test_env.get('PATH', _minimal_environment().get('PATH', ''))
        )
        if profile_enabled and checkout_basename:
            test_env['PYTHONPATH'] = _profile_pythonpath(
                checkout, box_pythonpath, runner_pythonpath,
            )

        version = _run_setup(
            [str(python), '-m', 'pytest', '--version'], cwd=checkout,
            env=test_env, deadline=deadline,
        )
        if version.returncode != 0:
            raise ValueError('pytest --version failed: '
                             + (version.stderr or version.stdout)[-2000:])
        collected = _run_setup(
            [str(python), '-m', 'pytest', '--collect-only', '-q', test_file],
            cwd=checkout, env=test_env, deadline=deadline,
        )
        if collected.returncode != 0:
            raise ValueError('pytest collection failed: '
                             + (collected.stderr or collected.stdout)[-2000:])
        return {'status': 'ok', 'python': str(python),
                'pytest_version': version.stdout.strip()}


def _is_python_interpreter(value):
    return re.fullmatch(r'python(?:3(?:\.\d+)?)?', Path(value).name) is not None


def _release_holder(root, run, state, token):
    """Release a proved-dead tree. An unstarted setup failure does not drain."""
    managed = root.parent
    cwd_guard = _CwdSnapshotGuard()
    if _never_started_setup_failure(run, state):
        outcome = _release_never_started_setup(
            root, run, state, token, cwd_guard=cwd_guard,
        )
        if outcome is not None:
            return
    if token is None and state.get("token_index") is None:
        released_lease = None
        guard = _with_queue_lock(root)
        try:
            current = _read_run_lease(run)
            if not isinstance(current, dict):
                return
            if state.get("release_reason"):
                current["release_reason"] = state["release_reason"]
            if state.get("pending_result") and not (run / "result.json").exists():
                write_json(run / "result.json", state["pending_result"])
            if current.get("state") != "released":
                released_lease = _mark_released(
                    managed, run, current,
                    current.get("release_reason") or "completed",
                    cwd_guard=cwd_guard,
                )
                if released_lease is None:
                    if (_lease_has_admission(current)
                            and not current.get("workload_pid")):
                        current["state"] = "admitted"
                    write_json(run / "lease.json", current)
                    return
            else:
                released_lease = current
        finally:
            guard.close()
        if released_lease is not None and released_lease.get("state") == "released":
            _remove_run_scratch(
                managed, state.get("lease_id"), cwd_guard=cwd_guard,
                related_paths=[p for p in (run, current.get("slot")) if p],
                verify_cwd=_lease_has_admission(released_lease),
            )
        if not _release_bundle_basis_pin(managed, released_lease):
            # This detached holder has no response channel and the result is
            # already durable. Audit the uncertainty; the leftover ref holds
            # no seat and a later setup GC can sweep it.
            _report_bundle_basis_pin_release_unknown(
                managed, released_lease, source="tokenless-holder-release",
            )
        return
    released_lease = None
    guard = _with_queue_lock(root)
    try:
        lease = _read_run_lease(run)
        if not isinstance(lease, dict):
            return
        if state.get("release_reason"):
            lease["release_reason"] = state["release_reason"]
        for key in ("workload_pid", "workload_start", "launch_label", "coalition_id",
                    "coalition_boot_session", "process_group_id", "launch_method",
                    "holder_coalition_id",
                    "holder_coalition_boot_session", "exit_code", "exit_known",
                    "pending_result"):
            if key in state:
                lease[key] = state[key]
        lease["state"] = "draining"
        write_json(run / "lease.json", lease)
    finally:
        guard.close()
    if state.get("finalization_bound_exceeded") is True:
        # The holder already tried the final census for the full phase budget.
        # Preserve draining state for the reaper instead of making one more
        # inconclusive check on the way out.
        if token is not None:
            token.close()
        return
    has_launch_identity = any(lease.get(key) for key in (
        "workload_pid", "launch_label", "process_group_id", "members",
    )) or _private_coalition(lease, run) is not None
    launch_pending = (lease.get("launch_submitted")
                      or lease.get("launch_method") == "process-group"
                      or _gate_open(run))
    if has_launch_identity:
        ok = clear_tree(managed, lease, run, cwd_guard=cwd_guard)
    else:
        # _mark_released takes the final census before indexing the result.
        ok = not launch_pending
    label = lease.get("launch_label") or state.get("launch_label") or ""
    # Capacity is published only after the job is gone. clear_tree may already
    # have removed it; a failed proof here keeps the lease draining.
    if ok and label and not _remove_job(label):
        ok = False
    guard = _with_queue_lock(root)
    try:
        current = _read_run_lease(run)
        if not isinstance(current, dict):
            return
        if current.get("state") == "released":
            pass
        else:
            if not ok:
                current["state"] = "draining"
                if label:
                    current["launch_label"] = label
                    current["job_remove_pending"] = True
                if state.get("release_reason"):
                    current["release_reason"] = state["release_reason"]
                write_json(run / "lease.json", current)
                return
            if label:
                current["job_remove_pending"] = False
            _publish_pending(run, current)
            reason = state.get("release_reason") or current.get("release_reason") or "completed"
            released_lease = _mark_released(
                managed, run, current, reason, cwd_guard=cwd_guard,
            )
            if released_lease is None:
                # clear_tree and job removal succeeded, so a refused final
                # census leaves a dead prestart lease for the next admission
                # pass to retry, not an unselected draining lease.
                current["state"] = "admitted"
                current.pop("workload_pid", None)
                current.pop("workload_start", None)
                write_json(run / "lease.json", current)
                return
    finally:
        guard.close()
    if token is not None:
        token.close()
    if released_lease is not None:
        if not _release_bundle_basis_pin(managed, released_lease):
            # This detached holder has no response channel and its result is
            # already durable; audit the uncertainty without failing completion.
            _report_bundle_basis_pin_release_unknown(
                managed, released_lease, source="holder-release",
            )


def admission_sleep(run, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not (run / 'release.json').exists():
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))


def admission_command_window_seconds(controller_poll_seconds):
    if (isinstance(controller_poll_seconds, bool)
            or not isinstance(controller_poll_seconds, (int, float))
            or not math.isfinite(controller_poll_seconds)
            or controller_poll_seconds <= 0):
        raise ValueError('controller_poll_seconds must be a positive finite number')
    return (
        BUNDLE_BASIS_TIMEOUT_SECONDS
        + BUNDLE_PREPARATION_TIMEOUT_SECONDS
        + BUNDLE_TRANSFER_TIMEOUT_SECONDS
        + max(30.0, 2.0 * controller_poll_seconds + 10.0)
    )


def _run_scratch_directory(admission_root, lease_id):
    """Create per-lease TMPDIR outside every Git worktree and slot."""
    scratch = (Path(admission_root).parent / 'tmp' / str(lease_id)).resolve()
    for parent in (scratch, *scratch.parents):
        if (parent / '.git').exists():
            raise ValueError('remote TMPDIR resolves inside a Git worktree')
    scratch.mkdir(parents=True, exist_ok=True, mode=0o700)
    scratch = scratch.resolve()
    scratch.chmod(0o700)
    for parent in (scratch, *scratch.parents):
        if (parent / '.git').exists():
            raise ValueError('remote TMPDIR resolves inside a Git worktree')
    return scratch


def _run_scratch_environment(scratch):
    """Return temporary and machine-state paths owned by one remote run."""
    scratch = Path(scratch)
    state = scratch / 'state'
    task_store = scratch / 'task-store'
    wake_ledger = scratch / 'wake-ledger'
    pidfiles = scratch / 'pidfiles'
    root = str(scratch)
    return {
        'TMPDIR': root,
        'TEMP': root,
        'TMP': root,
        'GOALFLIGHT_STATE_DIR': str(state),
        'GOALFLIGHT_DISPATCH_DIR': str(state / 'dispatch'),
        'GOALFLIGHT_CODEX_STATE_DIR': str(scratch / 'codex-state'),
        'GOALFLIGHT_JOURNAL_DIR': str(scratch / 'journals'),
        'GOALFLIGHT_MESSAGES_DIR': str(scratch / 'messages'),
        'GOALFLIGHT_TASK_STORE_DIR': str(task_store),
        'GOALFLIGHT_TASK_STORE': str(task_store / 'task-store.sqlite'),
        'GOALFLIGHT_WAKE_LEDGER_DIR': str(wake_ledger),
        'GOALFLIGHT_WAKE_LEDGER': str(wake_ledger / 'wake-ledger.jsonl'),
        'GOAL_FLIGHT_PIDFILE_DIR': str(pidfiles),
        'GOALFLIGHT_PIDFILE_DIR': str(pidfiles),
        'GOALFLIGHT_FLEET_DIR': str(scratch / 'fleet'),
        'XDG_STATE_HOME': str(scratch / 'xdg'),
    }


def run_holder(root, run, ticket, ticket_lock, holder_lock, request):
    """Own admission and the process group; persist identity before executing."""
    os.setsid()
    # The incarnation nonce is node-issued and fenced by holder.lock. It is
    # never a controller PID or a PID-only liveness claim.
    state = _read_run_lease(run)
    if not isinstance(state, dict):
        return
    remote_run = {
        'host': socket.gethostname(), 'pid': str(os.getpid()),
        'start_token': uuid.uuid4().hex, 'run_dir': str(run),
        'lease_id': state['lease_id'], 'lease_token': state['lease_token'],
    }
    if state.get('resident_submission') is not True:
        remote_run['address'] = state['destination_address']
    state['remote_run'] = remote_run
    write_json(run / 'lease.json', state)
    token = None
    slot = None
    slot_lock = None
    scratch = None
    tree_started = False
    finalization_bound_hit = False
    queue_waited = False
    reservation_reason = None
    resident_submission = request.get("resident_submission") is True
    admission_deadline = (
        None if resident_submission else
        time.monotonic() + float(request.get('queue_wait_seconds', 30))
    )
    current_boot_session = _boot_session_id() if resident_submission else None
    last_decision = None

    def note_decision(reason):
        nonlocal last_decision
        if reason != last_decision:
            audit(root, {
                "action": "admission-decision", "ticket": state.get("ticket"),
                "lease_id": state.get("lease_id"), "result": reason, "at": time.time(),
            })
            last_decision = reason

    def finalization_retry_delay(workload_gone):
        delay = 0.2
        phase_deadline = state.get("phase_deadline_epoch")
        exit_code = state.get("exit_code")
        exit_collected = (
            state.get("exit_known") is True
            and isinstance(exit_code, int)
            and not isinstance(exit_code, bool)
        )
        if (state.get("phase") == "finalization"
                and (workload_gone or exit_collected)
                and isinstance(phase_deadline, (int, float))
                and not isinstance(phase_deadline, bool)):
            delay = min(delay, max(0.0, phase_deadline - time.time()))
        return delay

    try:
        while token is None:
            cwd_guard = _CwdSnapshotGuard(
                max_fresh_attempts=MAX_OWNERSHIP_CENSUS_ATTEMPTS_PER_PASS,
            )
            reservation_reason = None
            if (run / 'release.json').exists():
                return
            reclaimed = []
            decision = "waiting"
            try:
                # CPU sampling is deliberately outside queue.lock: the holder
                # may have to wait briefly for the first native tick delta.
                measured = sample(root, request.get('python_interpreter', ''))
            except (OSError, ValueError):
                measured = None
            with (root / 'queue.lock').open('a+') as guard:
                fcntl.flock(guard, fcntl.LOCK_EX)
                # Release and admission serialize on this lock. Recheck after
                # acquiring it so a queued lease cannot be admitted after a
                # controller has confirmed its withdrawal.
                if (run / 'release.json').exists():
                    return
                if resident_submission:
                    state = _read_run_lease(run)
                    if not isinstance(state, dict):
                        return
                    expired, reset = submitted_ticket_expired(
                        state, now=awake_monotonic(),
                        boot_session=current_boot_session,
                        ttl_seconds=float(request.get(
                            "queue_wait_seconds", SUBMITTED_TICKET_TTL_SECONDS,
                        )),
                    )
                    if reset:
                        write_json(run / "lease.json", state)
                    if expired:
                        state["release_reason"] = "ticket-expired"
                        state["pending_result"] = {
                            "returncode": EXIT_DEADLINE, "timed_out": True,
                            "status": "expired", "command_started": False,
                        }
                        write_json(run / "result.json", state["pending_result"])
                        write_json(run / "lease.json", state)
                        note_decision("expired")
                        return
                if (state.get("state") == "queued"
                        and _read_cordon_marker() is not None):
                    state["release_reason"] = "cordoned"
                    state["pending_result"] = {
                        "returncode": EXIT_CAPACITY, "timed_out": False,
                        "status": "capacity-refused", "reason": "cordoned",
                        "command_started": False,
                    }
                    write_json(run / "result.json", state["pending_result"])
                    write_json(run / "lease.json", state)
                    note_decision("cordoned")
                    return
                # A holder killed before start never rewrites its lease. Prove
                # that no workload exists, then release it under this lock.
                reclaimed = reclaim_dead_prestart(
                    root.parent, cwd_guard,
                )
                # Tickets are allocated under this same lock. Dead holders
                # cannot strand FIFO: their kernel-held ticket locks are free.
                waiting = []
                submitted_tickets = _submitted_ticket_runs(root.parent)
                for path in sorted((root / 'tickets').iterdir()):
                    if (not path.name.isdecimal()):
                        continue
                    if (path == ticket or locked(path)
                            or int(path.name) in submitted_tickets):
                        waiting.append(path)
                    else:
                        path.unlink(missing_ok=True)
                queue_state = admission_queue_state(root.parent)
                eligible_ticket = None
                if queue_state is not None and waiting:
                    repo_seats_by_project, ticket_limits, exclusive_seats = queue_state
                    eligible_ticket = waiting[0]
                    for candidate_ticket in waiting:
                        ticket_number = int(candidate_ticket.name)
                        policy = ticket_limits.get(ticket_number)
                        if policy is None:
                            eligible_ticket = candidate_ticket
                            break
                        queued_repo, queued_cap, queued_exclusive = policy
                        if queued_exclusive and exclusive_seats:
                            eligible_ticket = None
                            continue
                        if repo_seats_by_project.get(queued_repo, 0) < queued_cap:
                            eligible_ticket = candidate_ticket
                            break
                        eligible_ticket = None
                if eligible_ticket == ticket:
                    try:
                        if measured is None:
                            raise ValueError('unknown admission sample')
                        load = measured.get('load1')
                        busy = measured.get('cpu_busy_fraction')
                        known_load = (
                            type(load) in (int, float) and math.isfinite(load)
                            and type(busy) in (int, float) and math.isfinite(busy)
                        )
                        saturated = (
                            not known_load
                            or (load >= SATURATION_LOAD_FACTOR * measured['p_cores']
                                and busy >= SATURATION_BUSY_FRACTION)
                        )
                        floor_refused = resource_floor_refuses(root)
                        if saturated:
                            decision = "saturated"
                        elif floor_refused:
                            decision = "resource-floor"
                        else:
                            reserved, reservation_reason = reserved_token_indexes(
                                root.parent, token_pool_size=measured['token_pool_size'],
                            )
                            repo = safe_repo(request.get('repo'))
                            repo_seats = (
                                queue_state[0].get(repo, 0)
                                if queue_state is not None else None
                            )
                            exclusive_seats = (
                                queue_state[2] if queue_state is not None else None
                            )
                            exclusive_per_box = request.get('exclusive_per_box') is True
                            max_seats = request.get(
                                'max_concurrent_seats', measured['token_pool_size'],
                            )
                            # Unknown ownership holds every index.
                            if reserved is None:
                                decision = reservation_reason or "token-ownership-unknown"
                            elif exclusive_per_box and exclusive_seats is None:
                                decision = "exclusive-seat-unknown"
                            elif exclusive_per_box and exclusive_seats:
                                decision = "exclusive-per-box"
                            elif repo_seats is None:
                                decision = "repo-seat-unknown"
                            elif repo_seats >= max_seats:
                                decision = "project-cap"
                            else:
                                for index in range(measured['token_pool_size']):
                                    if index in reserved:
                                        continue
                                    token = try_lock(root / 'tokens' / str(index))
                                    if token is not None:
                                        slot, slot_lock = lease_slot(
                                            root.parent, repo, max_seats, state,
                                            token_index=index,
                                            cwd_guard=cwd_guard)
                                        if slot is None:
                                            token.close()
                                            token = None
                                            break
                                        checkout = slot / request['checkout_basename'] \
                                            if request.get('checkout_basename') else slot
                                        state.update(state='admitted', token_index=index,
                                                     sample=measured, slot=str(slot), repo=repo,
                                                     checkout_dir=str(checkout),
                                                     queue_waited=queue_waited)
                                        write_json(run / 'lease.json', state)
                                        ticket.unlink()
                                        decision = "admitted"
                                        audit(root, {
                                            "action": "admission-decision",
                                            "ticket": state.get("ticket"),
                                            "lease_id": state.get("lease_id"),
                                            "result": decision, "at": time.time(),
                                        })
                                        break
                                if token is None:
                                    decision = "tokens"
                    except (OSError, ValueError):
                        decision = "sample-or-policy-unknown"
                elif waiting:
                    decision = "project-cap" if eligible_ticket is None else "earlier-ticket"
            for released_lease in reclaimed:
                if not _release_bundle_basis_pin(root.parent, released_lease):
                    # Reclamation is already published and this holder has no
                    # response channel. Audit the uncertainty without delaying
                    # admission; the leftover ref holds no seat and later GC sweeps it.
                    _report_bundle_basis_pin_release_unknown(
                        root.parent, released_lease, source="run-holder-reclaimed",
                    )
            if token is None:
                note_decision(decision)
            if token is None:
                if (admission_deadline is not None
                        and time.monotonic() >= admission_deadline):
                    state['queue_waited'] = queue_waited
                    exclusive = request.get('exclusive_per_box') is True
                    state['release_reason'] = 'expired' if exclusive else 'capacity-refused'
                    result = {
                        'returncode': EXIT_DEADLINE if exclusive else EXIT_CAPACITY,
                        'timed_out': exclusive,
                        'status': 'expired' if exclusive else 'capacity-refused',
                        'queue_waited': queue_waited,
                        'reason': decision,
                    }
                    if reservation_reason is not None:
                        result['reservation_reason'] = reservation_reason
                        audit(root, {
                            'action': 'token-reservation',
                            'result': 'capacity-refused',
                            'reason': reservation_reason,
                            'lease_id': state.get('lease_id'),
                            'at': time.time(),
                        })
                    state['pending_result'] = result
                    write_json(run / 'result.json', result)
                    return
                queue_waited = True
                admission_sleep(run, request['poll_seconds'])
        ticket_lock.close()
        scratch = _run_scratch_directory(root, state['lease_id'])
        # Admission precedes controller rendering/pushing and command creation.
        # The controller does that bookkeeping and then writes command.json.
        # If the reply was dropped, nobody will. Waiting forever pins the token
        # on a live owner that reap will not touch.
        command_deadline = time.monotonic() + admission_command_window_seconds(
            request['controller_poll_seconds'])
        while not (run / 'command.json').exists():
            if (run / 'release.json').exists():
                return
            if time.monotonic() >= command_deadline:
                state['release_reason'] = 'command-wait'
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False,
                    'error': 'controller did not submit the command before the setup deadline',
                }
                write_json(run / 'result.json', state['pending_result'])
                return
            time.sleep(min(request['poll_seconds'], 0.1))
        command = read_json(run / 'command.json')
        recorded = _read_run_lease(run)
        if isinstance(recorded, dict):
            state.update(recorded)
        sha = (command.get('env') or {}).get('GOALFLIGHT_REMOTE_CI_SHA', '')
        state['sha'] = sha
        setup_deadline = time.monotonic() + SETUP_TIMEOUT_SECONDS
        state['phase'] = 'setup'
        state['phase_started_at'] = time.time()
        state['state'] = 'provisioning'
        state['setup_deadline_epoch'] = time.time() + max(0, setup_deadline - time.monotonic())
        state['phase_deadline_epoch'] = state['setup_deadline_epoch']
        write_json(run / 'lease.json', state)
        env = command.setdefault('env', {})
        if resident_submission:
            box_cap = state['sample'].get('self_cap')
            if type(box_cap) is not int or box_cap <= 0:
                box_cap = 1
            try:
                requested_cap = int(env.get('GOALFLIGHT_REMOTE_CI_SELF_CAP', box_cap))
            except (TypeError, ValueError):
                requested_cap = 1
            if requested_cap <= 0:
                requested_cap = 1
            requested_cap = min(requested_cap, box_cap)
            env['GOALFLIGHT_REMOTE_CI_SELF_CAP'] = str(requested_cap)
            cap_env_name = env.pop('GOALFLIGHT_REMOTE_CI_SELF_CAP_ENV_NAME', None)
            if isinstance(cap_env_name, str) and re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', cap_env_name):
                env[cap_env_name] = str(requested_cap)
            write_json(run / 'command.json', command)
        profile_enabled = env.get('GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED') == '1'
        exit_only = env.get('GOALFLIGHT_REMOTE_CI_EXIT_ONLY') == '1'
        base_env = _minimal_environment() if profile_enabled else os.environ.copy()
        scratch_env = _run_scratch_environment(scratch)
        base_env.update(scratch_env)
        env_set = command.get('env_set', {})
        env_unset = command.get('env_unset', [])
        if (not isinstance(env_set, dict)
                or any(not isinstance(name, str) or not isinstance(value, str)
                       for name, value in env_set.items())
                or not isinstance(env_unset, list)
                or any(not isinstance(name, str) for name in env_unset)):
            raise ValueError('command environment override is invalid')
        for name in env_unset:
            env.pop(name, None)
            base_env.pop(name, None)
        env.update(env_set)
        artifact_limit_bytes = _result_artifact_limit_bytes(env)
        no_progress_timeout = float(env.get(NO_PROGRESS_TIMEOUT_ENV, "1800"))
        if not math.isfinite(no_progress_timeout) or no_progress_timeout <= 0:
            raise ValueError(f"{NO_PROGRESS_TIMEOUT_ENV} must be positive and finite")
        if slot is not None:
            repo_url = (command.get('env') or {}).get('GOALFLIGHT_REMOTE_CI_REPO_URL') or ''
            source_bundle = (command.get('env') or {}).get('GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE') or ''
            checkout = Path(state.get('checkout_dir') or state['slot'])
            try:
                try:
                    base_overlays = json.loads(
                        env.get('GOALFLIGHT_REMOTE_CI_BASE_OVERLAYS_JSON', '[]')
                    )
                except (TypeError, ValueError) as exc:
                    raise BaseOverlayFailure('base overlay configuration is invalid') from exc
                if not isinstance(base_overlays, list):
                    raise BaseOverlayFailure('base overlay configuration must be an array')
                try:
                    seat_sibling_links = json.loads(
                        env.get('GOALFLIGHT_REMOTE_CI_SEAT_SIBLING_LINKS_JSON', '{}')
                    )
                except (TypeError, ValueError) as exc:
                    raise SeatSetupFailure('seat sibling link configuration is invalid') from exc
                incoming = run / "rsync-checkout"
                if incoming.is_dir() and not incoming.is_symlink():
                    source_parent = scratch / "source"
                    source_parent.mkdir(mode=0o700)
                    basename = request.get("checkout_basename") or "checkout"
                    checkout = source_parent / basename
                    incoming.rename(checkout)
                    _install_base_overlays(
                        source_parent, base_overlays, checkout_basename=basename,
                        run=run, deadline=setup_deadline,
                    )
                    _install_seat_sibling_links(source_parent, seat_sibling_links, basename)
                    recorded = _read_run_lease(run)
                    recorded["checkout_dir"] = str(checkout)
                    write_json(run / "lease.json", recorded)
                    env["GOALFLIGHT_REMOTE_CI_CHECKOUT_DIR"] = str(checkout)
                    env.pop("GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE", None)
                    prepared = True
                elif state.get('job_source_ref'):
                    job_checkout = _job_source_checkout(root.parent, state)
                    if (job_checkout is None
                            or state.get('checkout_dir') != str(job_checkout)
                            or not job_checkout.is_dir() or job_checkout.is_symlink()
                            or state.get('job_source_verified') is not True):
                        raise SeatSetupFailure('verified Git source checkout is unavailable')
                    checkout = job_checkout
                    prepared = True
                else:
                    prepared = prepare_slot(
                        root.parent, safe_repo(request.get('repo')), slot, sha,
                        checkout_basename=request.get('checkout_basename', ''),
                        repo_url=repo_url, source_bundle=source_bundle,
                        candidate_sha=(env.get('GOALFLIGHT_REMOTE_CI_CANDIDATE_SHA')
                                       if env.get('GOALFLIGHT_REMOTE_CI_OVERLAY') == '1'
                                       else None),
                        base_overlays=base_overlays,
                        seat_sibling_links=seat_sibling_links,
                        env=base_env if profile_enabled else None,
                        run=run, lease_path=run / 'lease.json', deadline=setup_deadline,
                    )
            except SetupFailure as exc:
                state['release_reason'] = exc.failure_type
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False, 'setup_failure_type': exc.failure_type,
                    'error': str(exc),
                }
                write_json(run / 'result.json', state['pending_result'])
                return
            if not prepared:
                state['release_reason'] = 'source-unavailable'
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False,
                    'error': 'requested SHA could not be fetched and verified'}
                write_json(run / 'result.json', state['pending_result'])
                return
            recorded = _read_run_lease(run)
            if not isinstance(recorded, dict):
                raise ValueError("run lease is unreadable after base preparation")
            state.update(recorded)
            if env.get('GOALFLIGHT_REMOTE_CI_OVERLAY') == '1':
                try:
                    test_files = json.loads(env.get('GOALFLIGHT_REMOTE_CI_TEST_FILES_JSON', '[]'))
                    overlay_ok = overlay_candidate_tests(
                        checkout,
                        env.get('GOALFLIGHT_REMOTE_CI_CANDIDATE_SHA', ''),
                        test_files, env=base_env if profile_enabled else None,
                        run=run, deadline=setup_deadline,
                    )
                except SetupFailure as exc:
                    state['release_reason'] = exc.failure_type
                    state['pending_result'] = {
                        'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                        'command_started': False, 'setup_failure_type': exc.failure_type,
                        'error': str(exc),
                    }
                    write_json(run / 'result.json', state['pending_result'])
                    return
                except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
                    overlay_ok = False
                    overlay_error = str(exc)
                else:
                    overlay_error = 'candidate test overlay could not be applied'
                if not overlay_ok:
                    state['release_reason'] = 'overlay-unavailable'
                    state['pending_result'] = {
                        'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                        'command_started': False, 'error': overlay_error,
                    }
                    write_json(run / 'result.json', state['pending_result'])
                    return
        if resident_submission and (exit_only or env.get('GOALFLIGHT_REMOTE_CI_RESIDENT_CWD') == '1'):
            checkout = Path(
                state.get('checkout_dir') or state.get('slot') or ''
            ).resolve()
            relative_cwd = '' if exit_only else env.get('GOALFLIGHT_REMOTE_CI_CWD_RELATIVE', '')
            if (not isinstance(relative_cwd, str) or Path(relative_cwd).is_absolute()
                    or '..' in Path(relative_cwd).parts):
                raise ValueError('submitted working directory is not checkout-relative')
            command['cwd'] = str((checkout / relative_cwd).resolve())
            owner = read_json(run / 'owner.json')
            values = {
                'box': state.get('box', ''),
                'host': env.get('GOALFLIGHT_REMOTE_CI_HOST', ''),
                'arm': env.get('GOALFLIGHT_REMOTE_CI_ARM', ''),
                'sha': env.get('GOALFLIGHT_REMOTE_CI_SHA', ''),
                'tip_sha': env.get('GOALFLIGHT_REMOTE_CI_TIP_SHA', ''),
                'candidate_sha': env.get('GOALFLIGHT_REMOTE_CI_CANDIDATE_SHA', ''),
                'request_id': state.get('request_id', ''),
                'run_id': state.get('lease_id', ''),
                'lease_id': state.get('lease_id', ''),
                'lease_token': state.get('lease_token', ''),
                'owner_identity': owner.get('owner_identity', ''),
                'run_dir': str(run),
                'managed_run_directory': str(root.parent),
                'token_index': state.get('token_index', ''),
                'overlay': env.get('GOALFLIGHT_REMOTE_CI_OVERLAY', '0'),
                'slot_dir': state.get('slot', ''),
                'checkout_dir': str(checkout),
            }
            if env.get('GOALFLIGHT_REMOTE_CI_EXPAND_RUNNER_TEMPLATE') == '1':
                command['argv'] = _expand_resident_argv(command.get('argv'), values)
            for name, value in values.items():
                if name != 'lease_token':
                    env['GOALFLIGHT_REMOTE_CI_' + name.upper()] = str(value)
            env['GOALFLIGHT_REMOTE_CI_RUN_DIR'] = str(run)
            env['GOALFLIGHT_REMOTE_CI_SLOT_DIR'] = str(state.get('slot') or '')
            env['GOALFLIGHT_REMOTE_CI_RESULT_INDEX'] = str(
                root.parent / 'results' / 'index.jsonl')
            env['GOALFLIGHT_REMOTE_CI_POLICY_OUTCOME'] = (
                'queued' if state.get('queue_waited') is True else 'ran_remote')
            if profile_enabled and request.get('checkout_basename'):
                box_pythonpath = env.get('GOALFLIGHT_REMOTE_CI_BOX_PYTHONPATH', '')
                env['PYTHONPATH'] = _profile_pythonpath(
                    values['checkout_dir'], box_pythonpath,
                )
            env.pop('GOALFLIGHT_REMOTE_CI_RESIDENT_CWD', None)
            env.pop('GOALFLIGHT_REMOTE_CI_EXPAND_RUNNER_TEMPLATE', None)
            env.pop('GOALFLIGHT_REMOTE_CI_CWD_RELATIVE', None)
            env.pop('GOALFLIGHT_REMOTE_CI_BOX_PYTHONPATH', None)
            write_json(run / 'command.json', command)
        if command.get('emit_receipt') is True:
            try:
                checkout = Path(
                    state.get('checkout_dir') or state['slot']
                )
                setup_env = _venv_setup_environment(base_env)
                setup_env['GOALFLIGHT_REMOTE_CI_PROFILE_ENABLED'] = (
                    '1' if profile_enabled else '0'
                )
                setup_env.update(scratch_env)
                environment = {}
                receipt_probes = json.loads(
                    env.get('GOALFLIGHT_REMOTE_CI_RECEIPT_PROBES_JSON', '{}')
                )
                profile_receipt = {}
                profile_interpreter = None
                environment = json.loads(
                    env.get('GOALFLIGHT_REMOTE_CI_ENVIRONMENT_JSON',
                            '{"requirements_file":"requirements-test.txt"}')
                )
                if set(environment) == {
                        'project_file', 'extras', 'base_site_packages'}:
                    raise ValueError(
                        'layered project environments require an explicit interpreter; '
                        'set environment.interpreter to the base environment Python'
                    )
                if set(environment) in (
                        {'requirements_file'}, {'requirements'},
                        {'project_file', 'extras'},
                        {'project_file', 'extras', 'interpreter'},
                        {'project_file', 'extras', 'base_site_packages', 'interpreter'}):
                    interpreter = env.get('GOALFLIGHT_REMOTE_CI_PYTHON_INTERPRETER', '')
                    if 'project_file' in environment:
                        interpreter = environment.get('interpreter', interpreter)
                    requirements = (
                        environment if 'project_file' in environment else
                        environment.get('requirements_file', environment.get('requirements'))
                    )
                    cached_venv_path, requirements_hash = prepare_venv(
                        root.parent, safe_repo(request.get('repo')), checkout,
                        requirements, interpreter, env=setup_env,
                        run=run, deadline=setup_deadline,
                    )
                    venv_path = cached_venv_path
                    if 'project_file' in environment:
                        project_root = (
                            checkout / environment['project_file']
                        ).resolve().parent
                        venv_path, copy_method = _clone_private_project_venv(
                            cached_venv_path, scratch, project_root,
                            env=setup_env, run=run, deadline=setup_deadline,
                        )
                        profile_receipt['private_venv_copy'] = copy_method
                    version = _run_setup(
                        [interpreter, '--version'], cwd=checkout, env=setup_env,
                        run=run, deadline=setup_deadline,
                    )
                    if version.returncode != 0:
                        raise ValueError('configured Python interpreter could not report its version')
                    profile_receipt['environment_version'] = version.stdout.strip()
                    profile_interpreter = str(venv_path / 'bin' / 'python')
                    setup_kwargs = {'env': setup_env, 'run': run,
                                    'deadline': setup_deadline}
                    if 'base_site_packages' in environment:
                        profile_receipt['base_site_packages'] = _layer_base_site_packages(
                            profile_interpreter, environment['base_site_packages'],
                            setup_kwargs=setup_kwargs,
                        )
                    pins = _environment_pinned_packages(
                        checkout, environment, interpreter,
                        setup_kwargs=setup_kwargs,
                    )
                    package_records = _pinned_package_records(
                        profile_interpreter, pins, setup_kwargs=setup_kwargs,
                    )
                    env['GOALFLIGHT_REMOTE_CI_PINNED_PACKAGES_JSON'] = json.dumps(
                        package_records, sort_keys=True,
                    )
                    env['GOALFLIGHT_REMOTE_CI_VENV_PATH'] = str(venv_path)
                    env['GOALFLIGHT_REMOTE_CI_REQUIREMENTS_SHA256'] = requirements_hash
                    env['VIRTUAL_ENV'] = str(venv_path)
                    env['PATH'] = (
                        str(venv_path / 'bin') + os.pathsep
                        + env.get('PATH', setup_env.get('PATH', ''))
                    )
                    setup_env['GOALFLIGHT_REMOTE_CI_VENV_PATH'] = str(venv_path)
                    setup_env['VIRTUAL_ENV'] = str(venv_path)
                    setup_env['PATH'] = (
                        str(venv_path / 'bin') + os.pathsep
                        + setup_env.get('PATH', '')
                    )
                    state['venv_path'] = str(venv_path)
                    state['requirements_sha256'] = requirements_hash
                elif set(environment) == {'interpreter', 'version_probe'}:
                    interpreter = environment['interpreter']
                    if (not isinstance(interpreter, str) or not Path(interpreter).is_absolute()
                            or not os.access(interpreter, os.X_OK)):
                        raise ValueError('declared project interpreter is unavailable')
                    version = _run_setup(
                        environment['version_probe'], cwd=checkout, env=setup_env,
                        run=run, deadline=setup_deadline,
                    )
                    if version.returncode != 0:
                        raise ValueError('declared project interpreter version probe failed: '
                                         + version.stderr[-2000:])
                    profile_receipt['environment_version'] = version.stdout.strip()
                    profile_receipt['environment_interpreter'] = interpreter
                    profile_interpreter = interpreter
                    interpreter_bin = str(Path(interpreter).parent)
                    env['PATH'] = (
                        interpreter_bin + os.pathsep
                        + env.get('PATH', setup_env.get('PATH', ''))
                    )
                    setup_env['PATH'] = (
                        interpreter_bin + os.pathsep + setup_env.get('PATH', '')
                    )
                    env.pop('VIRTUAL_ENV', None)
                    env.pop('GOALFLIGHT_REMOTE_CI_VENV_PATH', None)
                    setup_env.pop('VIRTUAL_ENV', None)
                    setup_env.pop('GOALFLIGHT_REMOTE_CI_VENV_PATH', None)
                    env['GOALFLIGHT_REMOTE_CI_REQUIREMENTS_SHA256'] = ''
                    state['requirements_sha256'] = ''
                else:
                    raise ValueError('invalid project environment recipe')

                outputs = {}
                for name, probe in receipt_probes.items():
                    try:
                        probe_env = setup_env.copy()
                        probe_env.update(env)
                        probe_env.update(scratch_env)
                        result = _run_setup(
                            probe['command'], cwd=checkout, env=probe_env,
                            run=run, deadline=setup_deadline,
                        )
                    except SetupFailure:
                        raise
                    except (OSError, ValueError, subprocess.SubprocessError) as exc:
                        raise ProfileProbeFailure(
                            f"receipt probe {name!r} could not run: {exc}"
                        ) from exc
                    output = result.stdout.strip()
                    if result.returncode != 0:
                        raise ProfileProbeFailure(
                            f"receipt probe {name!r} failed: {result.stderr[-2000:]}"
                        )
                    if 'expected' in probe and output != probe['expected']:
                        raise ProfileProbeFailure(
                            f"receipt probe {name!r} expected {probe['expected']!r}, got {output!r}"
                        )
                    outputs[name] = output
                if outputs:
                    profile_receipt['receipt_probes'] = outputs
                if profile_receipt:
                    env['GOALFLIGHT_REMOTE_CI_PROFILE_RECEIPT_JSON'] = json.dumps(profile_receipt)
                argv = command.get('argv')
                command_profile_prefix = command.get('command_profile_prefix')
                if command_profile_prefix is not None:
                    if (not isinstance(argv, list) or len(argv) < 2
                            or not isinstance(command_profile_prefix, list)
                            or len(command_profile_prefix) != 2
                            or any(not isinstance(value, str) or not value
                                   for value in command_profile_prefix)
                            or not _is_python_interpreter(command_profile_prefix[0])
                            or argv[:2] != command_profile_prefix):
                        raise ValueError(
                            'profile command must match its configured interpreter and script prefix'
                        )
                    checkout_root = checkout.resolve(strict=True)
                    script_path = (
                        checkout_root / command_profile_prefix[1]
                    ).resolve(strict=True)
                    if (checkout_root not in script_path.parents
                            or not script_path.is_file()):
                        raise ValueError(
                            'profile command script must resolve to a file inside the checkout'
                        )
                    if profile_interpreter:
                        argv[0] = profile_interpreter
                    argv[1] = str(script_path)
                elif profile_enabled and not exit_only:
                    if (not isinstance(argv, list) or len(argv) < 3
                            or not isinstance(argv[0], str)
                            or not _is_python_interpreter(argv[0])
                            or argv[1:3] != ['-m', 'pytest']
                            or not profile_interpreter):
                        raise ValueError(
                            'profile command must use a leading Python interpreter and python -m pytest'
                        )
                    argv[0] = profile_interpreter
                write_json(run / 'command.json', command)
            except ProfileProbeFailure as exc:
                state['release_reason'] = exc.failure_type
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False, 'setup_failure_type': exc.failure_type,
                    'error': str(exc),
                }
                write_json(run / 'result.json', state['pending_result'])
                return
            except SetupFailure as exc:
                state['release_reason'] = exc.failure_type
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False, 'setup_failure_type': exc.failure_type,
                    'error': 'test virtualenv setup failed: ' + str(exc),
                }
                write_json(run / 'result.json', state['pending_result'])
                return
            except (OSError, ValueError, RuntimeError, KeyError, TypeError,
                    subprocess.SubprocessError) as exc:
                state['release_reason'] = 'venv-unavailable'
                state['pending_result'] = {
                    'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                    'command_started': False,
                    'error': 'test virtualenv setup failed: ' + str(exc)}
                write_json(run / 'result.json', state['pending_result'])
                return
        state['state'] = 'running'
        state['started_at'] = time.time()
        cpu_timeout = float(command['timeout'])
        wall_timeout = _execution_wall_timeout(
            cpu_timeout, command.get('wall_timeout'),
        )
        state['cpu_timeout_seconds'] = cpu_timeout
        state['wall_timeout_seconds'] = wall_timeout
        state['deadline_epoch'] = state['started_at'] + no_progress_timeout
        write_json(run / 'lease.json', state)
        if resource_floor_refuses(root):
            # The host guard refused the start. This is not a dead workload.
            state['release_reason'] = 'capacity-refused'
            write_json(run / 'result.json', {
                'returncode': EXIT_CAPACITY, 'timed_out': False,
                'status': 'capacity-refused', 'reason': 'resource-floor'})
            return
        env = base_env.copy()
        env.update(command['env'])
        env.update(scratch_env)
        if (command.get('emit_receipt') is True
                and set(environment) == {'interpreter', 'version_probe'}):
            env.pop('VIRTUAL_ENV', None)
            env.pop('GOALFLIGHT_REMOTE_CI_VENV_PATH', None)
        env['GOALFLIGHT_REMOTE_CI_REMOTE_PID'] = state['remote_run']['pid']
        env.pop('GOALFLIGHT_REMOTE_CI_LEASE_RECORD_JSON', None)
        env.pop('GOALFLIGHT_REMOTE_CI_LEASE_TOKEN', None)
        env.pop('GOALFLIGHT_REMOTE_CI_REMOTE_START_TOKEN', None)
        env['GOALFLIGHT_REMOTE_CI_SLOT_DIR'] = state.get('slot') or ''
        env['GOALFLIGHT_REMOTE_CI_RUN_DIR'] = str(run)
        env['GOALFLIGHT_REMOTE_CI_RESULT_INDEX'] = str(root.parent / 'results' / 'index.jsonl')
        checkout_root = Path(state.get('checkout_dir') or state.get('slot') or '').resolve()
        requested_cwd = Path(command.get('cwd') or checkout_root).resolve()
        if ((checkout_root not in requested_cwd.parents and requested_cwd != checkout_root)
                or not requested_cwd.is_dir()):
            state['release_reason'] = 'cwd-unavailable'
            state['pending_result'] = {
                'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                'command_started': False,
                'error': 'forwarded working directory is outside the prepared checkout or missing',
            }
            write_json(run / 'result.json', state['pending_result'])
            return
        # launchd starts a new job, so it cannot inherit the token fd. The
        # holder keeps that fd. Admission follows the lease, not the flock.
        launched = _submit_workload(
            run, state, command['argv'], env, str(requested_cwd),
            command_profile_prefix=command.get('command_profile_prefix'),
        )
        if isinstance(launched, str):
            state['release_reason'] = 'launch-failed'
            state['pending_result'] = {
                'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
                'command_started': False, 'error': launched}
            _remember_identity(run, state)
            write_json(run / 'result.json', state['pending_result'])
        elif launched is None:
            tree_started = False
            if not clear_tree(root.parent, state, run):
                state['release_reason'] = 'unknown-tree'
            else:
                result = _terminal_result(state)
                result['status'] = 'died'
                result['error'] = 'workload exited before its process group was recorded'
                if result['returncode'] == 0:
                    result['returncode'] = 2
                write_json(run / 'result.json', result)
        else:
            tree_started = True
            leader, leader_start, _pgid, _workload_process = launched
            # The lease already names the process group. The wrapper's marker identifies
            # when its command starts, so launch delay is not in the deadline.
            if _await_command_started(run, leader, leader_start):
                state['started_at'] = (run / 'command-started').stat().st_mtime
                state['deadline_epoch'] = state['started_at'] + no_progress_timeout
            state['command_started'] = (run / 'command-started').is_file()
            if state['command_started']:
                state['phase'] = 'execution'
                state['phase_started_at'] = state['started_at']
                state['phase_deadline_epoch'] = state['deadline_epoch']
            write_json(run / 'lease.json', state)
            execution_started = time.monotonic()
            last_progress_at = execution_started
            last_progress_sample = float("-inf")
            progress_cpu = 0.0
            progress_sizes = dict.fromkeys(("stdout", "stderr", "pytest-results.xml"), 0)
            next_wall_warning = 1
            warning_bytes = 0
            deadline_result = None
            cpu_tracker = {"seconds": None, "failures": 0, "fallback": False}
            cpu_samples = {}
            marker_cache = {}
            physical_memory_bytes = _physical_memory_bytes()
            memory_cap_bytes = physical_memory_bytes // 4 if physical_memory_bytes else None
            state["physical_memory_bytes"] = physical_memory_bytes
            state["memory_cap_bytes"] = memory_cap_bytes
            last_progress = 0
            last_scan = 0.0
            last_memory_scan = time.monotonic() - MEMORY_SAMPLE_INTERVAL_SECONDS
            sampled_cpu = None
            memory_latch_persisted = [False]

            def sample_memory():
                nonlocal last_memory_scan, last_scan, sampled_cpu
                now = time.monotonic()
                if (state.get("memory_limit_latched") is True
                        or now - last_memory_scan < MEMORY_SAMPLE_INTERVAL_SECONDS):
                    return
                last_memory_scan = now
                memory_sample = {}
                try:
                    sampled_cpu = _sample_workload_cpu(
                        run, state, cpu_samples, footprint_sample=memory_sample,
                        marker_cache=marker_cache,
                    )
                except Exception:
                    sampled_cpu = None
                _update_cpu_sample_state(sampled_cpu, cpu_tracker)
                last_scan = time.monotonic()
                cancel_path = run / "cancel.json"
                if (cancel_path.exists()
                        and identity_matches(run, read_json(cancel_path))):
                    return
                if (memory_sample.get("unreadable")
                        and not state.get("memory_sample_incomplete_logged")):
                    state["memory_sample_incomplete_logged"] = True
                    _append_run_log(run, "memory.log", "memory sample had unreadable members")
                if not memory_sample.get("readable", 0):
                    return
                pressure = _memory_pressure_level()
                memory_sample["memorystatus_level"] = pressure
                decision = _memory_limit_decision(
                    memory_sample, state, physical_memory_bytes,
                )
                if (decision and cancel_path.exists()
                        and identity_matches(run, read_json(cancel_path))):
                    return
                state.update(
                    footprint_bytes=memory_sample["footprint_bytes"],
                    memorystatus_level=pressure,
                )
                members = _member_map(state)
                members.update(memory_sample["members"])
                state["members"] = [{"pid": pid, "start": list(start)}
                    for pid, start in sorted(members.items())]
                if decision:
                    reason, threshold = decision
                    pending = {
                        "returncode": 137, "timed_out": False,
                        "status": "MEMORY_LIMIT", "reason": reason,
                        "threshold_bytes": threshold,
                        "peak_footprint_bytes": state["peak_footprint_bytes"],
                        "memory_cap_bytes": memory_cap_bytes,
                        "top_processes": memory_sample["top_processes"][:3],
                        "command_started": (run / "command-started").is_file(),
                    }
                    state.update(pending_result=pending, memory_limit_latched=True,
                                 release_reason="memory-limit")
                try:
                    write_json(run / "lease.json", state)
                except OSError:
                    pass
                else:
                    if decision:
                        memory_latch_persisted[0] = True
                if decision:
                    top = ",".join(f"{r['pid']}:{r['name']}={r['footprint_bytes']}"
                                    for r in pending["top_processes"])
                    _append_run_log(
                        run, "stderr", f"MEMORY_LIMIT reason={reason} peak="
                        f"{pending['peak_footprint_bytes']} cap={memory_cap_bytes} "
                        f"threshold={threshold} top={top}",
                    )

            def sample_during_clear():
                sample_memory()
                if state.get("memory_limit_latched") and not memory_latch_persisted[0]:
                    try:
                        write_json(run / "lease.json", state)
                    except OSError:
                        return
                    memory_latch_persisted[0] = True

            while True:
                now = time.monotonic()
                sample_memory()
                if state.get("memory_limit_latched") is True:
                    if not memory_latch_persisted[0]:
                        try:
                            write_json(run / "lease.json", state)
                        except OSError:
                            time.sleep(0.05)
                            continue
                        memory_latch_persisted[0] = True
                    if not _publish_terminal_result(
                            root.parent, run, state, state["pending_result"],
                            on_clear=sample_during_clear):
                        gone = _same_process(leader, leader_start) is False
                        if _publish_finalization_bound_result(run, state, workload_gone=gone):
                            finalization_bound_hit = True
                            break
                        time.sleep(finalization_retry_delay(gone))
                        continue
                    break
                _reap_holder_children()
                same = _same_process(leader, leader_start)
                cancel_path = run / 'cancel.json'
                cancelled = cancel_path.exists() and identity_matches(run, read_json(cancel_path))
                now = time.monotonic()
                artifact_overflow = _oversized_result_artifact(run, artifact_limit_bytes)
                if artifact_overflow is not None:
                    artifact_name, artifact_size = artifact_overflow
                    pending = {
                        'returncode': EXIT_ARTIFACT_LIMIT, 'timed_out': False,
                        'status': 'artifact-limit', 'artifact': artifact_name,
                        'size_bytes': artifact_size, 'cap_bytes': artifact_limit_bytes,
                        'error': (
                            f'{artifact_name} result artifact reached {artifact_size} bytes; '
                            f'cap is {artifact_limit_bytes} bytes'
                        ),
                        'command_started': (run / 'command-started').is_file(),
                    }
                    state['release_reason'] = 'artifact-limit'
                    if not _publish_terminal_result(
                            root.parent, run, state, pending, on_clear=sample_during_clear):
                        if _publish_finalization_bound_result(
                                run, state, workload_gone=same is False):
                            finalization_bound_hit = True
                            break
                        time.sleep(finalization_retry_delay(same is False))
                        continue
                    break
                if now - last_scan >= 0.5:
                    sampled_cpu = _sample_workload_cpu(run, state, cpu_samples)
                    _update_cpu_sample_state(sampled_cpu, cpu_tracker)
                    last_scan = now
                progress_sampled = now - last_progress_sample >= 0.5
                if progress_sampled:
                    last_progress_sample = now
                    cpu_seconds = cpu_tracker["seconds"]
                    cpu_accounting_fallback = cpu_tracker["fallback"]
                    # CPU only counts as progress while the CPU budget applies.
                    if (not cpu_accounting_fallback and cpu_seconds is not None
                            and cpu_seconds > progress_cpu):
                        progress_cpu = cpu_seconds
                        last_progress_at = now
                    for filename, previous_size in progress_sizes.items():
                        try:
                            size = (run / filename).stat().st_size
                        except OSError:
                            continue
                        if filename == 'stdout':
                            last_progress = size
                        if filename == 'stderr':
                            # Holder warnings do not establish workload progress.
                            size -= warning_bytes
                        if size > previous_size:
                            last_progress_at = now
                        progress_sizes[filename] = size
                    cpu_sample_failures = cpu_tracker["failures"]
                    state['heartbeat_at'] = time.time()
                    if state.get('phase') == 'execution':
                        state['deadline_epoch'] = (
                            state['heartbeat_at'] + no_progress_timeout - (now - last_progress_at)
                        )
                        state['phase_deadline_epoch'] = state['deadline_epoch']
                    state['cpu_seconds'] = (
                        None if cpu_accounting_fallback or sampled_cpu is None
                        else cpu_seconds
                    )
                    state['cpu_sample_failures'] = cpu_sample_failures
                    state['cpu_accounting_fallback'] = cpu_accounting_fallback
                    state['cpu_accounting'] = cpu_tracker['accounting']
                    state['last_progress'] = last_progress
                    state['wall_seconds'] = now - execution_started
                    write_json(run / 'lease.json', state)
                cpu_seconds = cpu_tracker["seconds"]
                cpu_accounting_fallback = cpu_tracker["fallback"]
                wall_seconds = now - execution_started
                if same is not False and not cancelled and deadline_result is None:
                    while next_wall_warning <= 2 and wall_seconds >= next_wall_warning * wall_timeout:
                        warning_bytes += _append_run_log(
                            run, 'stderr', f'WARN slow-run: wall={wall_seconds:.1f}s '
                            f'passed {next_wall_warning}x wall_timeout_seconds={wall_timeout:g}s',
                        )
                        next_wall_warning += 1
                last_progress_age = now - last_progress_at
                deadline_kind = _execution_deadline_kind(
                    cpu_seconds, last_progress_age if progress_sampled and same is not False else 0,
                    cpu_timeout, no_progress_timeout,
                    # A failed scan makes this sample unknown immediately;
                    # never use a stale total for an early CPU kill.
                    cpu_accounting_fallback=(
                        cpu_accounting_fallback or sampled_cpu is None
                    ),
                )
                if deadline_kind is not None and deadline_result is None:
                    deadline_result = {
                        'returncode': EXIT_DEADLINE, 'timed_out': True,
                        'status': 'killed-by-deadline',
                        'deadline_kind': deadline_kind,
                        'wall_seconds': wall_seconds,
                        'cpu_seconds': (
                            None if cpu_accounting_fallback or sampled_cpu is None
                            else cpu_seconds
                        ),
                        'cpu_accounting_fallback': cpu_accounting_fallback,
                        'cpu_accounting': cpu_tracker['accounting'],
                        'last_progress': last_progress,
                        'command_started': (run / 'command-started').is_file(),
                    }
                    if deadline_kind == 'no-progress':
                        deadline_result['error'] = (
                            f'INCOMPLETE: no-progress window={no_progress_timeout:g}s '
                            f'last-progress age={last_progress_age:.3f}s'
                        )
                    else:
                        deadline_result['error'] = 'INCOMPLETE: CPU budget exhausted'
                if cancelled or deadline_result is not None:
                    # Keep clearing after the leader dies, preserving the first deadline result.
                    pending = ({
                        'returncode': EXIT_CANCELLED, 'timed_out': False,
                        'status': 'cancelled',
                        'command_started': (run / 'command-started').is_file(),
                    } if cancelled else deadline_result)
                    if not _publish_terminal_result(
                            root.parent, run, state, pending, on_clear=sample_during_clear):
                        if state.get("memory_limit_latched") is not True:
                            state['release_reason'] = (
                                'cancelled' if cancelled else 'node-timeout'
                            )
                        if _publish_finalization_bound_result(
                                run, state, workload_gone=same is False):
                            finalization_bound_hit = True
                            break
                        time.sleep(finalization_retry_delay(same is False))
                        continue
                    if state.get("memory_limit_latched") is not True:
                        state['release_reason'] = 'cancelled' if cancelled else 'node-timeout'
                    if not cancelled and state.get("memory_limit_latched") is not True:
                        state['deadline_kind'] = deadline_result['deadline_kind']
                        state['wall_seconds'] = wall_seconds
                        state['cpu_seconds'] = (
                            None if cpu_accounting_fallback or sampled_cpu is None
                            else cpu_seconds
                        )
                        state['cpu_accounting_fallback'] = cpu_accounting_fallback
                        state['cpu_accounting'] = cpu_tracker['accounting']
                        state['last_progress'] = last_progress
                    break
                if same is None:
                    # Unreadable is not an exit. Treating it as one starts
                    # cleanup while the leader may still be alive.
                    time.sleep(0.05)
                    continue
                if same is False:
                    _capture_exit_status(run, state, wait=True)
                    state['command_started'] = (run / 'command-started').is_file()
                    pending = _terminal_result(state)
                    if not _publish_terminal_result(
                            root.parent, run, state, pending, on_clear=sample_during_clear):
                        if _publish_finalization_bound_result(
                                run, state, workload_gone=True):
                            finalization_bound_hit = True
                            break
                        time.sleep(finalization_retry_delay(True))
                        continue
                    break
                time.sleep(0.05)
            if (tree_started and state.get('release_reason') != 'unknown-tree'
                    and not finalization_bound_hit):
                while True:
                    _reap_holder_children()
                    if clear_tree(root.parent, state, run):
                        break
                    if _publish_finalization_bound_result(
                            run, state,
                            workload_gone=(
                                _same_process(leader, leader_start) is False
                            ),
                    ):
                        finalization_bound_hit = True
                        break
                    workload_gone = _same_process(leader, leader_start) is False
                    time.sleep(finalization_retry_delay(workload_gone))
    except BaseException as exc:
        pending = state.get("pending_result")
        write_json(run / 'result.json', dict(pending) if (
            state.get("memory_limit_latched") is True and isinstance(pending, dict)
        ) else {
            'returncode': 2, 'timed_out': False, 'status': 'setup-failed',
            'command_started': (run / 'command-started').is_file(), 'error': str(exc)})
    finally:
        _reap_holder_children()
        ticket.unlink(missing_ok=True)
        try:
            _release_holder(root, run, state, token)
        finally:
            # Removal is proved before release. Do not take a published
            # release back: that window lets a second run share the token.
            # A holder that is leaving with the job still present stays
            # draining so the next reap retries the removal.
            if slot_lock is not None:
                slot_lock.close()
            ticket_lock.close()
            holder_lock.close()
            # Every holder triggers a bounded due pass after releasing its
            # resources, including resident and pre-command exits.
            _gc_managed_runs_if_due(root.parent)


def _fork_run_holder(root, run, ticket, request, ticket_lock, holder_lock,
                     queue_guard=None, close_handles=()):
    """Transfer the flocks to a detached run holder and return its child PID."""
    try:
        pid = os.fork()
    except OSError:
        ticket_lock.close()
        holder_lock.close()
        return False
    if pid == 0:
        if queue_guard is not None:
            queue_guard.close()
        for handle in close_handles:
            if isinstance(handle, int):
                os.close(handle)
            elif handle is not None:
                handle.close()
        with open(os.devnull, "r+") as null:
            for fd in (0, 1, 2):
                os.dup2(null.fileno(), fd)
        try:
            run_holder(root, run, ticket, ticket_lock, holder_lock, request)
        finally:
            os._exit(0)
    ticket_lock.close()
    holder_lock.close()
    return pid


def _finish_queued_submission(root, run, state, status, reason, *, cwd_guard=None):
    result = {
        "returncode": EXIT_CANCELLED if status == "cancelled" else EXIT_DEADLINE,
        "timed_out": status != "cancelled",
        "status": status,
        "command_started": False,
    }
    state["release_reason"] = reason
    state["pending_result"] = result
    write_json(run / "result.json", result)
    return _mark_released(
        root.parent, run, state, reason, cwd_guard=cwd_guard,
    )


def _gc_uploads(managed, *, apply=True, boot_session=None):
    """Expire interrupted private uploads; an open upload flock always wins."""
    events = []
    for path in iter_upload_dirs(managed):
        try:
            handle = try_lock(path / "upload.lock")
        except FileNotFoundError:
            continue  # The submitter atomically published it after our scan.
        if handle is None:
            continue
        try:
            try:
                lease = _read_run_lease(path)
                if not isinstance(lease, dict):
                    raise ValueError("invalid private upload metadata")
            except (OSError, ValueError):
                try:
                    lease = read_json(path / "upload-start.json")
                    if (not isinstance(lease, dict)
                            or isinstance(lease.get("ticket_awake_started"), bool)
                            or not isinstance(lease.get("ticket_awake_started"), (int, float))):
                        lease = None
                except (OSError, ValueError):
                    lease = None
                if lease is None:
                    # A crash can happen between mkdir and the first durable
                    # write. Start the TTL on recovery; wall mtime includes
                    # sleep and cannot prove awake time.
                    expired = False
                    if apply:
                        lease = {
                            "lease_id": path.name,
                            "repo": None,
                            "resident_submission": True,
                            "ticket_awake_started": awake_monotonic(),
                            "ticket_boot_session": boot_session,
                        }
                        write_json(path / "upload-start.json", lease)
                        if not _fsync_file(path / "upload-start.json"):
                            lease = None
                else:
                    expired, reset = submitted_ticket_expired(
                        lease, boot_session=boot_session,
                        ttl_seconds=UPLOAD_TTL_SECONDS,
                    )
                    if reset and apply:
                        write_json(path / "upload-start.json", lease)
            else:
                expired, reset = submitted_ticket_expired(
                    lease, boot_session=boot_session, ttl_seconds=UPLOAD_TTL_SECONDS,
                )
                if reset and apply:
                    write_json(path / "lease.json", lease)
            if not expired:
                continue
            if apply:
                if (lease is not None and lease.get("repo") is not None
                        and lease.get("rsync_upload") is not True
                        and not _release_bundle_basis_pin(managed, lease)):
                    events.append((None, "upload-cleanup-deferred"))
                    continue
                shutil.rmtree(path)
            events.append((None, "upload-expired"))
        finally:
            handle.close()
    return events


def _admit_once(managed, *, boot_session=None, singleton_lock=None, holder_pids=None):
    root = managed / "admission"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    tickets = root / "tickets"
    tickets.mkdir(parents=True, exist_ok=True, mode=0o700)
    events = _gc_uploads(managed, boot_session=boot_session)
    released = []
    cwd_guard = _CwdSnapshotGuard(
        max_fresh_attempts=MAX_OWNERSHIP_CENSUS_ATTEMPTS_PER_PASS,
    )
    guard = _with_queue_lock(
        root, deadline=time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS,
    )
    try:
        submitted = _submitted_ticket_runs(managed)
        for number, (_run, _state) in submitted.items():
            ticket_path = tickets / f"{number:020d}"
            if not ticket_path.exists():
                ticket_path.touch()
                if not _fsync_file(ticket_path):
                    ticket_path.unlink(missing_ok=True)
                    events.append((number, "ticket-restore-failed"))
        for ticket in sorted(tickets.iterdir()):
            if not ticket.name.isdecimal():
                continue
            number = int(ticket.name)
            entry = submitted.get(number)
            if entry is None:
                stale_lock = try_lock(ticket)
                if stale_lock is None:
                    events.append((number, "legacy-ticket-held"))
                else:
                    stale_lock.close()
                    ticket.unlink(missing_ok=True)
                    events.append((number, "legacy-ticket-stale"))
                continue

            run, state = entry
            ticket_lock = try_lock(ticket)
            if ticket_lock is None:
                continue
            holder_lock = try_lock(run / "holder.lock")
            if holder_lock is None:
                ticket_lock.close()
                events.append((number, "holder-active"))
                continue
            try:
                current = _read_run_lease(run)
            except FileNotFoundError:
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "lease-disappeared"))
                continue
            except (OSError, ValueError, TypeError) as exc:
                ticket_lock.close()
                holder_lock.close()
                events.append((number, f"lease-unreadable: {exc}"))
                continue
            if current is _LEASE_ABSENT:
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "lease-disappeared"))
                continue
            if not isinstance(current, dict):
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "lease-unreadable: lease is not an object"))
                continue
            if not _resident_pre_admission(current):
                ticket.unlink(missing_ok=True)
                ticket_lock.close()
                holder_lock.close()
                continue
            if (run / "release.json").exists() or (run / "cancel.json").exists():
                released_lease = _finish_queued_submission(
                    root, run, current, "cancelled", "cancelled",
                    cwd_guard=cwd_guard,
                )
                if released_lease is None:
                    ticket_lock.close()
                    holder_lock.close()
                    events.append((number, "cancelled-release-deferred"))
                    continue
                released.append(released_lease)
                ticket.unlink(missing_ok=True)
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "cancelled"))
                continue
            expired, reset = submitted_ticket_expired(
                current, now=awake_monotonic(), boot_session=boot_session,
            )
            if reset:
                write_json(run / "lease.json", current)
            if expired:
                released_lease = _finish_queued_submission(
                    root, run, current, "expired", "ticket-expired",
                    cwd_guard=cwd_guard,
                )
                if released_lease is None:
                    ticket_lock.close()
                    holder_lock.close()
                    events.append((number, "expired-release-deferred"))
                    continue
                released.append(released_lease)
                ticket.unlink(missing_ok=True)
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "expired"))
                continue
            try:
                request = read_json(run / "request.json")
                if (current.get("state") != "queued" or not isinstance(request, dict)
                        or request.get("resident_submission") is not True
                        or not (run / "command.json").is_file()):
                    raise ValueError("submitted request is incomplete")
            except (OSError, ValueError, TypeError, AttributeError) as exc:
                state = current
                state["pending_result"] = {
                    "returncode": 2, "timed_out": False,
                    "status": "setup-failed", "command_started": False,
                    "error": str(exc),
                }
                write_json(run / "result.json", state["pending_result"])
                released_lease = _mark_released(
                    managed, run, state, "invalid-submission",
                    cwd_guard=cwd_guard,
                )
                if released_lease is None:
                    ticket_lock.close()
                    holder_lock.close()
                    events.append((number, "invalid-release-deferred"))
                    continue
                released.append(released_lease)
                ticket.unlink(missing_ok=True)
                ticket_lock.close()
                holder_lock.close()
                events.append((number, "invalid-submission"))
                continue
            pid = _fork_run_holder(
                root, run, ticket, request, ticket_lock, holder_lock,
                queue_guard=guard, close_handles=(singleton_lock,))
            if pid:
                if holder_pids is not None:
                    holder_pids.add(pid)
                events.append((number, "holder-started"))
            else:
                events.append((number, "holder-start-failed"))
    finally:
        guard.close()
    for lease in released:
        if not _release_bundle_basis_pin(managed, lease):
            # The admission pass reports through events; include the lease id
            # there while preserving the already-published cancellation/expiry.
            events.append((
                lease.get("ticket"),
                f"bundle-basis-pin-release-unknown lease_id={lease.get('lease_id')}",
            ))
    events.extend(reap_workload_lost(managed))
    events.extend(_gc_managed_runs_if_due(managed))
    return events


def admit_once(managed):
    """Run one resident admission pass, fenced by the per-box flock."""
    managed = Path(managed)
    root = managed / "admission"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock = try_lock(root / "admit-loop.lock")
    if lock is None:
        return [(None, "already-running")]
    try:
        return _admit_once(managed, boot_session=_boot_session_id(), singleton_lock=lock)
    finally:
        lock.close()


def _rsync_admitter_marker(root):
    try:
        marker = read_json(root / "admit-loop-rsync.json")
        pid = marker["pid"]
        started = _as_start(marker["start"])
        if (type(pid) is int and pid > 0 and started is not None
                and _same_process(pid, started) is True):
            return marker
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return None


def admit_loop(managed, *, interval=ADMIT_LOOP_INTERVAL_SECONDS):
    """Keep queued submitted tickets moving without a controller connection."""
    managed = pin_managed_root(Path(managed))
    root = managed / "admission"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock = try_lock(root / "admit-loop.lock")
    if lock is None:
        print("admit-loop already running", flush=True)
        return
    holder_pids = set()
    audit_cursor, cursor_warning = _load_audit_forward_cursor(root)
    cursor_warning_reported = cursor_warning is not None
    cursor_needs_persist = cursor_warning in (
        "cursor-write", "cursor-unreadable-write-failed",
    )
    if cursor_warning in ("cursor-unreadable", "cursor-unreadable-write-failed"):
        print(
            "admit-loop audit-cursor-unreadable=1 forwarding_from=end",
            flush=True,
        )
    elif cursor_warning is not None:
        print(f"admit-loop audit-cursor-error kind={cursor_warning}", flush=True)
    marker = root / "admit-loop-rsync.json"
    try:
        with contextlib.suppress(OSError):
            write_json(marker, {"pid": os.getpid(), "start": _start_time(os.getpid()),
                                "rsync_manifest": "delta-v1"})
        while True:
            started = awake_monotonic()
            for pid in tuple(holder_pids):
                try:
                    reaped, _status = os.waitpid(pid, os.WNOHANG)
                except OSError as exc:
                    if exc.errno == errno.ECHILD:
                        reaped = pid
                    else:
                        print(
                            f"admit-loop waitpid-error pid={pid} errno={exc.errno}",
                            flush=True,
                        )
                        continue
                if reaped:
                    holder_pids.remove(pid)
            try:
                events = _admit_once(
                    managed, boot_session=_boot_session_id(), singleton_lock=lock,
                    holder_pids=holder_pids,
                )
            except Exception as exc:
                print(f"admit-loop decision=error detail={exc}", flush=True)
                events = []
            for ticket, result in events:
                print(f"admit-loop ticket={ticket if ticket is not None else '-'} decision={result}",
                      flush=True)
            try:
                audit_cursor, cursor_error = _print_bundle_basis_pin_release_events(
                    root, audit_cursor, force_save=cursor_needs_persist,
                )
                cursor_needs_persist = cursor_error is not None
                if cursor_error is not None and not cursor_warning_reported:
                    print(
                        f"admit-loop audit-cursor-write-error errno={cursor_error.errno}",
                        flush=True,
                    )
                    cursor_warning_reported = True
            except OSError as exc:
                print(f"admit-loop audit-read-error errno={exc.errno}", flush=True)
            remaining = interval - (awake_monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)
    finally:
        with contextlib.suppress(OSError):
            marker.unlink(missing_ok=True)
        lock.close()


def _find_submission(managed, request_id, arm):
    seen = set()
    for path in (*iter_run_dirs(managed), *iter_retained_dirs(managed)):
        if path.name in seen:
            continue
        seen.add(path.name)
        try:
            lease = _read_run_lease(path)
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            lease = None
        if lease is _LEASE_ABSENT:
            continue
        if not isinstance(lease, dict):
            try:
                sidecar = read_json(path / "request.json")
            except (OSError, ValueError):
                sidecar = None
            if (isinstance(sidecar, dict)
                    and sidecar.get("resident_submission") is True
                    and sidecar.get("request_id") != request_id):
                continue
            if (isinstance(sidecar, dict)
                    and sidecar.get("resident_submission") is True
                    and sidecar.get("request_id") == request_id
                    and sidecar.get("arm") != arm):
                continue
            raise ValueError("an unreadable submitted lease may match this request")
        try:
            owner = read_json(path / "owner.json")
        except (OSError, ValueError):
            owner = {}
        if isinstance(owner, dict):
            lease.update(owner)
        if (lease.get("resident_submission") is True
                and lease.get("request_id") == request_id
                and lease.get("arm") == arm):
            return _retained_run(managed, path), lease
    return None


def _command_identity(command):
    value = dict(command)
    env = dict(value.get("env") or {})
    env.pop("GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE", None)
    value["env"] = env
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _expand_resident_argv(argv, values):
    if not isinstance(argv, list) or any(not isinstance(arg, str) for arg in argv):
        raise ValueError("submitted runner argv template must be a string array")
    expanded = []
    for token in argv:
        value = token
        for name, replacement in values.items():
            value = value.replace("{" + name + "}", str(replacement))
        if "{" in value or "}" in value:
            raise ValueError("submitted runner argv contains an unknown placeholder")
        expanded.append(value)
    return expanded


def _consume_submit_bundle(stream, size, expected_digest):
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        chunk = stream.read(min(64 * 1024, remaining))
        if not isinstance(chunk, bytes) or not chunk:
            raise ValueError("candidate bundle stream ended before its declared size")
        if len(chunk) > remaining:
            raise ValueError("candidate bundle stream exceeded its declared size")
        digest.update(chunk)
        remaining -= len(chunk)
    if stream.read(1):
        raise ValueError("candidate bundle stream exceeded its declared size")
    if digest.hexdigest() != expected_digest:
        raise ValueError("candidate bundle SHA-256 digest mismatch")
    return digest.hexdigest()


def _submission_matches(run, lease, request, command_hash, bundle_digest, basis_commit):
    try:
        stored = read_json(run / "request.json")
        owner = read_json(run / "owner.json")
    except (OSError, ValueError):
        return False
    if not isinstance(stored, dict) or not isinstance(owner, dict):
        return False
    incoming_owner = request.get("owner")
    if not isinstance(incoming_owner, dict):
        return False
    if (stored.get("rsync_source_id") != request.get("rsync_source_id")
            or stored.get("candidate_bundle_sha256") != bundle_digest
            or stored.get("command_sha256") not in (None, command_hash)
            or stored.get("basis_commit") != (basis_commit.lower() if basis_commit else None)
            or stored.get("repo") != safe_repo(request.get("repo"))
            or stored.get("max_concurrent_seats") != request.get("max_concurrent_seats")
            or stored.get("exclusive_per_box", False)
            != request.get("exclusive_per_box", False)
            or stored.get("checkout_basename") != request.get("checkout_basename", "")
            or lease.get("owner_identity") != incoming_owner.get("owner_identity")
            or lease.get("owner_pid") != incoming_owner.get("owner_pid")
            or lease.get("owner_start_token") != incoming_owner.get("owner_start_token")
            or lease.get("owner_host") != incoming_owner.get("owner_host")):
        return False
    if stored.get("command_sha256") is None:
        try:
            current = read_json(run / "command.json")
        except (OSError, ValueError):
            return False
        return _command_identity(current) == command_hash
    return True


class _CordonRefused(Exception):
    pass


def _submit_ticket(managed, root, request, max_seats, checkout_basename):
    request_id = request.get("request_id")
    arm = request.get("arm")
    owner = request.get("owner")
    repo = safe_repo(request.get("repo"))
    if not isinstance(request_id, str) or not request_id or not isinstance(arm, str) or not arm:
        raise ValueError("submit requires request_id and arm")
    if not isinstance(owner, dict) or not owner:
        raise ValueError("submit requires an owner identity")
    command = request.get("command")
    if not isinstance(command, dict):
        raise ValueError("submit requires a command object")
    argv = command.get("argv")
    env = command.get("env")
    timeout = command.get("timeout")
    if (not isinstance(argv, list) or not argv
            or any(not isinstance(arg, str) or "\x00" in arg for arg in argv)):
        raise ValueError("submit command argv must be a non-empty string array")
    if (not isinstance(env, dict)
            or any(not isinstance(key, str) or not isinstance(value, str)
                   or "\x00" in key or "\x00" in value for key, value in env.items())):
        raise ValueError("submit command env must contain string values")
    submitted_self_cap = env.get("GOALFLIGHT_REMOTE_CI_SELF_CAP")
    if submitted_self_cap is not None and (
            not re.fullmatch(r"[0-9]+", submitted_self_cap)
            or int(submitted_self_cap) <= 0):
        raise ValueError("GOALFLIGHT_REMOTE_CI_SELF_CAP must be a positive integer")
    if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0):
        raise ValueError("submit command timeout must be positive and finite")
    _execution_wall_timeout(timeout, command.get("wall_timeout"))
    sha = env.get("GOALFLIGHT_REMOTE_CI_SHA")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", sha):
        raise ValueError("submit command must name GOALFLIGHT_REMOTE_CI_SHA")
    source_id = request.get("rsync_source_id")
    if source_id is not None and not _rsync_admitter_marker(root):
        raise ValueError(
            "rsync source rejected before publication: resident admitter does not support it"
        )
    bundle_stream = request.get("_candidate_bundle_stream")
    bundle_size = request.get("candidate_bundle_size")
    expected_digest = None
    basis_commit = None
    if source_id is None:
        if (request.get("candidate_bundle_stream") is not True
                or not hasattr(bundle_stream, "read")
                or isinstance(bundle_size, bool) or not isinstance(bundle_size, int)):
            raise ValueError("submit requires a streamed candidate bundle")
        if bundle_size > MAX_SUBMIT_BUNDLE_BYTES:
            raise ValueError("candidate bundle exceeds the 512 MiB limit")
        if bundle_size < 1:
            raise ValueError("candidate bundle is empty")
        expected_digest = request.get("candidate_bundle_sha256")
        if not isinstance(expected_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_digest):
            raise ValueError("submit requires a candidate bundle SHA-256 digest")
        basis_commit = request.get("basis_commit")
        if basis_commit is not None and (
                not isinstance(basis_commit, str)
                or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", basis_commit)):
            raise ValueError("basis_commit must be a full Git commit id")
    elif bundle_stream is not None or request.get("basis_commit") is not None:
        raise ValueError("submit requires exactly one source transport")
    controller_poll_seconds = request.get("controller_poll_seconds", 1.0)
    admission_command_window_seconds(controller_poll_seconds)
    poll_seconds = request.get("poll_seconds", 1.0)
    if (isinstance(poll_seconds, bool) or not isinstance(poll_seconds, (int, float))
            or not math.isfinite(poll_seconds) or poll_seconds <= 0):
        raise ValueError("poll_seconds must be positive and finite")
    queue_wait_seconds = request.get("queue_wait_seconds", SUBMITTED_TICKET_TTL_SECONDS)
    if (isinstance(queue_wait_seconds, bool)
            or not isinstance(queue_wait_seconds, (int, float))
            or not math.isfinite(queue_wait_seconds) or queue_wait_seconds <= 0):
        raise ValueError("queue_wait_seconds must be positive and finite")

    command_hash = _command_identity(command)
    existing = _find_submission(managed, request_id, arm)
    if existing is not None:
        existing_run, existing_lease = existing
        duplicate_digest = (
            _consume_submit_bundle(bundle_stream, bundle_size, expected_digest)
            if source_id is None else None
        )
        if not _submission_matches(
                existing_run, existing_lease, request, command_hash,
                duplicate_digest, basis_commit):
            raise ValueError("request_id/arm already names a different submitted ticket")
        return record(existing_run)

    stored_request = {
        "resident_submission": True,
        "request_id": request_id,
        "arm": arm,
        "owner": owner,
        "repo": repo,
        "max_concurrent_seats": max_seats,
        "exclusive_per_box": request.get("exclusive_per_box", False),
        "checkout_basename": checkout_basename,
        "python_interpreter": request.get("python_interpreter", ""),
        "poll_seconds": poll_seconds,
        "controller_poll_seconds": controller_poll_seconds,
        "queue_wait_seconds": queue_wait_seconds,
        "result_tail_bytes": request.get("result_tail_bytes", DEFAULT_RESULT_TAIL_BYTES),
    }
    run = None
    basis_pinned = False
    ticket_path = None
    published = False
    upload_lock = None
    try:
        with _with_queue_lock(root):
            if _read_cordon_marker() is not None:
                refusal = _capacity_refusal_record(managed, request, "cordoned")
            else:
                refusal = None
                uploads = managed / "uploads"
                uploads.mkdir(mode=0o700, exist_ok=True)
                runs = managed / "runs"
                runs.mkdir(mode=0o700, exist_ok=True)
                lease_id = uuid.uuid4().hex
                run = uploads / lease_id
                run.mkdir(mode=0o700)
                upload_lock = try_lock(run / "upload.lock")
                if upload_lock is None:
                    raise ValueError("could not lock private upload")
                upload_start = {
                    "lease_id": lease_id,
                    "repo": repo,
                    "resident_submission": True,
                    "queue_wait_seconds": queue_wait_seconds,
                    "ticket_awake_started": awake_monotonic(),
                    "ticket_boot_session": _boot_session_id(),
                }
                write_json(run / "upload-start.json", upload_start)
                if not _fsync_file(run / "upload-start.json"):
                    raise ValueError("private upload start time could not be made durable")
                for name in ("stdout", "stderr"):
                    (run / name).touch()
                _new_ticket_lease(
                    managed, root, request, None, run, max_seats,
                    checkout_basename, state="uploading", resident_submission=True,
                )
        if refusal is not None:
            if source_id is None:
                _consume_submit_bundle(bundle_stream, bundle_size, expected_digest)
            return refusal

        if basis_commit is not None:
            pinned = pin_bundle_basis(
                managed, repo, run.name, record(run)["lease_token"],
                basis_commit=basis_commit, run=run,
            )
            if pinned is None:
                raise ValueError(
                    "basis commit is no longer available; retry submit with a full candidate bundle"
                )
            basis_pinned = True

        bundle_digest_hex = None
        if source_id is None:
            bundle_path = run / "source.bundle"
            bundle_digest = hashlib.sha256()
            remaining = bundle_size
            with bundle_path.open("xb") as output:
                os.fchmod(output.fileno(), 0o600)
                while remaining:
                    chunk = bundle_stream.read(min(64 * 1024, remaining))
                    if not isinstance(chunk, bytes) or not chunk:
                        raise ValueError("candidate bundle stream ended before its declared size")
                    if len(chunk) > remaining:
                        raise ValueError("candidate bundle stream exceeded its declared size")
                    output.write(chunk)
                    bundle_digest.update(chunk)
                    remaining -= len(chunk)
                if bundle_stream.read(1):
                    raise ValueError("candidate bundle stream exceeded its declared size")
                output.flush()
            if bundle_digest.hexdigest() != expected_digest:
                raise ValueError("candidate bundle SHA-256 digest mismatch")
            if not _fsync_file(bundle_path):
                raise ValueError("candidate bundle could not be made durable")
            if basis_commit is not None:
                verify_deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
                with _repo_pool_lock(
                        managed, repo, run=run, deadline=verify_deadline) as (repo_root, lock_fd):
                    mirror = _ensure_mirror(
                        repo_root, run=run, deadline=verify_deadline, lock_fd=lock_fd,
                    )
                    verified = _pool_git(
                        mirror, ["bundle", "verify", str(bundle_path)],
                        run=run, deadline=verify_deadline, lock_fd=lock_fd,
                    )
                    if verified.returncode != 0:
                        detail = verified.stderr.strip() or "Git rejected the bundle prerequisites"
                        raise ValueError(f"candidate bundle verification failed: {detail}")
            bundle_digest_hex = bundle_digest.hexdigest()
            stored_request.update(candidate_bundle=bundle_path.name,
                                  candidate_bundle_sha256=bundle_digest_hex)
        else:
            try:
                stored_request["lease_id"] = lease_id
                _take_rsync_source(managed, source_id, run, stored_request, sha)
            except (OSError, ValueError) as exc:
                raise ValueError(f"rsync source rejected before publication: {exc}") from exc
            stored_request["rsync_source_id"] = source_id
        stored_request.update(
            protocol_version=PROTOCOL_VERSION,
            basis_commit=basis_commit.lower() if basis_commit else None,
            command_sha256=command_hash,
        )
        command = dict(command)
        command["env"] = dict(env)

        # GC scans uploads and published leases under pool.lock. Keep the
        # namespace move inside that lock so a scan cannot miss both owners.
        publication_guard = (
            _repo_pool_lock(managed, repo,
                            deadline=time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS)
            if basis_pinned else contextlib.nullcontext()
        )
        duplicate_run = None
        with publication_guard as publication, _with_queue_lock(root) as guard:
            if _read_cordon_marker() is not None:
                raise _CordonRefused()
            duplicate = _find_submission(managed, request_id, arm)
            if duplicate is not None:
                duplicate_run, duplicate_lease = duplicate
                if not _submission_matches(
                        duplicate_run, duplicate_lease, request, command_hash,
                        bundle_digest_hex, basis_commit):
                    raise ValueError(
                        "request_id/arm already names a different submitted ticket"
                    )
            else:
                counter = root / "sequence.json"
                sequence = (read_json(counter) if counter.exists() else 0) + 1
                write_json(counter, sequence)
                if not _fsync_file(counter):
                    raise ValueError("ticket sequence could not be made durable")
                destination = runs / lease_id
                stored_request["ticket"] = sequence
                write_json(run / "request.json", stored_request)
                # A holder from before rsync support fails closed on the
                # absent bundle if the admitter is downgraded mid-flight.
                command["env"]["GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE"] = str(destination / "source.bundle")
                write_json(run / "command.json", command)
                lease = _read_run_lease(run)
                if not isinstance(lease, dict):
                    raise ValueError("private upload lease is unreadable")
                lease.update(state="queued", ticket=sequence, run_directory=str(destination))
                if basis_commit is not None:
                    lease["basis_commit"] = basis_commit.lower()
                write_json(run / "lease.json", lease)
                for name in ("lease.json", "request.json", "command.json"):
                    if not _fsync_file(run / name):
                        raise ValueError("submitted ticket metadata could not be made durable")
                run.rename(destination)
                run = destination
                published = True
                if not _fsync_file(run) or not _fsync_file(uploads):
                    raise ValueError("submitted ticket publication could not be made durable")
                ticket_path = root / "tickets" / f"{sequence:020d}"
                if ticket_path.exists():
                    raise ValueError("ticket sequence already exists")
                ticket_lock = try_lock(ticket_path)
                holder_lock = try_lock(run / "holder.lock")
                if ticket_lock is None or holder_lock is None:
                    if ticket_lock is not None:
                        ticket_lock.close()
                    if holder_lock is not None:
                        holder_lock.close()
                    raise ValueError("could not reserve submitted ticket locks")
                if not _fsync_file(ticket_path):
                    ticket_lock.close()
                    holder_lock.close()
                    raise ValueError("submitted ticket could not be made durable")
                _fork_run_holder(
                        root, run, ticket_path, stored_request, ticket_lock,
                        holder_lock, queue_guard=guard,
                        close_handles=(upload_lock, publication[1] if publication else None))
        if duplicate_run is not None:
            if basis_pinned and not _release_bundle_basis_pin(
                    managed, record(run)):
                raise ValueError("duplicate upload basis hold could not be released")
            shutil.rmtree(run, ignore_errors=True)
            return record(duplicate_run)
    except BaseException as exc:
        cleaned = True
        if not published and run is not None:
            if ticket_path is not None:
                ticket_path.unlink(missing_ok=True)
            if not basis_pinned or _release_bundle_basis_pin(managed, record(run)):
                shutil.rmtree(run, ignore_errors=True)
            else:
                cleaned = False
        if isinstance(exc, _CordonRefused) and cleaned:
            with _with_queue_lock(root):
                return _capacity_refusal_record(managed, request, "cordoned")
        raise
    finally:
        if upload_lock is not None:
            upload_lock.close()
    return record(run)


def dispatch(request):
    _timing_mark("handler_entry")
    configured_path = request.get('node_path')
    previous_path = os.environ.get('PATH')
    if isinstance(configured_path, str):
        os.environ['PATH'] = configured_path
    try:
        return _dispatch(request)
    finally:
        if previous_path is None:
            os.environ.pop('PATH', None)
        else:
            os.environ['PATH'] = previous_path


def _health_tokens(managed, token_pool_size):
    if type(token_pool_size) is not int or token_pool_size <= 0:
        return {'total': None, 'free': None, 'in_use': None,
                'reservation_reason': 'invalid-token-pool-size'}
    reserved, reservation_reason = reserved_token_indexes(
        managed, token_pool_size=token_pool_size,
    )
    used = {index for index in range(token_pool_size)
            if locked(managed / 'admission' / 'tokens' / str(index))}
    if reserved is None:
        used.update(range(token_pool_size))
    else:
        used.update(index for index in reserved if index < token_pool_size)
    tokens = {
        'total': token_pool_size,
        'free': token_pool_size - len(used),
        'in_use': len(used),
    }
    if reservation_reason is not None:
        tokens['reservation_reason'] = reservation_reason
    return tokens


def _reap_for_node_request(managed, *, target_run=None):
    """Give node requests a bounded background or targeted reap pass."""
    return reap_workload_lost(
        managed,
        deadline=time.monotonic() + WORKLOAD_REAP_PASS_SECONDS,
        run_limit=(WORKLOAD_REAP_PASS_RUN_LIMIT if target_run is None else None),
        target_run=target_run,
    )


def _dispatch(request):
    managed = pin_managed_root(Path(request['managed_root']))
    operation = request['operation']
    if operation == 'env-check':
        return _env_check(managed, request)
    root = managed / 'admission'
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    for name in ('tokens', 'tickets'):
        (root / name).mkdir(exist_ok=True, mode=0o700)
    for name in ('runs', 'results', 'keep', 'quarantine'):
        (managed / name).mkdir(exist_ok=True, mode=0o700)
    if operation in {'enqueue', 'submit'}:
        admission_command_window_seconds(request.get('controller_poll_seconds'))
        token_pool_size = request.get('token_pool_size')
        max_seats = request.get('max_concurrent_seats', request.get('token_pool_size'))
        if (type(token_pool_size) is not int or token_pool_size <= 0
                or type(max_seats) is not int or max_seats < 0
                or max_seats > token_pool_size):
            raise ValueError('max_concurrent_seats must be between zero and token_pool_size')
        if type(request.get('exclusive_per_box', False)) is not bool:
            raise ValueError('exclusive_per_box must be a boolean')
        request['exclusive_per_box'] = request.get('exclusive_per_box', False)
        request['max_concurrent_seats'] = max_seats
        request['repo'] = safe_repo(request.get('repo'))
        checkout_basename = request.get('checkout_basename', '')
        if (not isinstance(checkout_basename, str)
                or checkout_basename in {'.', '..'}
                or '/' in checkout_basename or '\\' in checkout_basename):
            raise ValueError('checkout_basename must be one directory name')
    admission_busy = False
    _timing_mark("admission_lock_wait_start")
    if operation == 'health':
        guard = try_lock(root / 'queue.lock')
        admission_busy = guard is None
    else:
        guard = _with_queue_lock(root)
    if guard is not None:
        _timing_mark("admission_lock_acquired")
        try:
            policy_path = root / 'policy.json'
            policy = {key: request[key] for key in ('p_cores', 'token_pool_size')}
            if not policy_path.exists():
                write_json(policy_path, policy)
            elif operation in {'enqueue', 'submit'} and read_json(policy_path) != policy:
                shared_policy = read_json(policy_path)
                differing = [key for key in ('p_cores', 'token_pool_size')
                             if shared_policy.get(key) != policy.get(key)]
                raise ValueError(
                    f'shared box policy differs for {", ".join(differing)}: '
                    f'box policy={shared_policy}; request={policy}'
                )
        finally:
            guard.close()
    if operation == "enqueue":
        _reap_for_node_request(managed)
    if operation == "cordon":
        measured = _verify_cordon_hostname(request)
        reason = request.get("reason")
        by = request.get("by")
        if not isinstance(reason, str) or not reason.strip() or "\x00" in reason:
            raise ValueError("cordon requires a non-empty reason")
        if not isinstance(by, str) or not by.strip() or "\x00" in by:
            raise ValueError("cordon requires an operator identity")
        with _with_queue_lock(root):
            marker = {
                "schema": "goalflight.remote-ci.cordon.v1",
                "reason": reason.strip(),
                "by": by.strip(),
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }
            _write_cordon_marker(marker)
            return _cordon_status(managed)
    if operation == "uncordon":
        _verify_cordon_hostname(request)
        with _with_queue_lock(root):
            _remove_cordon_marker()
            return _cordon_status(managed)
    if operation == "cordon-status":
        with _with_queue_lock(root):
            return _cordon_status(managed)
    if operation in {"rsync-open", "rsync-prerequisites", "rsync-mint", "rsync-seal", "rsync-discard"}:
        return _rsync_source(managed, request)
    if operation == "rsync-basis":
        marker = _rsync_admitter_marker(root)
        ready = sys.platform == "darwin" and shutil.which("rsync") is not None and marker is not None
        # The hash-pinned RPC helper handles env-check and prerequisite imports.
        # The separately deployed admitter gates the new manifest format.
        capability = {"rsync_source": ready, "rsync_env_check": ready,
                      "rsync_prerequisites": ready, "commit": None}
        candidates = request.get("basis_candidates")
        if ready and candidates is not None:
            if not isinstance(candidates, list) or not 1 <= len(candidates) <= 64:
                raise ValueError("invalid rsync basis candidates")
            candidates = [_rsync_basis_id(sha) for sha in candidates]
            repo = safe_repo(request.get("repo"))
            deadline = time.monotonic() + POOL_LOCK_OPERATION_TIMEOUT_SECONDS
            with _repo_pool_lock(managed, repo, deadline=deadline) as (repo_root, lock_fd):
                mirror = repo_root / "mirror.git"
                if mirror.is_dir() and not mirror.is_symlink():
                    for sha in candidates:
                        if _mirror_has_commit(mirror, sha, deadline=deadline, lock_fd=lock_fd):
                            capability.update(commit=sha, basis_negotiated=True)
                            break
                    else:
                        if _confirmed_bundle_basis_locked(mirror, deadline, lock_fd):
                            capability["more_candidates"] = True
        elif ready:
            capability["commit"] = confirmed_bundle_basis(managed, request.get("repo"))
        if ready and marker.get("rsync_manifest") == "delta-v1":
            capability["rsync_manifest"] = "delta-v1"
        return capability
    if operation == 'bundle-basis':
        if request.get('lease_id') is None:
            return {'commit': confirmed_bundle_basis(managed, request.get('repo'))}
        return {'commit': pin_bundle_basis(
            managed, request.get('repo'), request.get('lease_id'),
            request.get('lease_token'), request.get('basis_commit'),
        )}
    if operation == 'cleanup-legacy-slots':
        if type(request.get('apply', False)) is not bool:
            raise ValueError('apply must be a boolean')
        return cleanup_legacy_slots(
            managed, request.get('repo'), apply=request.get('apply', False),
        )
    if operation == 'submit':
        return _submit_ticket(managed, root, request, max_seats, checkout_basename)
    if operation == 'enqueue':
        _timing_mark("enqueue_sample_start")
        sample(root, request.get('python_interpreter', ''))
        _timing_mark("enqueue_sample_end")
        destination_address = ssh_peer_address()
        measured_hostname = socket.gethostname()
        _timing_mark("queue_lock_wait_start")
        with (root / 'queue.lock').open('a+') as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            _timing_mark("queue_lock_acquired")
            if _read_cordon_marker() is not None:
                return _capacity_refusal_record(managed, request, "cordoned")
            counter = root / 'sequence.json'
            sequence = (read_json(counter) if counter.exists() else 0) + 1
            write_json(counter, sequence)
            lease_id = uuid.uuid4().hex
            try:
                gc_lock = try_lock(managed / ".remote-ci-run-gc.lock")
            except OSError:
                gc_lock = None
            if gc_lock is not None:
                try:
                    gc_run_bodies(managed, request, True, cap_deletions=True)
                finally:
                    gc_lock.close()
            run = managed / 'runs' / lease_id
            run.mkdir(mode=0o700)
            (run / 'stdout').touch()
            (run / 'stderr').touch()
            ticket = root / 'tickets' / f'{sequence:020d}'
            ticket_lock = try_lock(ticket)
            holder_lock = try_lock(run / 'holder.lock')
            _timing_mark("lease_create_start")
            state = _new_ticket_lease(
                managed, root, request, sequence, run, max_seats,
                checkout_basename, measured_hostname=measured_hostname,
                destination_address=destination_address,
            )
            _timing_mark("lease_create_end")
            _timing_mark("holder_fork_start")
            if not _fork_run_holder(
                    root, run, ticket, request, ticket_lock, holder_lock,
                    queue_guard=guard):
                ticket.unlink(missing_ok=True)
                raise ValueError('could not start the enqueue holder')
            _timing_mark("holder_fork_end")
        _gc_missing_remote_ci_jobs_if_due(managed)
        return record(run)
    if operation == 'list':
        repo_filter = request.get('repo')
        if repo_filter is not None and (not isinstance(repo_filter, str) or not repo_filter):
            raise ValueError('repo filter must be a non-empty string')
        active_only = request.get('active_only', False)
        if type(active_only) is not bool:
            raise ValueError('active_only must be a boolean')
        lease_id_filter = request.get('lease_id')
        request_id_filter = request.get('request_id')
        arm_filter = request.get('arm')
        if lease_id_filter is not None and (
                not isinstance(lease_id_filter, str) or not lease_id_filter):
            raise ValueError('lease_id filter must be a non-empty string')
        if request_id_filter is not None and (
                not isinstance(request_id_filter, str) or not request_id_filter):
            raise ValueError('request_id filter must be a non-empty string')
        if arm_filter is not None and (not isinstance(arm_filter, str) or not arm_filter):
            raise ValueError('arm filter must be a non-empty string')
        rows = []
        seen = set()
        for path in (*iter_run_dirs(managed), *iter_retained_dirs(managed)):
            if path.name in seen:
                continue
            seen.add(path.name)
            path = _retained_run(managed, path)
            try:
                value = record(path)
            except FileNotFoundError:
                continue
            except (OSError, ValueError):
                # Preserve visibility of the unreadable item without making
                # it a node-wide verdict for unrelated callers.
                unreadable = {
                    "state": "UNREADABLE",
                    "run_directory": str(path),
                    "path": str(path / "lease.json"),
                    "lease_id": path.name,
                    "lease_token": None,
                }
                try:
                    request = read_json(path / "request.json")
                except (OSError, ValueError):
                    request = None
                if isinstance(request, dict):
                    for key in ("request_id", "arm", "resident_submission"):
                        if key in request:
                            unreadable[key] = request[key]
                value = unreadable
            # Scoped lists keep live and unreadable leases; exact identifiers can find releases.
            if value.get('state') != 'UNREADABLE':
                value_repo = value.get('repo')
                if (repo_filter is not None and isinstance(value_repo, str)
                        and value_repo and value_repo != repo_filter):
                    continue
                if lease_id_filter is not None and path.name != lease_id_filter:
                    continue
                if (request_id_filter is not None
                        and value.get('request_id') != request_id_filter):
                    continue
                if arm_filter is not None and value.get('arm') != arm_filter:
                    continue
                has_exact_selector = (
                    lease_id_filter is not None or request_id_filter is not None
                )
                if (active_only and not has_exact_selector
                        and value.get('state') == 'released'):
                    continue
            rows.append(value)
        return rows
    if operation == 'gc':
        if request.get('apply'):
            _gc_missing_remote_ci_jobs_if_due(managed, force=True)
        lock = try_lock(managed / ".remote-ci-run-gc.lock")
        if lock is None:
            return [{"class": "UNKNOWN", "gc_class": "gc_pass", "bytes": 0,
                     "path": str(managed), "reason": "another-gc-pass-is-running"}]
        try:
            return gc_managed_runs(
                managed, request, bool(request.get('apply')),
                operator_pass=True,
            )
        finally:
            lock.close()
    if operation == 'health':
        try:
            last_gc = read_json(managed / ".remote-ci-run-gc")
            if not isinstance(last_gc, dict):  # Legacy timestamp-only stamp.
                last_gc = None
        except (OSError, ValueError):
            last_gc = None
        try:
            free_disk_gib = shutil.disk_usage(managed).free / (1024 ** 3)
        except OSError:
            free_disk_gib = None
        marker = _read_cordon_marker()
        if marker is not None:
            return {
                'status': 'unknown',
                'reason': 'cordoned',
                'cordoned': True,
                'cordon': marker,
                'gui_session_exists': None, 'last_gc': last_gc,
                'load': {'hostname': socket.gethostname()},
                'peer_address': ssh_peer_address(),
                'free_disk_gib': free_disk_gib,
                'tokens': _health_tokens(managed, request.get('token_pool_size')),
                'missing_required_paths': [],
                'admission_busy': admission_busy,
            }
        required_paths = request.get('required_paths', [])
        if (not isinstance(required_paths, list)
                or any(not isinstance(path, str) or not Path(path).is_absolute()
                       for path in required_paths)):
            raise ValueError('required_paths must contain absolute paths')
        missing_paths = [path for path in required_paths if not Path(path).exists()]
        if resource_floor_refuses(root):
            return {
                'status': 'capacity',
                'reason': 'resource-floor',
                'resource_floor_refuses': True,
                'gui_session_exists': None, 'last_gc': last_gc,
                'load': {'hostname': socket.gethostname()},
                'peer_address': ssh_peer_address(),
                'tokens': _health_tokens(managed, request.get('token_pool_size')),
                'missing_required_paths': missing_paths,
                'admission_busy': admission_busy,
            }
        if admission_busy:
            measured = sample(
                root, request.get('python_interpreter', ''),
                fallback_policy={
                    key: request[key] for key in ('p_cores', 'token_pool_size')
                },
            )
        else:
            measured = sample(root, request.get('python_interpreter', ''))
        peer_address = ssh_peer_address()
        load = measured['load1']
        measured['load_within_p_cores'] = (
            load <= measured['p_cores']
            if isinstance(load, (int, float)) and not isinstance(load, bool)
            else None
        )
        # Health is an advisory snapshot. Do not reclaim leases or hold the
        # admission lock while scanning ownership; admission remains authoritative.
        tokens = _health_tokens(managed, measured['token_pool_size'])
        return {'status': 'healthy', 'gui_session_exists': None, 'last_gc': last_gc,
                'load': measured, 'peer_address': peer_address, 'tokens': tokens,
                'free_disk_gib': free_disk_gib,
                'missing_required_paths': missing_paths,
                'admission_busy': admission_busy}
    run = _retained_run(managed, Path(request['run_dir']))
    if not _run_is_managed(managed, run):
        if operation == 'status':
            managed_run_roots = (
                managed / 'runs', managed / 'resident-results',
                managed / 'admission' / 'runs',
            )
            try:
                run_parent = run.parent.resolve()
                managed_run_path = (
                    not run.is_symlink()
                    and any(run_parent == root.resolve() for root in managed_run_roots)
                )
            except OSError:
                managed_run_path = False
            if not managed_run_path:
                raise ValueError('run directory is outside managed admission runs')
            archived = archived_run(managed, run.name)
            if archived is not None:
                archived_lease = archived.get('lease')
                if not isinstance(archived_lease, dict):
                    measured_hostname = archived.get('measured_hostname')
                    archived_lease = {
                        'lease_id': archived.get('run_id'),
                        'lease_token': archived.get('lease_token'),
                        'request_id': archived.get('request_id'),
                        'arm': archived.get('arm'),
                        'repo': archived.get('repo'),
                        'sha': archived.get('sha'),
                        'slot': archived.get('slot'),
                        'run_directory': (
                            archived.get('run_directory') or archived.get('body_path')
                        ),
                        'state': 'released',
                        'release_reason': archived.get('status'),
                        'released_at': archived.get('finish'),
                        'measured_hostname': measured_hostname,
                        'destination_address': archived.get('destination_address'),
                        'sample': (
                            {'hostname': measured_hostname}
                            if isinstance(measured_hostname, str) else {}
                        ),
                    }
                    box = archived.get('box')
                    if isinstance(box, str) and box:
                        archived_lease['box'] = box
                if archived.get('lease_token') != request.get('lease_token'):
                    raise ValueError('lease token does not match')
                if not (archived.get('body_path') == str(run)
                        or archived.get('run_directory') == str(run)
                        or archived_lease.get('run_directory') == str(run)):
                    raise ValueError('run directory does not match archived result')
                if isinstance(archived.get('result'), dict):
                    if (not isinstance(archived_lease.get('measured_hostname'), str)
                            or not isinstance(archived_lease.get('destination_address'), str)):
                        raise ValueError(
                            'archived run result has expired node route metadata'
                        )
                    cached = dict(archived_lease)
                    cached.update(
                        state='released', run_directory=str(run),
                        result=archived['result'], holder_alive=False,
                        command_present=True,
                    )
                    return cached
            elif not re.fullmatch(r'[0-9a-f]{32}', run.name):
                raise ValueError('run id was never issued')
        if operation == 'clear':
            _audit_clear_refusal(
                managed, {}, request,
                'run directory is outside managed admission runs',
            )
        if operation == 'status':
            raise ValueError(
                'run result has expired from the retained index and per-run markers'
            )
        raise ValueError('run directory is outside managed admission runs')
    _timing_mark("run_lease_read_start")
    state = record(run)
    _timing_mark("run_lease_read_end")
    if request.get('lease_token') != state['lease_token']:
        if operation == 'clear':
            _audit_clear_refusal(
                managed, state, request, 'lease token does not match',
            )
        raise ValueError('lease token does not match')
    if operation in {'prepare-source', 'verify-source', 'abandon-source'}:
        return job_source_rpc(managed, run, request, operation)
    if operation == 'status':
        _reap_for_node_request(managed, target_run=run)
        state = record(run)
        _timing_mark("status_snapshot_start")
        state['holder_alive'] = locked_existing(run / 'holder.lock')
        state['command_present'] = (run / 'command.json').is_file()
        result_path = run / 'result.json'
        if result_path.exists():
            tail_bytes = request.get('result_tail_bytes', DEFAULT_RESULT_TAIL_BYTES)
            if (isinstance(tail_bytes, bool) or not isinstance(tail_bytes, int)
                    or tail_bytes < 1):
                raise ValueError('result_tail_bytes must be a positive integer')
            if tail_bytes > MAX_RESULT_TAIL_BYTES:
                raise ValueError(
                    f'result tail request {tail_bytes} bytes exceeds cap '
                    f'{MAX_RESULT_TAIL_BYTES} bytes'
                )
            state['result'] = read_json(result_path)
            archived = archived_run(managed, state.get('lease_id'))
            archived_result = archived.get('result') if isinstance(archived, dict) else None
            archived_streams = (
                archived_result.get('streams')
                if isinstance(archived_result, dict) else None
            )
            if (isinstance(archived_streams, dict)
                    and all(name in archived_streams for name in ('stdout', 'stderr'))):
                state['result']['streams'] = archived_streams
            else:
                state['result']['streams'] = {
                    name: stream_receipt(run / name, tail_bytes)
                    for name in ('stdout', 'stderr')
                }
            if (isinstance(state['result'], dict)
                    and (state['result'].get('status') == 'workload-lost'
                         or state.get('release_reason') == 'workload-lost'
                         or state['result'].get('finalization_bound_exceeded') is True)):
                _record_workload_lost_harvest(root, run)
        _timing_mark("status_snapshot_end")
        return state
    if operation == 'fetch':
        if not (run / 'result.json').is_file():
            raise ValueError('stream fetch is available only after result.json exists')
        if request.get('artifact') is not None:
            return fetch_artifact(run, request)
        archived = archived_run(managed, state.get('lease_id'))
        archived_result = archived.get('result') if isinstance(archived, dict) else None
        archived_streams = (
            archived_result.get('streams')
            if isinstance(archived_result, dict) else None
        )
        stream_name = request.get('stream')
        archived_stream_receipt = (
            archived_streams.get(stream_name)
            if isinstance(archived_streams, dict) else None
        )
        original_size = (
            archived_stream_receipt.get('size_bytes')
            if isinstance(archived_stream_receipt, dict) else None
        )
        return fetch_stream(
            run, request, original_stream_size=original_size,
        )
    if operation == 'start':
        # Serialized existence checks prevent a second command for one lease.
        command = request.get('command')
        if isinstance(command, dict) and command.get('wall_timeout') is not None:
            _execution_wall_timeout(
                command.get('timeout'), command.get('wall_timeout'),
            )
        with (run / 'command.lock').open('a+') as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            state = record(run)
            source_id = request.get("rsync_source_id")
            command_path = run / "command.json"
            rejection = None
            if state['state'] != 'admitted' or not locked(run / 'holder.lock'):
                rejection = 'run does not hold admission'
            elif (run / 'release.json').exists() or (run / 'cancel.json').exists():
                rejection = 'run release is pending'
            if rejection:
                if source_id is not None and not command_path.exists():
                    return {"status": "start-unavailable", "reason": rejection}
                raise ValueError(rejection)
            if source_id is not None:
                command["env"]["GOALFLIGHT_REMOTE_CI_SOURCE_BUNDLE"] = str(run / "source.bundle")
            if command_path.exists():
                existing = read_json(run / 'command.json')
                if existing != request['command']:
                    raise ValueError('run already started with different command content')
                return state
            if source_id is None:
                write_json(command_path, request['command'])
            else:
                try:
                    _take_rsync_source(
                        managed, source_id, run, state,
                        request["command"]["env"]["GOALFLIGHT_REMOTE_CI_SHA"],
                    )
                except (OSError, ValueError, KeyError) as exc:
                    # No successful publication and command.lock excludes
                    # competing starts. Remove any partially adopted source.
                    _remove_setup_tree(run / "rsync-checkout")
                    return {"status": "source-rejected", "reason": str(exc)}
                write_json(command_path, command)
        return state
    if operation == 'cancel':
        queued_cancel = False
        queued_cancel_deferred = False
        released_lease = None
        with (run / 'command.lock').open('a+') as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            state = record(run)
            expected = request.get('expected_owner')
            if not isinstance(expected, dict):
                raise ValueError('expected_owner is required')
            if expected != read_json(run / 'owner.json'):
                return {'status': 'owned'}
            identity = request.get('identity') or state.get('remote_run')
            if ((state.get('state') == 'queued' or _resident_pre_admission(state))
                    and (identity is not None or state.get('resident_submission') is True)):
                queue_guard = _with_queue_lock(root)
                try:
                    state = record(run)
                    if state.get('state') == 'queued' or _resident_pre_admission(state):
                        if identity is not None and not identity_matches(run, identity):
                            raise ValueError('unknown identity; refusing cancellation')
                        cancel_identity = identity or {
                            'lease_id': state.get('lease_id'),
                            'lease_token': state.get('lease_token'),
                        }
                        write_json(run / 'cancel.json', cancel_identity)
                        write_json(run / 'release.json', {})
                        queued_ticket = root / 'tickets' / f"{state.get('ticket', -1):020d}"
                        if not locked(run / 'holder.lock'):
                            released_lease = _finish_queued_submission(
                                root, run, state, 'cancelled', 'cancelled',
                            )
                            if released_lease is None:
                                queued_cancel_deferred = True
                            else:
                                queued_ticket.unlink(missing_ok=True)
                        else:
                            queued_ticket.unlink(missing_ok=True)
                        queued_cancel = True
                    else:
                        identity = request.get('identity') or state.get('remote_run')
                finally:
                    queue_guard.close()
            if not queued_cancel and not identity_matches(run, identity):
                raise ValueError('unknown identity; refusing cancellation')
            if not queued_cancel and not locked(run / 'holder.lock'):
                if state['state'] == 'released':
                    return {'status': 'finished'}
                # The holder was the only timeout enforcer. Once it is dead, a
                # proven child past its deadline is reaped here. Anything less
                # stays unknown and keeps the token.
                fresh = _read_run_lease(run)
                if not isinstance(fresh, dict):
                    return {'status': 'unknown'}
                fresh.update(read_json(run / 'owner.json'))
                if past_deadline(fresh):
                    return finish_dead_workload(root, run, fresh, 'deadline')
                # The holder is gone, so nothing else will remove this job.
                # Kill the tree now. Capacity stays until that kill is proved.
                # A running workload is not left in the user launchd domain
                # until the deadline.
                if (fresh.get('launch_label') or fresh.get('coalition_id')
                        or fresh.get('process_group_id')
                        or fresh.get('state') == 'draining'):
                    return finish_dead_workload(root, run, fresh, 'reap')
                return {'status': 'unknown'}
            if not queued_cancel:
                write_json(run / 'cancel.json', identity)
                # An admitted holder may not have received its command yet.
                if not (run / 'command.json').exists():
                    write_json(run / 'release.json', {})
        if released_lease is not None and not _release_bundle_basis_pin(
                managed, released_lease):
            # The cancel response describes holder completion, not pin cleanup.
            # Report that separately: this ref holds no seat and a later setup
            # GC can sweep it, so preserve the already-published cancellation.
            _report_bundle_basis_pin_release_unknown(
                managed, released_lease, source="queued-cancel",
            )
        if queued_cancel_deferred:
            return {'status': 'unknown'}
        if queued_cancel:
            deadline = time.monotonic() + 20
            while locked(run / 'holder.lock') and time.monotonic() < deadline:
                time.sleep(0.02)
            return {'status': 'unknown' if locked(run / 'holder.lock') else 'cancelled'}
        # clear_tree walks the process table. Under load that exceeds a few
        # seconds. Returning unknown while the holder is still killing leaves
        # the job in this user domain. Wait until the holder drops the lock.
        # Stay under the transport timeout. A slow clear still returns
        # unknown rather than being killed mid-scan.
        deadline = time.monotonic() + 20
        while locked(run / 'holder.lock') and time.monotonic() < deadline:
            time.sleep(0.02)
        return {'status': 'unknown' if locked(run / 'holder.lock') else 'cancelled'}
    if operation == 'release':
        with (run / 'command.lock').open('a+') as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            expected = request.get('expected_owner')
            if expected is not None and expected != read_json(run / 'owner.json'):
                return {'status': 'owned'}
            with (root / 'queue.lock').open('a+') as queue_guard:
                fcntl.flock(queue_guard, fcntl.LOCK_EX)
                if (run / 'command.json').exists():
                    raise ValueError('started runs release only on completion or proven cancellation')
                write_json(run / 'release.json', {})
        return {'status': 'releasing'}
    if operation == 'clear':
        with (run / 'command.lock').open('a+') as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            state = record(run)
            identity = request.get('identity') or {}
            audit_fields = _operator_clear_audit_fields(request)

            def refuse(reason):
                _audit_clear_refusal(managed, state, request, reason)
                raise ValueError(reason)

            if (not identity_matches(run, identity)
                    and not _unlaunched_workload_empty(run, state)):
                refuse('unknown identity; refusing clear')
            if locked(run / 'holder.lock'):
                refuse('holder is alive')
            if state['state'] == 'released':
                return {'status': 'finished'}
            # Operator path: a dead holder may be cleared before the deadline.
            # Automatic cancel will not do this. The audit log is the record.
            return finish_dead_workload(
                root, run, state, 'operator-clear', audit_fields=audit_fields,
            )
    raise ValueError('unknown operation: ' + operation)


if __name__ == '__main__':
    _scrub_process_environment()
    try:
        if len(sys.argv) >= 2 and sys.argv[1] == "survival-test":
            if (len(sys.argv) not in {5, 6}
                    or sys.argv[2] != "--managed-root"):
                raise ValueError(
                    "usage: goalflight_remote_ci_node.py survival-test "
                    "--managed-root <path> launch|verify [test-id]"
                )
            managed = sys.argv[3]
            phase = sys.argv[4]
            if phase == "launch" and len(sys.argv) == 5:
                result = _survival_test_launch(managed)
            elif phase == "verify" and len(sys.argv) == 6:
                result = _survival_test_verify(managed, sys.argv[5])
            else:
                raise ValueError(
                    "usage: goalflight_remote_ci_node.py survival-test "
                    "--managed-root <path> launch|verify [test-id]"
                )
            sys.stdout.write(json.dumps(result, sort_keys=True) + '\n')
            sys.stdout.flush()
            raise SystemExit(0)
        elif len(sys.argv) >= 2 and sys.argv[1] == "admit-loop":
            if len(sys.argv) != 4 or sys.argv[2] != "--managed-root":
                raise ValueError(
                    "usage: goalflight_remote_ci_node.py admit-loop --managed-root <path>"
                )
            admit_loop(sys.argv[3])
            raise SystemExit(0)
        request = json.loads(base64.b64decode(sys.argv[1]))
        if len(sys.argv) == 3 and sys.argv[2] in {
                "--stream-submit", "--stream-env-check"}:
            expected_operation = (
                "submit" if sys.argv[2] == "--stream-submit" else "env-check"
            )
            if (request.get("operation") != expected_operation
                    or request.get("candidate_bundle_stream") is not True):
                raise ValueError("streamed bundle input does not match its operation")
            request["_candidate_bundle_stream"] = sys.stdin.buffer
        elif len(sys.argv) != 2:
            raise ValueError("invalid remote CI helper arguments")
        version = request.get('protocol_version')
        if version != PROTOCOL_VERSION:
            raise ValueError(
                f'remote CI protocol mismatch: expected {PROTOCOL_VERSION}, received {version!r}'
            )
        _begin_timing_record(request)
        result = dispatch(request)
        _timing_mark("response_write_start")
        response = json.dumps({
            'protocol_version': PROTOCOL_VERSION,
            'result': result,
        }) + '\n'
        sys.stdout.write(response)
        sys.stdout.flush()
        _timing_mark("response_write_end")
        _write_timing_record()
    except Exception as exc:
        _timing_mark("response_write_start")
        sys.stderr.write(str(exc) + '\n')
        sys.stderr.flush()
        _timing_mark("response_write_end")
        _write_timing_record()
        sys.exit(2)
