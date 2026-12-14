#!/usr/bin/env python3
"""Copy-on-write payload for one new sparse seat.

A template generation is a plain directory of the tracked sparse files at one
commit. It is built with a private index and is never a registered worktree,
so it has no admin directory and nothing here prunes or unregisters.

The profile build lock lives outside the profile directory and is never
unlinked, so retiring a profile cannot replace the inode a builder already
opened. The publisher creates a generation's reader lock. Readers open that
file without creating it; a missing lock means the generation is retired and
its payload can be removed. A busy lock means a reader still holds it.
A template is used only when the new seat and the template agree on the Git
version, checkout settings, and attributes that determine checkout bytes.

Flag-off seat creation must not call this module. ``prepare_for_new_seat``
runs only after the caller has opted in, and it does not take the allocation
lock or ``worktree-mutation.lock``.
"""

from __future__ import annotations

from collections.abc import Iterator
import contextlib
import ctypes
import errno
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time

import goalflight_subprocess


TEMPLATE_DIRNAME = "goalflight-seat-templates"
REPORT_NAME = "goalflight-cow.json"
REPORT_VERSION = 1
# The measured 29.03 s checkout-index and 9.72 s status calls total 38.75 s.
# Double that (77.5 s), rounded up to an 80 s floor; add one second per 1,000
# tracked paths and cap this CoW template build at 120 s. The 15 s size probe
# is over the measured 9.72 s status call, and shares the population deadline.
_TEMPLATE_BUILD_BASE_TIMEOUT_S = 80.0
_TEMPLATE_BUILD_SECONDS_PER_1000_PATHS = 1.0
_TEMPLATE_BUILD_MAX_TIMEOUT_S = 120.0
# The remint stopgap must tolerate template work on heavily loaded hosts.
_TEMPLATE_BUILD_FLAGGED_TIMEOUT_S = 600.0
_TEMPLATE_BUILD_PATH_PROBE_TIMEOUT_S = 15.0
_TEMPLATE_BUILD_FAILURE_BACKOFF_S = 600.0
# Assume one stale generation may serve about 90 seats before the next refresh.
# For N seats the break-even is changed_bytes / tree_bytes = 1 / N; 1% is just
# below 1/90. With a 1 GiB tree, a 10.2 MiB diff costs about 0.9 GiB over 90
# seats, near the one-time 1 GiB template rebuild. Both byte counts use bytes;
# the ratio and seat count are unitless.
DEFAULT_TEMPLATE_REFRESH_FRACTION = 0.01
TEMPLATE_REFRESH_FRACTION_CONFIG = "seat_cow_template_refresh_fraction"
_MAX_TEMPLATE_GENERATIONS = 3
# MiB uses 2**20 bytes. The release threshold and the filesystem attribute
# are both in bytes, so no conversion or rounding is needed when comparing.
DEFAULT_SEAT_REMINT_PRIVATE_BYTES = 256 * 2**20
SEAT_REMINT_PRIVATE_BYTES_CONFIG = "seat_cow_remint_private_bytes"

_ATTR_BIT_MAP_COUNT = 5
_ATTR_CMNEXT_CLONEID = 0x00000100
_FSOPT_ATTR_CMN_EXTENDED = 0x00000020
_FSOPT_NOFOLLOW = 0x00000001
_CLONE_NOFOLLOW = 0x00000001
_RENAME_EXCL = 0x00000004
_POPULATION_GIT_CONFIG = ("-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false")
_TEMPLATE_STATUS = ("status", "--porcelain", "--no-renames", "--ignored", "--untracked-files=all")
_CLONE_STAT_CONFIG = ("-c", "core.checkStat=minimal", "-c", "core.trustctime=false")

_shared_lock_guard = threading.RLock()
_shared_lock_fds: dict[str, set[int]] = {}
_shared_lock_path_by_fd: dict[int, str] = {}


class CowFallback(Exception):
    """Population cannot use a template; CoW-enabled callers must fail closed."""

    def __init__(
        self,
        reason: str,
        *,
        profile_digest: str | None = None,
        filesystem: str | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.profile_digest = profile_digest
        self.filesystem = filesystem


class _Generation:
    def __init__(
        self,
        *,
        payload: Path,
        commit: str,
        gen_id: str,
        digest: str,
        diff: tuple[int, int],
        fd: int,
        meta: dict,
    ) -> None:
        self.payload = payload
        self.commit = commit
        self.gen_id = gen_id
        self.digest = digest
        self.diff = diff
        # Keep the report's existing changed-byte measure.
        self.behind = diff[0]
        self.meta = meta
        self._fd = fd

    def touch(self) -> None:
        # Store recency on the existing lock inode. Updating it by descriptor
        # cannot recreate a retired lock.
        with contextlib.suppress(OSError):
            os.utime(self._fd, None)

    def release(self) -> None:
        fd = self._fd
        self._fd = -1
        if fd < 0:
            return
        _unlock(fd)


def _short(text: object, limit: int = 400) -> str:
    collapsed = " ".join(str(text).split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: limit - 3] + "..."


def _check_deadline(deadline: float | None) -> None:
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError("copy-on-write deadline expired")


def _population_deadline(deadline: float | None = None) -> float:
    """Return the CoW population deadline for the active mode."""
    pool = _pool()
    if pool._remint_cow_flag_path().is_file():
        return pool._cap_seat_deadline(max(
            deadline or 0.0,
            time.monotonic() + pool.READ_ONLY_POPULATION_TIMEOUT_S,
        ))
    # One fresh sample-kb population took 115.742 s at load 42, leaving 4.258 s
    # under the old cap. Twice that sample is 231.484 s; round up to a
    # PROVISIONAL 240 s cap until repeated loaded runs establish more headroom.
    # Population holds no pool-wide lock: allocation is released before
    # claimed-seat preparation (goalflight_worktree_pool.py:11242) or fresh-slot
    # mutation (goalflight_worktree_pool.py:11542), and after_add releases the
    # mutation lock before population (:9434; remint :7135). Only the seat claim
    # remains held, plus remint's occupancy lock and transition fence.
    ceiling = time.monotonic() + 240.0
    return pool._cap_seat_deadline(ceiling if deadline is None else min(deadline, ceiling))


def profile_digest(pattern: str) -> str:
    """Partition the sparse pattern cache by effective checkout permissions."""
    key = f"{_checkout_directory_mode():03o}\0{pattern}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _template_refresh_fraction(project_root: Path) -> float:
    """Return the per-project fraction of sparse bytes worth rewriting."""
    _config_path, overrides = _pool()._load_local_overrides()
    configured = overrides.get(TEMPLATE_REFRESH_FRACTION_CONFIG)
    if configured is None:
        return DEFAULT_TEMPLATE_REFRESH_FRACTION
    if not isinstance(configured, dict):
        raise CowFallback(
            f"invalid-{TEMPLATE_REFRESH_FRACTION_CONFIG}: expected project map"
        )
    resolved_project = project_root.resolve()
    matches = [
        value
        for key, value in configured.items()
        if _pool()._resolved_config_key(key) == resolved_project
    ]
    value = matches[0] if matches else DEFAULT_TEMPLATE_REFRESH_FRACTION
    if any(
        value != match or type(value) is not type(match)
        for match in matches[1:]
    ):
        raise CowFallback(
            f"invalid-{TEMPLATE_REFRESH_FRACTION_CONFIG}: conflicting values for project"
        )
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or value < 0
        or value > 1
        or not math.isfinite(value)
    ):
        raise CowFallback(
            f"invalid-{TEMPLATE_REFRESH_FRACTION_CONFIG}: expected a number from 0 to 1"
        )
    return float(value)


def _pool():
    import goalflight_worktree_pool as pool

    return pool


def _git_out(
    cwd: Path,
    *args: str,
    env: dict[str, str] | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> subprocess.CompletedProcess[str]:
    args = (*_POPULATION_GIT_CONFIG, "-c", "submodule.recurse=false", *args)
    kwargs = {
        "cwd": str(cwd), "text": True, "encoding": "utf-8", "errors": "replace",
        "stdout": subprocess.PIPE, "stderr": subprocess.PIPE,
        "env": _pool()._seat_git_env(cwd, env),
        "check": False,
    }
    if deadline is not None:
        kwargs.update(
            deadline=deadline,
            pass_fds=pass_fds,
            kill_process_group_on_failure=True,
        )
    return (subprocess.run if deadline is None else goalflight_subprocess.run_with_deadline)(
        ["git", *args],
        **kwargs,
    )


def _git_ok(
    cwd: Path, *args: str, env: dict[str, str] | None = None,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str:
    result = _git_out(cwd, *args, env=env, deadline=deadline, pass_fds=pass_fds)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip() or f"exit {result.returncode}"
        raise OSError(f"git {' '.join(args)} failed: {detail}")
    return result.stdout.strip()


def _statfs_fstype(path: Path) -> str | None:
    if sys.platform != "darwin":
        return None
    fstype_len = 16
    mount_len = 1024

    class _Fsid(ctypes.Structure):
        _fields_ = [("val", ctypes.c_int32 * 2)]

    class _StatFS(ctypes.Structure):
        _fields_ = [
            ("f_bsize", ctypes.c_uint32),
            ("f_iosize", ctypes.c_int32),
            ("f_blocks", ctypes.c_uint64),
            ("f_bfree", ctypes.c_uint64),
            ("f_bavail", ctypes.c_uint64),
            ("f_files", ctypes.c_uint64),
            ("f_ffree", ctypes.c_uint64),
            ("f_fsid", _Fsid),
            ("f_owner", ctypes.c_uint32),
            ("f_type", ctypes.c_uint32),
            ("f_flags", ctypes.c_uint32),
            ("f_fssubtype", ctypes.c_uint32),
            ("f_fstypename", ctypes.c_char * fstype_len),
            ("f_mntonname", ctypes.c_char * mount_len),
            ("f_mntfromname", ctypes.c_char * mount_len),
            ("f_flags_ext", ctypes.c_uint32),
            ("f_reserved", ctypes.c_uint32 * 7),
        ]

    libc = ctypes.CDLL(None, use_errno=True)
    statfs = libc.statfs
    statfs.argtypes = [ctypes.c_char_p, ctypes.POINTER(_StatFS)]
    statfs.restype = ctypes.c_int
    buf = _StatFS()
    probe = path
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    if statfs(os.fsencode(probe), ctypes.byref(buf)) != 0:
        return None
    return buf.f_fstypename.split(b"\0", 1)[0].decode("ascii", "replace")


def clonefile_support(path: Path) -> tuple[bool, str | None, str | None]:
    """Whether this volume supports the copy-on-write population path."""
    if sys.platform != "darwin":
        return False, "platform-not-darwin", None
    fstype = _statfs_fstype(path)
    if fstype is None:
        return False, "filesystem-not-apfs: unknown", None
    if fstype != "apfs":
        return False, f"filesystem-not-apfs: {fstype}", fstype
    return True, None, fstype


def _clone_id(path: Path) -> int | None:
    """APFS clone id via ``getattrlist(ATTR_CMNEXT_CLONEID)``, or None."""
    if sys.platform != "darwin":
        return None

    class _AttrList(ctypes.Structure):
        _fields_ = [
            ("bitmapcount", ctypes.c_ushort),
            ("reserved", ctypes.c_uint16),
            ("commonattr", ctypes.c_uint32),
            ("volattr", ctypes.c_uint32),
            ("dirattr", ctypes.c_uint32),
            ("fileattr", ctypes.c_uint32),
            ("forkattr", ctypes.c_uint32),
        ]

    attr = _AttrList()
    attr.bitmapcount = _ATTR_BIT_MAP_COUNT
    attr.forkattr = _ATTR_CMNEXT_CLONEID
    raw = ctypes.create_string_buffer(64)
    libc = ctypes.CDLL(None, use_errno=True)
    getattrlist = libc.getattrlist
    getattrlist.argtypes = [
        ctypes.c_char_p,
        ctypes.POINTER(_AttrList),
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_ulong,
    ]
    getattrlist.restype = ctypes.c_int
    options = _FSOPT_ATTR_CMN_EXTENDED | _FSOPT_NOFOLLOW
    if getattrlist(os.fsencode(path), ctypes.byref(attr), raw, len(raw), options) != 0:
        return None
    length = struct.unpack_from("<I", raw, 0)[0]
    if length < 12:
        return None
    value = struct.unpack_from("<Q", raw, 4)[0]
    if value == 0:
        return None
    return value


def seat_remint_private_bytes_limit() -> int:
    config_path, config = _pool()._load_local_overrides()
    limit = config.get(SEAT_REMINT_PRIVATE_BYTES_CONFIG, DEFAULT_SEAT_REMINT_PRIVATE_BYTES)
    if type(limit) is not int or limit < 0:
        raise OSError(
            f"{config_path}: {SEAT_REMINT_PRIVATE_BYTES_CONFIG} must be a nonnegative integer"
        )
    return limit


def seat_private_bytes(worktree_path: Path, template_commit: str, *, deadline: float) -> int:
    """Sum exclusive allocation among changed paths, extra files and the index."""
    result = goalflight_subprocess.run_with_deadline(
        [sys.executable, __file__, str(worktree_path), template_commit],
        deadline=deadline, check=True, capture_output=True,
    )
    return int(result.stdout)


def _measure_seat_private_bytes(worktree_path: Path, template_commit: str) -> int:
    from goalflight_seat_dedupe import _private_bytes_file

    worktree_path = worktree_path.resolve()
    if not clonefile_support(worktree_path)[0]:
        raise OSError(f"{worktree_path}: private size requires APFS")
    pool = _pool()
    # The parent bounds this read-only probe. Git inherits its process group
    # so a single timeout also kills any Git command still running.
    changed = pool._git_nul(
        worktree_path, "diff", "--name-only", "--no-renames", "--no-ext-diff", "-z",
        f"{template_commit}..HEAD", "--",
    )
    # Without exclude rules, ls-files --others includes ignored paths too.
    extras = pool._git_nul(worktree_path, "ls-files", "--others", "-z")
    paths = set(pool._nul_paths(changed)) | set(pool._nul_paths(extras))
    index = pool._git_dir(worktree_path) / "index"
    total = _private_bytes_file(index, nofollow=True)
    for name in paths:
        try:
            total += _private_bytes_file(worktree_path / name, nofollow=True)
        except OSError as exc:
            # Deleted paths and sparse exclusions lack a file. A changed path
            # can also now sit beneath a symlink or a non-directory.
            if exc.errno not in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP):
                raise
    return total


def templates_root(
    project_root: Path, *, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> Path:
    return _pool()._git_common_dir(
        project_root, deadline=deadline, pass_fds=pass_fds
    ) / TEMPLATE_DIRNAME


def profile_dir(
    project_root: Path, digest: str, *, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> Path:
    return templates_root(
        project_root, deadline=deadline, pass_fds=pass_fds
    ) / "profiles" / digest


def profile_lock_path(
    project_root: Path, digest: str, *, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> Path:
    return templates_root(
        project_root, deadline=deadline, pass_fds=pass_fds
    ) / "locks" / f"{digest}.build"


def generation_lock_path(
    project_root: Path, digest: str, gen_id: str, *,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> Path:
    return templates_root(
        project_root, deadline=deadline, pass_fds=pass_fds
    ) / "locks" / digest / gen_id


def generation_payload(
    project_root: Path, digest: str, gen_id: str, *,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> Path:
    return profile_dir(
        project_root, digest, deadline=deadline, pass_fds=pass_fds
    ) / "gens" / gen_id / "payload"


def _open_lock(path: Path, *, create: bool) -> int:
    """Open a lock file without truncating or replacing its inode.

    Readers pass ``create=False``. A missing reader lock is a retired
    generation, and opening it must not recreate the file.
    """
    if create:
        path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_RDWR
    if create:
        flags |= os.O_CREAT
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    return os.open(path, flags, 0o644)


def _lock(
    path: Path, operation: int, *, create: bool, deadline: float | None = None
) -> int:
    shared = bool(operation & fcntl.LOCK_SH) and not bool(
        operation & fcntl.LOCK_EX
    )
    guard = _shared_lock_guard if shared else contextlib.nullcontext()
    with guard:
        key = os.path.abspath(os.fspath(path)) if shared else None
        readers = _shared_lock_fds.get(key) if key is not None else None
        if readers:
            # Reuse the open file description: LOCK_UN on a second open of the
            # same inode can drop this process's lock while another caller
            # still holds its reader fd (notably on macOS).
            fd = os.dup(next(iter(readers)))
            readers.add(fd)
            _shared_lock_path_by_fd[fd] = key
            return fd

        fd = _open_lock(path, create=create)
        try:
            if deadline is None:
                fcntl.flock(fd, operation)
            else:
                while True:
                    try:
                        fcntl.flock(fd, operation | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError("template lock deadline expired")
                        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
        except BaseException:
            os.close(fd)
            raise
        if key is not None:
            _shared_lock_fds[key] = {fd}
            _shared_lock_path_by_fd[fd] = key
        return fd


def _unlock(fd: int) -> None:
    with _shared_lock_guard:
        key = _shared_lock_path_by_fd.pop(fd, None)
        if key is not None:
            readers = _shared_lock_fds[key]
            readers.remove(fd)
            last_reader = not readers
            if last_reader:
                _shared_lock_fds.pop(key, None)
            try:
                if last_reader:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
            return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _shared_lock_held(path: Path) -> bool:
    """Return whether this process holds a shared fd for ``path``.

    Callers hold ``_shared_lock_guard`` while checking and deleting generations.
    """
    return os.path.abspath(os.fspath(path)) in _shared_lock_fds


def _try_exclusive(path: Path, *, create: bool) -> tuple[str, int | None]:
    """Non-blocking exclusive lock.

    ``missing`` is only for an absent file opened without creating it, so no
    reader can hold that lock. ``busy`` means the lock is held or not safe to
    treat as free. ``free`` means the caller holds it.
    """
    try:
        fd = _lock(path, fcntl.LOCK_EX | fcntl.LOCK_NB, create=create)
    except FileNotFoundError:
        return "missing", None
    except BlockingIOError:
        return "busy", None
    except OSError:
        return "busy", None
    return "free", fd


def _write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def linked_git_dir(worktree_path: Path) -> Path | None:
    marker = worktree_path / ".git"
    try:
        if not marker.is_file():
            return None
        text = marker.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        return None
    if not text.lower().startswith("gitdir:"):
        return None
    git_dir = Path(text.split(":", 1)[1].strip())
    if not git_dir.is_absolute():
        git_dir = worktree_path / git_dir
    return git_dir


def write_seat_cow_report(worktree_path: Path, payload: dict) -> None:
    git_dir = linked_git_dir(worktree_path)
    if git_dir is None:
        raise OSError(f"worktree {worktree_path} has no gitdir pointer")
    _write_json_atomic(git_dir / REPORT_NAME, payload)


def read_seat_cow_report(worktree_path: Path) -> dict | None:
    git_dir = linked_git_dir(worktree_path)
    if git_dir is None:
        return None
    try:
        return json.loads((git_dir / REPORT_NAME).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None


def write_plain_report(
    worktree_path: Path,
    *,
    reason: str,
    pattern: str,
    operation: str = "new",
    cow_skipped: bool = False,
    retryable: bool = False,
) -> None:
    _supported, _reason, filesystem = clonefile_support(worktree_path)
    report = {
        "version": REPORT_VERSION,
        "population": "plain",
        "clone": None,
        "reason": reason,
        "generation": None,
        "template_commit": None,
        "profile_digest": profile_digest(pattern),
        "behind": None,
        "filesystem": filesystem,
        "operation": operation,
        "retryable": retryable,
    }
    if cow_skipped:
        report["cow_skipped"] = True
    write_seat_cow_report(worktree_path, report)


def _tree_diff_bytes(
    project_root: Path,
    template_commit: str,
    base_commit: str,
    pattern: str,
    *, deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> tuple[int, int] | None:
    """Return changed blob bytes and the target's included sparse-tree bytes."""
    if deadline is None:
        # This is also called while priming a reused seat, where the caller may
        # not have supplied a transaction deadline. Keep every Git probe here
        # bounded by the same hard ceiling as template preparation.
        deadline = time.monotonic() + _TEMPLATE_BUILD_MAX_TIMEOUT_S
    with tempfile.TemporaryDirectory(prefix="goalflight-seat-cow-diff-") as temp:
        rules = Path(temp) / "sparse-checkout"
        rules.write_text(pattern, encoding="utf-8")
        trees: list[dict[bytes, tuple[bytes, bytes, bytes, int]]] = []
        all_paths: set[bytes] = set()

        def git_bytes(*args: str, **kwargs):
            try:
                return _git_bytes(
                    project_root,
                    *args,
                    deadline=deadline,
                    pass_fds=pass_fds,
                    **kwargs,
                )
            except goalflight_subprocess.ProcessGroupTerminationUncertain:
                raise
            except subprocess.TimeoutExpired as exc:
                raise OSError(
                    f"git {' '.join(args)} timed out after {exc.timeout} seconds"
                ) from exc

        for commit in (template_commit, base_commit):
            _check_deadline(deadline)
            tree = git_bytes(
                "ls-tree", "-r", "-l", "-z", "--full-tree", commit,
            )
            if tree.returncode != 0:
                return None
            entries: dict[bytes, tuple[bytes, bytes, bytes, int]] = {}
            for row in tree.stdout.split(b"\0"):
                if not row:
                    continue
                try:
                    header, path = row.split(b"\t", 1)
                    mode, object_type, oid, size_text = header.split()
                    size = int(size_text) if object_type == b"blob" else 0
                except (ValueError, UnicodeError):
                    return None
                entries[path] = (oid, object_type, mode, size)
                all_paths.add(path)
            trees.append(entries)

        if all_paths:
            path_list = Path(temp) / "tree-paths"
            path_list.touch(mode=0o600, exist_ok=False)
            os.chmod(path_list, 0o600)
            with path_list.open("wb") as stream:
                for path in sorted(all_paths):
                    _check_deadline(deadline)
                    stream.write(path)
                    stream.write(b"\0")
            # A blocking write of the path list to a pipe can stall past the
            # subprocess deadline. A regular-file stdin removes that pipe.
            included = git_bytes(
                "sparse-checkout", "check-rules", "--no-cone",
                "--rules-file", str(rules), "-z",
                input_file=path_list,
            )
            if included.returncode != 0:
                return None
            included_paths = {path for path in included.stdout.split(b"\0") if path}
        else:
            included_paths = set()

        template, target = trees
        tree_bytes = sum(
            size
            for path, (_oid, object_type, _mode, size) in target.items()
            if object_type == b"blob" and path in included_paths
        )
        changed_bytes = 0
        for path, (oid, object_type, mode, size) in target.items():
            if object_type != b"blob" or path not in included_paths:
                continue
            previous = template.get(path)
            if previous is None:
                changed_bytes += size
            elif (
                previous[0] != oid
                or (previous[2] == b"120000") != (mode == b"120000")
            ):
                changed_bytes += size
        return changed_bytes, tree_bytes


def _diff_within_refresh_fraction(
    diff: tuple[int, int] | None, fraction: float
) -> bool:
    if diff is None:
        return False
    changed_bytes, tree_bytes = diff
    if tree_bytes == 0:
        return changed_bytes == 0
    return changed_bytes <= tree_bytes * fraction


def _rm_real_dir(path: Path) -> None:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    if not os.path.isdir(path) or os.path.islink(path):
        raise OSError(f"refusing to remove {path}")
    del info
    shutil.rmtree(path)


def _clone_entry(src: Path, dst: Path) -> None:
    if sys.platform != "darwin":
        raise CowFallback("clonefile-unsupported: macOS required")
    clonefile = ctypes.CDLL(None, use_errno=True).clonefile
    clonefile.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
    clonefile.restype = ctypes.c_int
    if clonefile(os.fsencode(src), os.fsencode(dst), _CLONE_NOFOLLOW):
        error = ctypes.get_errno()
        failure = OSError(error, os.strerror(error), str(dst))
        if error in {errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS, errno.EXDEV}:
            raise CowFallback(f"clonefile-unsupported: {_short(failure)}") from failure
        raise CowFallback(f"clonefile-failed: {_short(failure)}") from failure


def clone_tree_payload(
    src: Path, dst: Path, *, overlay: bool = False,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str:
    """Clone the payload directory once and install its entries without Git metadata."""
    _check_deadline(deadline)
    source_entries = set(os.listdir(src))
    source_names = source_entries - {".git"}
    destination_names = set(os.listdir(dst)) - {".git"}
    if not source_names:
        raise OSError(errno.EINVAL, "template payload is empty", str(src))
    if destination_names and (not overlay or source_names & destination_names):
        raise OSError("clone destination overlaps existing payload")
    if src.stat().st_dev != dst.stat().st_dev:
        raise CowFallback("clonefile-unsupported: template and seat are on different volumes")
    if ".git" in source_entries:
        for name in sorted(source_names):
            _check_deadline(deadline)
            _clone_entry(src / name, dst / name)
    else:
        # Published payloads contain no Git metadata. Clone the directory in
        # one call, then move just its root entries into the reserved seat.
        with tempfile.TemporaryDirectory(prefix=".goalflight-clone-", dir=dst) as temporary:
            staged = Path(temporary) / "payload"
            _clone_entry(src.resolve(), staged)
            _check_deadline(deadline)
            if set(os.listdir(staged)) != source_names:
                raise OSError("cloned directory does not match the template entries")
            rename = ctypes.CDLL(None, use_errno=True).renamex_np
            rename.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
            rename.restype = ctypes.c_int
            for name in sorted(source_names):
                target = dst / name
                if rename(os.fsencode(staged / name), os.fsencode(target), _RENAME_EXCL):
                    error = ctypes.get_errno()
                    raise CowFallback(
                        f"clonefile-failed: cannot install {target}: {os.strerror(error)}"
                    )
    _check_deadline(deadline)
    if set(os.listdir(dst)) - {".git"} != source_names | destination_names:
        raise OSError("cloned payload does not match the template entries")
    return "clonefile"


def _invalidate_generation(payload: Path) -> None:
    # Invalidate only the pinned generation, never a newer publication.
    generation = payload.parent
    try:
        (generation / "clone-failed").touch()
    except OSError:
        try:
            generation.rename(generation.with_suffix(".failed"))
        except FileNotFoundError:
            pass  # Another reader already retired it.
        except OSError as exc:
            raise CowFallback(f"clonefile-failed: cannot retire generation: {exc}") from exc


def _clone_generation(src: Path, dst: Path, **kwargs) -> str:
    try:
        if src.stat().st_dev != dst.parent.stat().st_dev:
            raise CowFallback("clonefile-unsupported: template and seat are on different volumes")
        kind = clone_tree_payload(src, dst, **kwargs)
        if kind != "clonefile":
            raise CowFallback("clonefile-failed: clone was not verified")
        return kind
    except OSError as exc:
        # Destination and unattributed clone errors say nothing about the source.
        if exc.filename is not None and Path(os.fsdecode(exc.filename)).is_relative_to(src):
            _invalidate_generation(src)
        raise CowFallback(f"clonefile-failed: {_short(exc)}") from exc


def _checkout_directory_mode() -> int:
    umask = os.umask(0)
    os.umask(umask)
    return 0o777 & ~umask


def normalize_checkout_modes(
    worktree_path: Path, *git_prefix: str, preserve_root_mode: bool = False,
    paths: tuple[bytes, ...] | None = None,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> None:
    """Apply the current checkout's umask modes to tracked files and directories."""
    shared = _config_get(
        worktree_path, "core.sharedRepository", *git_prefix,
        deadline=deadline, pass_fds=pass_fds,
    )
    preserve_root_mode = preserve_root_mode or (
        shared is not None
        and shared.lower() not in {"false", "umask"}
    )
    directory_mode = _checkout_directory_mode()
    rows = []
    batches = ((),) if paths is None else _check_attr_batches(list(paths))
    for batch in batches:
        listed = _git_bytes(
            worktree_path, *git_prefix, "--literal-pathspecs", "ls-files", "-s", "-z",
            "--", *map(os.fsdecode, batch), deadline=deadline, pass_fds=pass_fds,
        )
        if listed.returncode != 0:
            detail = listed.stderr.decode("utf-8", "replace").strip() or "git ls-files failed"
            raise OSError(detail)
        rows.extend(listed.stdout.split(b"\0"))
    directories = set() if preserve_root_mode else {worktree_path}
    for row in rows:
        _check_deadline(deadline)
        if not row:
            continue
        metadata, separator, raw_path = row.partition(b"\t")
        fields = metadata.split()
        if not separator or len(fields) < 3:
            raise OSError("malformed git ls-files mode entry")
        mode = fields[0]
        path = worktree_path / os.fsdecode(raw_path)
        parent = path.parent
        while parent != worktree_path:
            directories.add(parent)
            parent = parent.parent
        if mode in {b"100644", b"100755"}:
            if path.is_file() and not path.is_symlink():
                base_mode = 0o777 if mode == b"100755" else 0o666
                os.chmod(path, base_mode & directory_mode)
        elif mode == b"120000" and path.is_symlink():
            lchmod = getattr(os, "lchmod", None)
            if lchmod is not None:
                try:
                    lchmod(path, directory_mode)
                except NotImplementedError:
                    pass
                except OSError as exc:
                    if exc.errno not in {
                        errno.EINVAL,
                        errno.ENOTSUP,
                        getattr(errno, "EOPNOTSUPP", errno.ENOTSUP),
                    }:
                        raise
        elif mode == b"160000":
            directories.add(path)
    for directory in sorted(directories, key=lambda item: len(item.parts), reverse=True):
        _check_deadline(deadline)
        if directory.is_dir() and not directory.is_symlink():
            os.chmod(directory, directory_mode)


def _template_git_prefix(
    private: Path, common: Path, payload: Path, commit: str, pattern: str,
) -> tuple[str, ...]:
    info = private / "info"
    info.mkdir(parents=True, exist_ok=True)
    (private / "commondir").write_text(str(common) + "\n", encoding="utf-8")
    (private / "HEAD").write_text(commit + "\n", encoding="utf-8")
    (info / "sparse-checkout").write_text(pattern, encoding="utf-8")
    return (
        "--git-dir", str(private), "--work-tree", str(payload),
        "-c", "core.splitIndex=false",
        "-c", "core.untrackedCache=false",
    )


def _rewrite_index_paths(
    payload: Path, paths: tuple[bytes, ...], *prefix: str,
    deadline: float | None, pass_fds: tuple[int, ...], env: dict[str, str] | None = None,
    failure_reason: str | None = None,
) -> None:
    for path in paths:
        target = payload / os.fsdecode(path)
        if os.path.lexists(target) and stat.S_ISREG(target.lstat().st_mode):
            target.unlink()
    if not paths:
        return
    rewritten = _git_bytes(
        payload,
        *prefix,
        "-c",
        "core.sparseCheckout=true",
        "-c",
        "core.sparseCheckoutCone=false",
        "checkout-index",
        "-f",
        "-u",
        "--ignore-skip-worktree-bits",
        "-z",
        "--stdin",
        input_bytes=b"".join(path + b"\0" for path in paths),
        deadline=deadline,
        pass_fds=pass_fds,
        env=env,
    )
    if rewritten.returncode != 0:
        detail = (rewritten.stderr or rewritten.stdout).decode(
            "utf-8", "replace"
        ).strip()
        if failure_reason is not None:
            raise CowFallback(f"{failure_reason}: {_short(detail)}")
        raise OSError(f"git checkout-index failed: {_short(detail)}")


def _drop_untracked_caches(
    payload: Path, *prefix: str, deadline: float | None, pass_fds: tuple[int, ...],
) -> None:
    pool = _pool()
    listed = _git_bytes(
        payload, *prefix, "ls-files", "--others", "-z", deadline=deadline, pass_fds=pass_fds,
    )
    if listed.returncode != 0:
        detail = listed.stderr.decode("utf-8", "replace").strip()
        raise CowFallback(f"git-error: {_short(detail or 'git ls-files failed')}")
    cache_dirs = set()
    for raw_path in listed.stdout.split(b"\0"):
        _check_deadline(deadline)
        relative = os.fsdecode(raw_path)
        if not pool._is_cache_payload_path(relative):
            continue
        path = payload / relative
        _unlink_file(path)
        for parent in path.parents:
            if parent == payload:
                break
            if pool._is_cache_payload_path(parent.relative_to(payload).as_posix()):
                cache_dirs.add(parent)
    for directory in sorted(cache_dirs, key=lambda path: len(path.parts), reverse=True):
        try:
            directory.rmdir()
        except OSError as exc:
            if exc.errno not in {errno.ENOTEMPTY, errno.ENOENT}:
                raise


def _materialize_sparse_payload(
    project_root: Path,
    payload: Path,
    private: Path,
    commit: str,
    pattern: str,
    *,
    source_payload: Path | None = None,
    source_meta: dict | None = None,
    common_dir: Path | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> tuple[dict, dict | str]:
    """Write ``commit``'s sparse files into ``payload`` without registering a worktree."""
    pool = _pool()
    common = common_dir or pool._git_common_dir(
        project_root, deadline=deadline, pass_fds=pass_fds
    )
    remint_flagged = pool._remint_cow_flag_path().is_file()
    payload.mkdir(parents=True, exist_ok=True)
    prefix = _template_git_prefix(private, common, payload, commit, pattern)
    if remint_flagged:
        prefix += ("-c", "core.filemode=true")
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    context = _checkout_context(payload, commit, *prefix, validate_attributes=True, **probe_kwargs)
    source_commit = None
    source_generation = None
    changed_attribute_paths: tuple[bytes, ...] = ()
    if source_payload is not None and source_meta is not None:
        try:
            changed_attribute_paths = _verify_template_context(
                payload,
                source_meta,
                commit,
                *prefix,
                target_attributes_checked=True,
                allow_attribute_changes=True,
                legacy_attributes=not (source_payload.parent / "index").is_file(),
                **probe_kwargs,
            )
        except CowFallback:
            # A source that cannot be validated cannot be trusted. Build from
            # Git directly so only failures of the fresh build refuse the seat.
            source_payload = None
            source_meta = None
        if source_payload is not None and source_meta is not None:
            seed_clone = _clone_generation(source_payload, payload, **probe_kwargs)
            source_index = source_payload.parent / "index"
            if source_index.is_file():
                shutil.copyfile(source_index, private / "index")
                if seed_clone == "clonefile" and type(source_meta.get("verified_checkout_mode")) is int:
                    prefix += _CLONE_STAT_CONFIG
            source_commit = source_meta["commit"]
            source_generation = source_payload.parent.name

    def git(*args: str) -> str:
        return _git_ok(
            payload,
            *prefix,
            "-c",
            "core.sparseCheckout=true",
            "-c",
            "core.sparseCheckoutCone=false",
            *args,
            deadline=deadline,
            pass_fds=pass_fds,
        )

    def dirty_index_paths() -> tuple[bytes, ...]:
        status = _git_bytes(
            payload, *prefix, "status", "--porcelain", "--no-renames",
            "--untracked-files=no", "-z", **probe_kwargs,
        )
        rows = status.stdout.split(b"\0")
        if status.returncode != 0 or rows[-1] or any(len(row) < 4 for row in rows[:-1]):
            raise CowFallback("template-seed-dirty: invalid tracked status")
        return tuple(row[3:] for row in rows[:-1] if row[1:2] != b" ")

    if source_commit is None:
        git("read-tree", commit)
        git("sparse-checkout", "reapply")
        git("checkout-index", "-u", "--all")
    else:
        if not (private / "index").is_file():
            git("read-tree", source_commit)
            git("sparse-checkout", "reapply")
            if not remint_flagged:
                git("update-index", "--refresh")
        if remint_flagged:
            _drop_untracked_caches(payload, *prefix, **probe_kwargs)
            dirty_paths = dirty_index_paths()
            if dirty_paths:
                _rewrite_index_paths(
                    payload, dirty_paths, *prefix, failure_reason="template-seed-dirty", **probe_kwargs,
                )
        git("read-tree", "-m", "-u", source_commit, commit)
        paths = [
            path
            for path in changed_attribute_paths
            if os.path.lexists(payload / os.fsdecode(path))
        ]
        _rewrite_index_paths(payload, tuple(paths), *prefix, **probe_kwargs)
    normalize_checkout_modes(payload, *prefix, **probe_kwargs)
    # Publication uses Git's ordinary checks. The relaxed stat comparison
    # only applies while working from a just-verified directory clone.
    if prefix[-len(_CLONE_STAT_CONFIG):] == _CLONE_STAT_CONFIG:
        prefix = prefix[:-len(_CLONE_STAT_CONFIG)]
    status = git(*_TEMPLATE_STATUS)
    if status:
        raise CowFallback(f"template-not-pristine: {_short(status.splitlines()[0])}")
    _verify_checkout_config(payload, context, *prefix, **probe_kwargs)
    seed_source = (
        {"generation_id": source_generation, "commit": source_commit}
        if source_commit is not None and source_generation is not None
        else "fresh"
    )
    return context, seed_source


# Asked of Git for every path in the template commit and the base.
# check-attr prints a state word and a literal value with the same text.
# filter=unset and filter=unspecified name drivers, and check-attr prints
# those names as the state words. filter is accepted only when unspecified
# and no filter.unspecified.* config exists; a real -filter takes a plain
# seat. crlf and ident may be unspecified or unset: convert.c treats an
# unknown string value as undefined, so a literal "unset" does not change
# checkout bytes. Git handles text/eol when the checkout contexts match.
_CHECK_ATTRS = (
    "text",
    "eol",
    "crlf",
    "filter",
    "ident",
    "working-tree-encoding",
)
_ATTR_UNSET_OK = frozenset({"crlf", "ident"})


def _config_get(
    cwd: Path, key: str, *prefix: str,
    value_type: str | None = None,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str | None:
    """Return a config value with its trailing newline removed, or None if unset.

    Other whitespace stays. ``core.attributesFile`` can end in a space, and
    stripping it would point at a different file.
    """
    result = _git_out(
        cwd, *prefix, "config", *([f"--type={value_type}"] if value_type else []),
        "--get", key, env=_checkout_env(),
        deadline=deadline, pass_fds=pass_fds,
    )
    if result.returncode == 0:
        text = result.stdout
        if text.endswith("\n"):
            text = text[:-1]
        return text
    if result.returncode == 1:
        return None
    detail = (result.stderr or result.stdout or "").strip() or f"exit {result.returncode}"
    raise OSError(f"git config --get {key} failed: {detail}")


def _git_bytes(
    cwd: Path, *args: str, input_bytes: bytes | None = None,
    input_file: Path | None = None,
    env: dict[str, str] | None = None,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> subprocess.CompletedProcess[bytes]:
    if input_bytes is not None and input_file is not None:
        raise ValueError("input_bytes and input_file are mutually exclusive")
    args = (*_POPULATION_GIT_CONFIG, "-c", "submodule.recurse=false", *args)
    if input_file is not None and deadline is None:
        deadline = time.monotonic() + _TEMPLATE_BUILD_MAX_TIMEOUT_S
    run = subprocess.run if deadline is None else goalflight_subprocess.run_with_deadline
    env = _pool()._seat_git_env(cwd, env)
    kwargs = {"env": env} if env is not None else {}
    if deadline is not None:
        kwargs.update(
            deadline=deadline, pass_fds=pass_fds,
            kill_process_group_on_failure=True,
        )
    command = ["git", *args]
    if input_file is None:
        return run(
            command,
            cwd=str(cwd),
            input=input_bytes,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            **kwargs,
        )
    try:
        with input_file.open("rb") as stream:
            return run(
                command,
                cwd=str(cwd),
                stdin=stream,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
                **kwargs,
            )
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except subprocess.TimeoutExpired as exc:
        raise OSError(
            f"git {' '.join(args)} timed out after {exc.timeout} seconds"
        ) from exc


def retryable_failure(reason: str | None) -> bool:
    """Whether a failed CoW preparation may succeed on a later retry.

    A missing template is a builder race. Seed context, dirty-seed, attribute
    probe, timeout, and lock-deadline failures may clear on a later attempt;
    other conversion, path, pristine, and filesystem failures stay terminal.
    """
    if not reason:
        return False
    if reason == "no-template" or reason.startswith("no-template:"):
        return True
    if reason == "conversion:check-attr" or reason.startswith("template-seed-dirty:"):
        return True
    if reason.startswith((
        "conversion:",
        "template-not-pristine",
        "filesystem-not-apfs",
        "platform-not-darwin",
    )):
        return False
    lowered = reason.lower()
    return any(
        marker in lowered
        for marker in ("timed out", "timeout", "deadline expired")
    )


def _template_build_failure_path(profile: Path, base_commit: str) -> Path:
    return profile / "failures" / f"{base_commit}.json"


def _recent_template_build_failure(
    profile: Path, base_commit: str, *, source_generation: str | None,
) -> str | None:
    path = _template_build_failure_path(profile, base_commit)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None
    if not isinstance(payload, dict):
        with contextlib.suppress(OSError):
            path.unlink()
        return None
    failed_at = payload.get("failed_at")
    reason = payload.get("reason")
    if (
        payload.get("commit") != base_commit
        or not isinstance(failed_at, (int, float))
        or not isinstance(reason, str)
        or not retryable_failure(reason)
    ):
        with contextlib.suppress(OSError):
            path.unlink()
        return None
    if payload.get("source_generation") != source_generation:
        with contextlib.suppress(OSError):
            path.unlink()
        return None
    if time.time() - failed_at >= _TEMPLATE_BUILD_FAILURE_BACKOFF_S:
        with contextlib.suppress(OSError):
            path.unlink()
        return None
    return reason


def _record_template_build_failure(
    profile: Path,
    base_commit: str,
    reason: str,
    *,
    source_generation: str | None,
) -> None:
    if not retryable_failure(reason):
        return
    with contextlib.suppress(OSError):
        _write_json_atomic(
            _template_build_failure_path(profile, base_commit),
            {
                "commit": base_commit,
                "failed_at": time.time(),
                "reason": reason,
                "source_generation": source_generation,
            },
        )


def _deadline_expired_before_git_start(error: BaseException) -> bool:
    if not _pool()._remint_cow_flag_path().is_file():
        return False
    detail = " ".join(
        str(value)
        for value in (
            error,
            getattr(error, "reason", ""),
            getattr(error, "stderr", ""),
        )
    )
    return "not started: its shared deadline expired" in detail


def _clear_template_build_failure(profile: Path, base_commit: str) -> None:
    path = _template_build_failure_path(profile, base_commit)
    with contextlib.suppress(OSError):
        path.unlink()
    with contextlib.suppress(OSError):
        path.parent.rmdir()


def _template_build_deadline(
    project_root: Path,
    base_commit: str,
    *,
    overall_deadline: float,
    pass_fds: tuple[int, ...] = (),
) -> float:
    """Return the active mode's bounded deadline for one template build."""
    started = time.monotonic()
    pool = _pool()
    if pool._remint_cow_flag_path().is_file():
        return pool._cap_seat_deadline(started + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S)
    probe_deadline = min(
        overall_deadline,
        started + _TEMPLATE_BUILD_PATH_PROBE_TIMEOUT_S,
    )
    listed = _git_bytes(
        project_root,
        "ls-tree", "-r", "-z", "--full-tree", "--name-only", base_commit,
        deadline=probe_deadline,
        pass_fds=pass_fds,
    )
    if listed.returncode != 0:
        detail = (listed.stderr or listed.stdout or b"").decode(
            "utf-8", "replace"
        ).strip() or f"exit {listed.returncode}"
        raise OSError(f"git ls-tree failed while sizing template build: {detail}")
    tracked_paths = listed.stdout.count(b"\0")
    budget = min(
        _TEMPLATE_BUILD_MAX_TIMEOUT_S,
        _TEMPLATE_BUILD_BASE_TIMEOUT_S
        + tracked_paths / 1000 * _TEMPLATE_BUILD_SECONDS_PER_1000_PATHS,
    )
    return min(overall_deadline, started + budget)


# Bytes of pathname text per ``check-attr`` call. Paths are passed as ARGUMENTS,
# so the bound that matters is the kernel's argument-block limit, not a count:
# macOS ARG_MAX is 1 MiB (``getconf ARG_MAX`` = 1048576) and the block also holds
# argv[0], the options, and the whole environment. 64 KiB leaves an order of
# magnitude of headroom for even a very large environment, and costs little:
# measured 2026-10-24, one call carrying 4000 sample paths (~452 KiB of pathname
# text) returned in 0.81 s, so a 64 KiB batch is a fraction of that and a
# 17,156-path tree needs ~30 calls.
_CHECK_ATTR_BATCH_BYTES = 64 * 1024

# Seconds for one batch. Generous: the slowest measured call of any batch size on
# any repo here was 0.81 s, so this fires only on a genuine fault, never on work.
#
# Treat it as a backstop for an UNKNOWN future fault, not as the guard against
# the fault below. Review measured (2026-10-24) that `communicate(timeout=5)`
# did not raise against the original `--stdin` hang at all -- only an external
# SIGALRM broke that wait -- so a timeout here would not have caught the very
# bug this code was written for. What rules that bug out is that there is no
# stdin pipe any more, not this number.
_CHECK_ATTR_TIMEOUT_S = 120


def _check_attr_batches(paths: list[bytes]) -> Iterator[list[bytes]]:
    """Split paths into argument batches bounded by pathname bytes, never empty."""
    batch: list[bytes] = []
    used = 0
    for path in paths:
        # +1 for the NUL the kernel appends to each argument.
        cost = len(path) + 1
        if batch and used + cost > _CHECK_ATTR_BATCH_BYTES:
            yield batch
            batch = []
            used = 0
        batch.append(path)
        used += cost
    if batch:
        yield batch


def _check_attr_argv(
    cwd: Path, commit: str, batch: list[bytes], *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> subprocess.CompletedProcess[bytes] | None:
    """One ``check-attr`` call over a batch, or None when it had to be killed.

    Paths are arguments and stdin is /dev/null, which is the whole point: the
    ``--stdin`` form of this call deadlocks. Measured 2026-10-24 on sample-kb (17,156
    paths, no .gitattributes anywhere, so no rule can match): one path through
    ``--stdin`` returned in 0.06 s, 500 paths never returned, and the hung ``git``
    had used 0.01 s of CPU after 28 minutes, i.e. it was blocked rather than
    working. Six such processes were found across the fleet, the oldest 5 h 23 m,
    each holding a dispatcher's seat locks. A timeout alone does NOT fix it:
    ``Popen.communicate`` did not honour its own timeout against that child, and a
    SIGKILL to the process group followed by a bounded reap did not return either.
    Passing the same paths as arguments returns in 0.81 s for 4000 of them.
    """
    argv = [
        "git",
        *_POPULATION_GIT_CONFIG, "-c", "submodule.recurse=false",
        *prefix, "check-attr",
        f"--source={commit}",
        "-z",
        *_CHECK_ATTRS,
        "--",
        *[os.fsdecode(path) for path in batch],
    ]
    if deadline is not None:
        return goalflight_subprocess.run_with_deadline(
            argv,
            cwd=str(cwd),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            deadline=deadline,
            pass_fds=pass_fds,
            kill_process_group_on_failure=True,
        )
    process = subprocess.Popen(
        argv, cwd=str(cwd), stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
    )
    try:
        out, err = process.communicate(timeout=_CHECK_ATTR_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        # Kill the group, not the pid: a stuck git may have children, and leaving
        # one behind is how this fault held seat locks for hours. The child has
        # its own session, so this cannot reach the dispatcher.
        with contextlib.suppress(OSError):
            os.killpg(process.pid, signal.SIGKILL)
        try:
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.communicate(timeout=10)
        finally:
            # If even the post-SIGKILL reap times out, communicate() leaves the
            # pipes open and they would survive until Popen is collected. This
            # runs inside a dispatcher holding seat locks, so close them here
            # rather than relying on GC.
            for stream in (process.stdout, process.stderr, process.stdin):
                if stream is not None:
                    with contextlib.suppress(OSError):
                        stream.close()
        return None
    return subprocess.CompletedProcess(argv, process.returncode, out, err)


def _checkout_attributes(
    cwd: Path, commit: str, *prefix: str,
    paths: list[bytes] | None = None,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str:
    """Fingerprint Git's effective checkout attributes, or refuse conversion.

    Unsupported conversion settings are structural. A probe timeout stays a
    separate retryable reason. Git applies macros, ``info/attributes``, and the
    global and system files.
    """
    if paths is None:
        listed = _git_bytes(
            cwd, *prefix, "ls-tree", "-r", "-z", "--name-only", commit,
            deadline=deadline, pass_fds=pass_fds,
        )
        if listed.returncode != 0:
            raise CowFallback("conversion:check-attr")
        paths = [path for path in listed.stdout.split(b"\0") if path]
    fingerprint = hashlib.sha256()
    for batch in _check_attr_batches(paths):
        try:
            checked = _check_attr_argv(
                cwd, commit, batch, *prefix, deadline=deadline, pass_fds=pass_fds
            )
        except goalflight_subprocess.ProcessGroupTerminationUncertain:
            raise
        except subprocess.TimeoutExpired as exc:
            raise CowFallback(f"check-attr timed out after {exc.timeout} seconds") from exc
        if checked is None:
            raise CowFallback("check-attr timed out")
        if checked.returncode != 0:
            raise CowFallback("conversion:check-attr")
        fields = checked.stdout.split(b"\0")
        if fields and fields[-1] == b"":
            fields.pop()
        if len(fields) != len(batch) * len(_CHECK_ATTRS) * 3:
            raise CowFallback("conversion:check-attr")
        for index in range(0, len(fields), 3):
            try:
                name = fields[index + 1].decode("utf-8")
                info = fields[index + 2].decode("utf-8")
            except UnicodeError as exc:
                raise CowFallback("conversion:check-attr") from exc
            if name in {"text", "eol"}:
                continue
            blocked = info != "unspecified" and not (name in _ATTR_UNSET_OK and info == "unset")
            if blocked:
                raise CowFallback(f"conversion:{name}")
        fingerprint.update(checked.stdout)
    return fingerprint.hexdigest()


def _config_bool(
    cwd: Path, key: str, *prefix: str, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> bool | None:
    """Canonical bool from ``git config --type=bool``, or None when unset."""
    result = _git_out(
        cwd, *prefix, "config", "--type=bool", "--get", key,
        env=_checkout_env(),
        deadline=deadline, pass_fds=pass_fds,
    )
    if result.returncode == 0:
        text = result.stdout[:-1] if result.stdout.endswith("\n") else result.stdout
        if text == "true":
            return True
        if text == "false":
            return False
        raise OSError(f"git config --type=bool --get {key} returned {text!r}")
    if result.returncode == 1:
        return None
    detail = (result.stderr or result.stdout or "").strip() or f"exit {result.returncode}"
    raise OSError(f"git config --type=bool --get {key} failed: {detail}")


def _checkout_env() -> dict[str, str]:
    """Match checkout's config lookup, which ignores config-only GIT_CONFIG."""
    env = os.environ.copy()
    env.pop("GIT_CONFIG", None)
    return env


def _checkout_config(
    cwd: Path, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> dict:
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    autocrlf = _config_get(
        cwd, "core.autocrlf", *prefix, value_type="bool-or-str", **probe_kwargs
    )
    if autocrlf == "true":
        raise CowFallback("conversion:autocrlf")
    shared = _config_get(cwd, "core.sharedRepository", *prefix, **probe_kwargs)
    if shared is not None and shared.lower() not in {"false", "umask"}:
        raise CowFallback("shared-repository-mode-unsupported")
    if "GIT_ATTR_SOURCE" in os.environ:
        raise CowFallback("conversion:attr-source")
    if _config_get(cwd, "attr.tree", *prefix, **probe_kwargs) is not None:
        raise CowFallback("conversion:attr-tree")
    settings = _git_bytes(
        cwd, *prefix, "config", "--null", "--get-regexp",
        r"^(core\.(autocrlf|eol|safecrlf|attributesfile|checkroundtripencoding|symlinks|precomposeunicode)|filter\..*)$",
        env=_checkout_env(), **probe_kwargs,
    )
    if settings.returncode not in (0, 1):
        raise CowFallback("conversion:checkout-config")
    # check-attr prints this driver name as the state word "unspecified".
    if any(row.startswith(b"filter.unspecified.") for row in settings.stdout.split(b"\0")):
        raise CowFallback("conversion:filter")
    symlinks = _config_bool(cwd, "core.symlinks", *prefix, **probe_kwargs)
    if symlinks is False:
        raise CowFallback("conversion:symlinks")
    return {
        "core.autocrlf": autocrlf,
        "core.symlinks": symlinks,
        "core.precomposeUnicode": _config_bool(
            cwd, "core.precomposeUnicode", *prefix, **probe_kwargs
        ),
        "checkout_config": hashlib.sha256(settings.stdout).hexdigest(),
    }


def _verify_checkout_config(
    cwd: Path, expected: dict, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> None:
    try:
        config = _checkout_config(cwd, *prefix, deadline=deadline, pass_fds=pass_fds)
    except CowFallback as exc:
        raise CowFallback("conversion:checkout-config-changed") from exc
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CowFallback(f"conversion:checkout-config: {_short(exc)}") from exc
    if any(expected.get(key, ...) != value for key, value in config.items()):
        raise CowFallback("conversion:checkout-config-changed")


def _external_attribute_digest(
    cwd: Path, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str | None:
    """Fingerprint the attribute inputs outside the immutable commit tree."""
    options = {"deadline": deadline, "pass_fds": pass_fds}
    commands = (
        ("var", "GIT_ATTR_SYSTEM"),
        ("var", "GIT_ATTR_GLOBAL"),
        ("rev-parse", "--git-path", "info/attributes"),
    )
    digest = hashlib.sha256()
    for command in commands:
        result = _git_bytes(cwd, *prefix, *command, **options)
        if result.returncode == 129 and command[0] == "var":
            # Older Git exposes these inputs only through check-attr.
            return None
        if result.returncode == 1 and command[0] == "var" and not result.stdout:
            digest.update(b"\0")
            continue
        if result.returncode != 0 or not result.stdout.endswith(b"\n"):
            raise CowFallback("conversion:check-attr")
        path = cwd / os.fsdecode(result.stdout[:-1])
        try:
            mode = path.stat().st_mode
            if stat.S_ISREG(mode):
                content = path.read_bytes()
            elif path.resolve() == Path("/dev/null"):
                content = b""
            else:
                raise CowFallback("conversion:check-attr")
        except FileNotFoundError:
            content = b""
        # Each input has a fixed-width digest, independent of its pathname.
        digest.update(hashlib.sha256(content).digest())
    return digest.hexdigest()


def _checkout_context(
    cwd: Path, commit: str, *prefix: str,
    validate_attributes: bool = False, legacy_attributes: bool = False,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> dict:
    """Record the checkout inputs in the private Git directory or linked seat."""
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    config = _checkout_config(cwd, *prefix, **probe_kwargs)
    digest = None if legacy_attributes else _external_attribute_digest(cwd, *prefix, **probe_kwargs)
    if validate_attributes or digest is None:
        effective = _checkout_attributes(cwd, commit, *prefix, **probe_kwargs)
        if digest is None:
            digest = effective
    return {
        "git_build": _git_ok(cwd, "version", "--build-options", **probe_kwargs),
        "checkout_attributes": digest,
        **config,
    }


def _attributes_changed(
    cwd: Path, source: str, target: str, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> bool:
    # A branch switch may leave same-blob paths unchanged even if checkout
    # attributes would now produce different bytes.
    if source == target:
        return False
    changed = _git_bytes(
        cwd, *prefix, "diff", "--quiet", "--no-ext-diff", "--no-textconv",
        source, target, "--", ":(glob)**/.gitattributes", ".gitattributes",
        deadline=deadline, pass_fds=pass_fds,
    )
    if changed.returncode not in (0, 1):
        raise CowFallback("conversion:check-attr")
    return changed.returncode == 1


def _attributes_requiring_rewrite(
    cwd: Path, source: str, target: str, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> tuple[bytes, ...]:
    """Return target paths whose effective checkout attributes changed."""
    if source == target:
        return ()
    paths_by_commit: dict[str, set[bytes]] = {}
    for commit in (source, target):
        listed = _git_bytes(
            cwd, *prefix, "ls-tree", "-r", "-z", "--name-only", commit,
            deadline=deadline, pass_fds=pass_fds,
        )
        if listed.returncode != 0 or (
            listed.stdout and not listed.stdout.endswith(b"\0")
        ):
            raise CowFallback("conversion:check-attr")
        paths_by_commit[commit] = {
            path for path in listed.stdout.split(b"\0") if path
        }
    all_paths = sorted(paths_by_commit[source] | paths_by_commit[target])

    def values_at(commit: str) -> dict[bytes, tuple[bytes, ...]]:
        values: dict[bytes, tuple[bytes, ...]] = {}
        for batch in _check_attr_batches(all_paths):
            try:
                checked = _check_attr_argv(
                    cwd, commit, batch, *prefix,
                    deadline=deadline, pass_fds=pass_fds,
                )
            except goalflight_subprocess.ProcessGroupTerminationUncertain:
                raise
            except subprocess.TimeoutExpired as exc:
                raise CowFallback(
                    f"check-attr timed out after {exc.timeout} seconds"
                ) from exc
            if checked is None or checked.returncode != 0:
                raise CowFallback("conversion:check-attr")
            fields = checked.stdout.split(b"\0")
            if fields and fields[-1] == b"":
                fields.pop()
            if len(fields) != len(batch) * len(_CHECK_ATTRS) * 3:
                raise CowFallback("conversion:check-attr")
            cursor = 0
            for path in batch:
                attributes = []
                for attribute in _CHECK_ATTRS:
                    if (
                        fields[cursor] != path
                        or fields[cursor + 1] != attribute.encode("ascii")
                    ):
                        raise CowFallback("conversion:check-attr")
                    attributes.append(fields[cursor + 2])
                    cursor += 3
                values[path] = tuple(attributes)
        return values

    source_values = values_at(source)
    target_values = values_at(target)
    return tuple(
        path
        for path in sorted(paths_by_commit[target])
        if source_values.get(path) != target_values.get(path)
    )


def _verify_template_context(
    cwd: Path, meta: dict, base: str, *prefix: str,
    target_attributes_checked: bool = False,
    allow_attribute_changes: bool = False,
    legacy_attributes: bool = False,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> tuple[bytes, ...]:
    commit = meta["commit"]
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    changed_paths: tuple[bytes, ...] = ()
    if _attributes_changed(cwd, commit, base, *prefix, **probe_kwargs):
        if not allow_attribute_changes:
            raise CowFallback("conversion:template-attributes")
        changed_paths = _attributes_requiring_rewrite(
            cwd, commit, base, *prefix, **probe_kwargs,
        )
    context = _checkout_context(
        cwd, commit, *prefix, legacy_attributes=legacy_attributes, **probe_kwargs,
    )
    for key, value in context.items():
        if meta.get(key, ...) == value:
            continue
        reason = {
            "git_build": "template-git",
            "checkout_attributes": "template-attributes",
            "core.symlinks": "symlinks",
            "core.precomposeUnicode": "precomposeunicode",
        }.get(key, "template-config")
        if reason == "template-attributes":
            _checkout_attributes(cwd, base, *prefix, **probe_kwargs)
        raise CowFallback(f"conversion:{reason}")
    if base != commit and not target_attributes_checked:
        listed = _git_bytes(
            cwd, *prefix, "diff", "--name-only", "-z", "--no-renames",
            "--diff-filter=ACMRT", commit, base, "--", **probe_kwargs,
        )
        if listed.returncode != 0:
            raise CowFallback("conversion:check-attr")
        _checkout_attributes(
            cwd, base, *prefix,
            paths=[path for path in listed.stdout.split(b"\0") if path] + list(changed_paths),
            **probe_kwargs,
        )
    return changed_paths


def _unlink_file(path: Path) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        return


def _drop_reader_lock_if_free(path: Path) -> None:
    """Unlink a reader lock when no reader holds it. Leave it when the lock is busy."""
    with _shared_lock_guard:
        if _shared_lock_held(path):
            return
        state, fd = _try_exclusive(path, create=False)
        if state != "free" or fd is None:
            return
        try:
            _unlink_file(path)
        finally:
            _unlock(fd)


def _read_meta(profile: Path, gen_id: str) -> dict | None:
    if (profile / "gens" / gen_id / "clone-failed").exists():
        return None
    try:
        payload = json.loads((profile / "gens" / gen_id / "meta.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("commit"), str):
        return None
    return payload


def _published_default_commit(profile: Path) -> str | None:
    try:
        return (profile / "default-commit").read_text(encoding="utf-8").strip() or None
    except FileNotFoundError:
        # Before default tracking, the existing current template was the
        # deployed fallback. Preserve it when opening an older profile.
        try:
            current = (profile / "current").read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return None
        meta = _read_meta(profile, current)
        return meta["commit"] if meta is not None else None


def _write_template_pointer(pointer: Path, value: str) -> None:
    pointer.parent.mkdir(parents=True, exist_ok=True)
    temporary = pointer.with_name(f".{pointer.name}.{os.getpid()}.tmp")
    temporary.write_text(value + "\n", encoding="utf-8")
    os.replace(temporary, pointer)


def _retained_generations(template_root: Path, digest: str) -> dict[str, dict]:
    """Return retained distinct commits in most-recently-used order."""
    profile = template_root / "profiles" / digest
    lock_dir = template_root / "locks" / digest
    newest = {}
    try:
        locks = list(lock_dir.iterdir())
    except FileNotFoundError:
        return {}
    for lock in locks:
        gen_dir = profile / "gens" / lock.name
        try:
            info = lock.lstat()
            if not stat.S_ISREG(info.st_mode) or not (gen_dir / "payload").is_dir():
                continue
            published = (gen_dir / "meta.json").stat().st_mtime_ns
        except FileNotFoundError:
            continue
        meta = _read_meta(profile, lock.name)
        if meta is None:
            continue
        # Metadata is written once before publication. Reader touches update
        # only the lock mtime, which ranks the newest publications across commits.
        commit = meta["commit"]
        publication = (published, lock.name)
        if commit not in newest or publication > newest[commit][0]:
            newest[commit] = (publication, info.st_mtime_ns, meta)

    ranked = sorted(newest.values(), key=lambda entry: (entry[1], entry[0]), reverse=True)
    retained = ranked[:_MAX_TEMPLATE_GENERATIONS]
    default = newest.get(_published_default_commit(profile))
    if default is not None and default not in retained:
        retained[-1:] = [default]
    return {gen_id: meta for (_published, gen_id), _recency, meta in retained}


def _remove_other_generations(
    template_root: Path,
    digest: str,
) -> None:
    keep = _retained_generations(template_root, digest)
    gens = template_root / "profiles" / digest / "gens"
    try:
        children = list(gens.iterdir())
    except FileNotFoundError:
        children = []
    for child in children:
        if child.name in keep or child.is_symlink() or not child.is_dir():
            continue
        lock = template_root / "locks" / digest / child.name
        with _shared_lock_guard:
            if _shared_lock_held(lock):
                continue
            state, fd = _try_exclusive(lock, create=False)
            if state == "busy":
                continue
            try:
                _rm_real_dir(child)
                # ``missing`` has no reader: readers do not create the lock file.
                # ``free`` holds the only lock, so the inode can go with the payload.
                if state == "free":
                    _unlink_file(lock)
            finally:
                if fd is not None:
                    _unlock(fd)
    lock_dir = template_root / "locks" / digest
    try:
        leftovers = list(lock_dir.iterdir())
    except FileNotFoundError:
        return
    for leftover in leftovers:
        if leftover.name in keep or leftover.is_symlink() or not leftover.is_file():
            continue
        if (gens / leftover.name).exists():
            continue
        _drop_reader_lock_if_free(leftover)


def _retire_other_profiles(
    template_root: Path,
    *,
    keep: str,
) -> None:
    root = template_root / "profiles"
    try:
        children = list(root.iterdir())
    except FileNotFoundError:
        return
    for child in children:
        if child.name == keep or child.is_symlink() or not child.is_dir():
            continue
        if len(child.name) != 64:
            continue
        build_state, build = _try_exclusive(
            template_root / "locks" / f"{child.name}.build",
            create=True,
        )
        if build_state != "free" or build is None:
            continue
        held: list[tuple[int, str]] = []
        try:
            try:
                current = (child / "current").read_text(encoding="utf-8").strip()
            except (OSError, UnicodeError):
                current = None
            meta = _read_meta(child, current) if current else None
            if meta and meta.get("verified_checkout_mode") not in (None, _checkout_directory_mode()):
                continue
            with _shared_lock_guard:
                gens = child / "gens"
                busy = False
                if gens.is_dir():
                    for gen in gens.iterdir():
                        if gen.is_symlink() or not gen.is_dir():
                            continue
                        lock = template_root / "locks" / child.name / gen.name
                        if _shared_lock_held(lock):
                            busy = True
                            break
                        state, fd = _try_exclusive(lock, create=False)
                        if state == "busy":
                            busy = True
                            break
                        if state == "free" and fd is not None:
                            held.append((fd, gen.name))
                if not busy:
                    _rm_real_dir(child)
                    for fd, gen_name in held:
                        _unlink_file(
                            template_root / "locks" / child.name / gen_name
                        )
                    lock_dir = template_root / "locks" / child.name
                    try:
                        for leftover in list(lock_dir.iterdir()):
                            if leftover.is_file() and not leftover.is_symlink():
                                _drop_reader_lock_if_free(leftover)
                        lock_dir.rmdir()
                    except (FileNotFoundError, OSError):
                        pass
        finally:
            for fd, _gen_name in held:
                _unlock(fd)
            _unlock(build)


def _publish_generation(
    project_root: Path,
    *,
    template_root: Path,
    digest: str,
    commit: str,
    pattern: str,
    source_payload: Path | None = None,
    source_meta: dict | None = None,
    source_context_current: bool = True,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str:
    profile = template_root / "profiles" / digest
    gen_id = f"gen-{commit[:12]}-{os.getpid()}-{time.monotonic_ns()}"
    staging = profile / "building" / gen_id
    payload = staging / "payload"
    private = staging / "private-git"
    final = profile / "gens" / gen_id
    lock_path = profile.parent.parent / "locks" / digest / gen_id
    lock_fd = None
    try:
        context, seed_source = _materialize_sparse_payload(
            project_root, payload, private, commit, pattern,
            source_payload=source_payload,
            source_meta=source_meta,
            common_dir=template_root.parent,
            deadline=deadline, pass_fds=pass_fds,
        )
        if (
            source_payload is not None
            and source_context_current
            and seed_source != {"generation_id": source_payload.parent.name, "commit": source_meta["commit"]}
            and not (seed_source == "fresh")
        ):
            raise CowFallback("template-seed-required: parent was not seeded")
        (private / "index").rename(staging / "index")
        _rm_real_dir(private)
        _write_json_atomic(
            staging / "meta.json",
            {
                "version": REPORT_VERSION,
                "commit": commit,
                "profile_digest": digest,
                "seed_source": seed_source,
                "verified_checkout_mode": stat.S_IMODE(payload.stat().st_mode),
                **context,
            },
        )
        final.parent.mkdir(parents=True, exist_ok=True)
        lock_fd = _lock(lock_path, fcntl.LOCK_EX, create=True)
        os.rename(staging, final)
        _write_template_pointer(profile / "current", gen_id)
    except BaseException:
        _rm_real_dir(staging)
        if lock_fd is not None:
            _rm_real_dir(final)
            _unlink_file(lock_path)
        raise
    finally:
        if lock_fd is not None:
            _unlock(lock_fd)
        with contextlib.suppress(OSError):
            staging.parent.rmdir()
    return gen_id


def prepare_for_new_seat(
    project_root: Path,
    *,
    base_commit: str,
    pattern: str,
    force_refresh: bool = False,
    publish_default: bool = False,
    _acquire_generation: bool = False,
    _revalidate: bool = False,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str | _Generation | None:
    """Publish a usable generation, or return why preparation failed.

    Expected I/O failures stay in the reason so callers can apply their
    fallback policy. Seat population can retain the shared generation lock
    through seeding, closing the publication race after the builder lock drops.
    No template directory is created when this volume cannot clone.
    """
    pool = _pool()
    remint_flagged = pool._remint_cow_flag_path().is_file()
    deadline = _population_deadline(deadline)
    if remint_flagged:
        deadline = pool._cap_seat_deadline(time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S)
    supported, fs_reason, _filesystem = clonefile_support(project_root)
    if not supported:
        return fs_reason or "filesystem-not-apfs"
    digest = profile_digest(pattern)
    try:
        template_root = templates_root(
            project_root, deadline=deadline, pass_fds=pass_fds
        )
        if remint_flagged:
            deadline = pool._cap_seat_deadline(
                time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S
            )
        fd = _lock(
            template_root / "locks" / f"{digest}.build",
            fcntl.LOCK_EX, create=True,
            deadline=deadline,
        )
        if remint_flagged:
            deadline = pool._cap_seat_deadline(
                time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S
            )
    except CowFallback as exc:
        return exc.reason
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except subprocess.TimeoutExpired as exc:
        return f"template-build-failed: git timed out: {_short(exc)}"
    except OSError as exc:
        return f"template-build-failed: {_short(exc)}"
    profile = template_root / "profiles" / digest
    source_id = None
    generation = None
    try:
        _check_deadline(deadline)
        try:
            _rm_real_dir(profile / "building")
        except OSError as exc:
            return f"template-build-failed: {_short(exc)}"
        generation = _open_nearest_generation(
            project_root, template_root, digest, base_commit, pattern,
            deadline=deadline, pass_fds=pass_fds,
        )
        source_id = generation.gen_id if generation is not None else None
        if not force_refresh:
            recent_failure = _recent_template_build_failure(
                profile, base_commit, source_generation=source_id,
            )
            if recent_failure is not None:
                return recent_failure
        meta = generation.meta if generation is not None else None
        commit = str(meta.get("commit")) if meta else ""
        context_current = False
        if meta is not None:
            context_keys = {
                "git_build",
                "checkout_attributes",
                "checkout_config",
                "core.autocrlf",
                "core.symlinks",
                "core.precomposeUnicode",
            }
            if context_keys <= meta.keys():
                try:
                    context = _checkout_context(
                        project_root,
                        commit,
                        deadline=deadline,
                        pass_fds=pass_fds,
                    )
                except CowFallback:
                    pass
                else:
                    context_current = all(
                        meta.get(key, ...) == value
                        for key, value in context.items()
                    )
        if _revalidate and generation is not None:
            payload = generation.payload
            with tempfile.TemporaryDirectory(dir=profile) as temp:
                private = Path(temp)
                prefix = _template_git_prefix(
                    private, template_root.parent, payload, commit, pattern,
                )
                shutil.copyfile(payload.parent / "index", private / "index")
                status = _git_ok(
                    payload, *prefix, "-c", "core.sparseCheckout=true",
                    "-c", "core.sparseCheckoutCone=false", *_TEMPLATE_STATUS,
                    deadline=deadline, pass_fds=pass_fds,
                )
            if status:
                _invalidate_generation(payload)
                generation.release()
                generation = None
                context_current = False
        refresh_fraction = _template_refresh_fraction(project_root)
        attributes_changed = generation is not None and _attributes_changed(
            project_root, generation.commit, base_commit,
            deadline=deadline, pass_fds=pass_fds,
        )
        reusable = (
            generation is not None
            and context_current
            and (generation.payload.parent / "index").is_file()
            and not attributes_changed
            and (
                generation.commit == base_commit
                or (
                    not force_refresh
                    and _diff_within_refresh_fraction(generation.diff, refresh_fraction)
                )
            )
        )
        default_pointer = profile / "default-commit"
        if reusable:
            generation.touch()
        else:
            # Snapshot the legacy fallback before a branch can replace current.
            if not default_pointer.exists():
                _write_template_pointer(default_pointer, _published_default_commit(profile) or "")
            _check_deadline(deadline)
            template_deadline = _template_build_deadline(
                project_root,
                base_commit,
                overall_deadline=deadline,
                pass_fds=pass_fds,
            )
            _publish_generation(
                project_root,
                template_root=template_root,
                digest=digest,
                commit=base_commit,
                pattern=pattern,
                source_payload=generation.payload if context_current else None,
                source_meta=generation.meta if context_current else None,
                source_context_current=context_current,
                deadline=template_deadline,
                pass_fds=pass_fds,
            )
        if publish_default and (not reusable or generation.commit == base_commit):
            _write_template_pointer(default_pointer, base_commit)
        if generation is not None:
            generation.release()
            generation = None
        with contextlib.suppress(OSError):
            _remove_other_generations(template_root, digest)
        try:
            _retire_other_profiles(template_root, keep=digest)
        except OSError:
            pass
        _clear_template_build_failure(profile, base_commit)
        if _acquire_generation:
            generation = open_usable_generation(
                project_root,
                base_commit=base_commit,
                pattern=pattern,
                deadline=deadline,
                pass_fds=pass_fds,
            )
            if generation is None:
                raise CowFallback(
                    "template-build-failed: published generation unavailable"
                )
            acquired, generation = generation, None
            return acquired
        return None
    except CowFallback as exc:
        if not _pool()._cow_clone_refused(exc.reason) and not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, exc.reason, source_generation=source_id,
            )
        return exc.reason
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except subprocess.TimeoutExpired as exc:
        reason = f"template-build-failed: git timed out: {_short(exc)}"
        if not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, reason, source_generation=source_id,
            )
        return reason
    except OSError as exc:
        reason = f"template-build-failed: {_short(exc)}"
        if not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, reason, source_generation=source_id,
            )
        return reason
    finally:
        if generation is not None:
            generation.release()
        _unlock(fd)


def default_template_commit(
    project_root: Path,
    *,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str:
    """Resolve the origin default-branch head targeted by template refresh."""
    pool = _pool()
    timeout = pool._deadline_timeout(deadline) if deadline is not None else None
    default_branch = pool._git_proc(
        project_root,
        "symbolic-ref",
        "--quiet",
        "--short",
        "refs/remotes/origin/HEAD",
        timeout=timeout,
        deadline=deadline,
        pass_fds=pass_fds,
    )
    reference = (
        default_branch.stdout.strip()
        if default_branch is not None and default_branch.returncode == 0
        else pool.default_seat_base(project_root, timeout=timeout)
    )
    try:
        return pool._git(
            project_root,
            "rev-parse",
            "--verify",
            f"{reference}^{{commit}}",
            timeout=timeout,
            deadline=deadline,
            pass_fds=pass_fds,
        ).strip()
    except (OSError, subprocess.SubprocessError, pool.WorktreeSeatError):
        reference = pool.default_seat_base(project_root, timeout=timeout)
        return pool._git(
            project_root,
            "rev-parse",
            "--verify",
            f"{reference}^{{commit}}",
            timeout=timeout,
            deadline=deadline,
            pass_fds=pass_fds,
        ).strip()


def refresh_templates_to_head(
    project_root: Path,
    *,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str:
    """Publish the current origin default-branch head as this project's template."""
    project_root = project_root.resolve()
    pool = _pool()
    if not pool.seat_cow_enabled(project_root):
        raise CowFallback("seat-cow-templates-disabled")
    base_commit = default_template_commit(
        project_root, deadline=deadline, pass_fds=pass_fds
    )
    pattern = pool._cow_profile_pattern(project_root)
    reason = prepare_for_new_seat(
        project_root,
        _revalidate=True,
        base_commit=base_commit,
        pattern=pattern,
        force_refresh=True,
        publish_default=True,
        deadline=deadline,
        pass_fds=pass_fds,
    )
    if reason is not None:
        raise CowFallback(reason)
    return base_commit


def open_usable_generation(
    project_root: Path,
    *,
    base_commit: str,
    pattern: str,
    template_commit: str | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> _Generation | None:
    """Lock a published generation shared, optionally limiting it to one commit."""
    digest = profile_digest(pattern)
    deadline = _population_deadline(deadline)
    template_root = templates_root(
        project_root, deadline=deadline, pass_fds=pass_fds
    )
    profile = template_root / "profiles" / digest
    generation = _open_nearest_generation(
        project_root, template_root, digest, base_commit, pattern,
        deadline=deadline, pass_fds=pass_fds, template_commit=template_commit,
    )
    if generation is not None:
        generation.touch()
    return generation


def _open_nearest_generation(
    project_root: Path, template_root: Path, digest: str, base_commit: str,
    pattern: str, *, deadline: float, pass_fds: tuple[int, ...],
    template_commit: str | None = None,
) -> _Generation | None:
    profile = template_root / "profiles" / digest
    retained = _retained_generations(template_root, digest)
    if template_commit is not None:
        retained = {
            gen_id: meta for gen_id, meta in retained.items()
            if meta["commit"] == template_commit
        }
    exact = next(
        (gen_id for gen_id, meta in retained.items() if meta["commit"] == base_commit),
        None,
    )
    ranked = []
    if exact is not None:
        ranked.append((exact, (0, 0)))
    else:
        for gen_id, meta in retained.items():
            diff = _tree_diff_bytes(
                project_root, meta["commit"], base_commit, pattern,
                deadline=deadline, pass_fds=pass_fds,
            )
            if diff is not None:
                ranked.append((gen_id, diff))
        # The numerator counts target blob bytes that must be written again.
        # The denominator is the same target size for all candidates. Stable
        # sorting gives ties to the most recently used generation.
        ranked.sort(key=lambda candidate: candidate[1][0])
    for gen_id, diff in ranked:
        payload = profile / "gens" / gen_id / "payload"
        try:
            fd = _lock(
                template_root / "locks" / digest / gen_id,
                fcntl.LOCK_SH, create=False, deadline=deadline,
            )
        except OSError:
            continue
        meta = retained[gen_id]
        if (
            not payload.is_dir()
            or not (payload.parent / "index").is_file()
            or type(meta.get("verified_checkout_mode")) is not int
        ):
            _unlock(fd)
            continue
        return _Generation(
            payload=payload,
            commit=meta["commit"],
            gen_id=gen_id,
            digest=digest,
            diff=diff,
            fd=fd,
            meta=meta,
        )
    return None


def _configure_sparse(
    worktree_path: Path,
    pattern: str,
    *,
    deadline: float,
    pass_fds: tuple[int, ...] = (),
) -> None:
    """Record the sparse pattern without checking files out."""
    pool = _pool()
    git_dir = pool._git_dir(
        worktree_path, deadline=deadline, pass_fds=pass_fds
    )
    info = git_dir / "info"
    info.mkdir(parents=True, exist_ok=True)
    (info / "sparse-checkout").write_text(pattern, encoding="utf-8")
    for key, value in (
        ("core.sparseCheckout", "true"),
        ("core.sparseCheckoutCone", "false"),
    ):
        pool._git(
            worktree_path,
            "-c", "submodule.recurse=false",
            "config", "--worktree", key, value,
            timeout=max(0.0, deadline - time.monotonic()),
            deadline=deadline,
            pass_fds=pass_fds,
            population=True,
        )


def prime_sparse_worktree(
    project_root: Path,
    worktree_path: Path,
    *,
    base_commit: str,
    pattern: str,
    sparse: bool = True,
    overlay: bool = False,
    operation: str = "new",
    require_exact_payload: bool = False,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> dict:
    """Clone a template and prepare the index without running checkout hooks.

    ``overlay`` is used only after normal seat reclamation has preserved prior
    work and cleared disposable files.
    """
    deadline = _population_deadline(deadline)
    supported, fs_reason, filesystem = clonefile_support(worktree_path)
    digest = profile_digest(pattern)
    kwargs = {"profile_digest": digest, "filesystem": filesystem}
    if not supported:
        raise CowFallback(fs_reason or "filesystem-not-apfs", **kwargs)
    pool = _pool()
    state, reason = pool._worktree_git_metadata_state(worktree_path, deadline=deadline)
    if state != "usable":
        raise CowFallback(reason or "cannot verify Git checkout root", **kwargs)
    remint_flagged = pool._remint_cow_flag_path().is_file()
    if remint_flagged:
        deadline = pool._cap_seat_deadline(time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S)
    deadline_kwargs = {"deadline": deadline, "pass_fds": pass_fds}

    git_env = {**os.environ, "GIT_ATTR_SOURCE": base_commit}
    # Limit copied-index stat trust to freshly cloned seat population.
    trust_stat: tuple[str, ...] = ()

    def git(*args: str, env: dict[str, str] | None = None) -> str:
        return pool._git(
            worktree_path,
            "-c", "submodule.recurse=false",
            *args,
            env=git_env if env is None else env,
            timeout=max(0.0, deadline - time.monotonic()),
            deadline=deadline,
            pass_fds=pass_fds,
            population=True,
        ).strip()

    def git_proc(*args: str, env: dict[str, str] | None = None):
        return pool._git_proc(
            worktree_path,
            "-c", "submodule.recurse=false",
            *args,
            env=git_env if env is None else env,
            timeout=max(0.0, deadline - time.monotonic()),
            deadline=deadline,
            pass_fds=pass_fds,
            population=True,
        )

    def cloned_tracked_changes(paths: tuple[str, ...] = ()) -> list[bytes]:
        result = _git_bytes(
            worktree_path, *_CLONE_STAT_CONFIG, "--literal-pathspecs",
            "status", "--porcelain", "--no-renames", "--untracked-files=no", "-z",
            "--", *paths, **deadline_kwargs,
        )
        if result.returncode != 0:
            raise CowFallback("git-error: cannot verify cloned template status", **kwargs)
        rows = [row for row in result.stdout.split(b"\0") if row]
        if any(len(row) < 4 for row in rows):
            raise CowFallback("git-error: malformed cloned template status", **kwargs)
        return [row for row in rows if row[1:2] != b" "]

    generation = None
    try:
        try:
            _check_deadline(deadline)
            generation = open_usable_generation(
                project_root, base_commit=base_commit, pattern=pattern,
                **deadline_kwargs,
            )
            if generation is None:
                raise CowFallback("no-template: run refresh-seat-cow-templates", **kwargs)
            changed_attributes = _verify_template_context(
                worktree_path, generation.meta, base_commit,
                allow_attribute_changes=True, **deadline_kwargs,
            )
            _check_deadline(deadline)
            if generation.meta["verified_checkout_mode"] != _checkout_directory_mode():
                raise CowFallback("template-mode-mismatch", **kwargs)
            if overlay:
                current_head = git("rev-parse", "HEAD")
                untracked = _git_bytes(
                    worktree_path,
                    "ls-files", "--others", "--exclude-standard", "-z",
                    **deadline_kwargs,
                )
                if untracked.returncode != 0 or (
                    untracked.stdout and not untracked.stdout.endswith(b"\0")
                ):
                    raise CowFallback(
                        "git-error: cannot list untracked overlay paths", **kwargs
                    )
                untracked_paths = [
                    os.fsdecode(path)
                    for path in untracked.stdout.split(b"\0")
                    if path
                ]
                pool._refuse_ignored_tree_collisions(
                    worktree_path,
                    head=current_head,
                    target=base_commit,
                    deadline=deadline,
                    pass_fds=pass_fds,
                    additional_paths=untracked_paths,
                )
                worktree_config = git_proc(
                    "config", "--bool", "--get", "extensions.worktreeConfig"
                )
                if worktree_config is None or worktree_config.returncode not in (0, 1):
                    raise CowFallback("git-error: sparse-config-unreadable", **kwargs)
                sparse_config = None
                if (
                    worktree_config.returncode == 0
                    and worktree_config.stdout.strip().lower() == "true"
                ):
                    sparse_config = git_proc(
                        "config",
                        "--worktree",
                        "--bool",
                        "--get",
                        "core.sparseCheckout",
                    )
                    if sparse_config is None or sparse_config.returncode not in (0, 1):
                        raise CowFallback("git-error: sparse-config-unreadable", **kwargs)
                if (
                    not sparse
                    and sparse_config is not None
                    and sparse_config.returncode == 0
                    and sparse_config.stdout.strip() == "true"
                ):
                    raise CowFallback("sparse-profile-mismatch", **kwargs)
                listed = _git_bytes(
                    worktree_path, "ls-files", "-z", env=git_env,
                    **deadline_kwargs,
                )
                if listed.returncode != 0 or (
                    listed.stdout and not listed.stdout.endswith(b"\0")
                ):
                    raise CowFallback(
                        "git-error: cannot list tracked overlay paths", **kwargs
                    )
                for raw_path in listed.stdout.split(b"\0"):
                    if not raw_path:
                        continue
                    target = worktree_path / os.fsdecode(raw_path)
                    pool._verify_checkout_payload_parent(
                        worktree_path, target.parent,
                    )
                    try:
                        mode = target.lstat().st_mode
                    except FileNotFoundError:
                        continue
                    if stat.S_ISDIR(mode):
                        with contextlib.suppress(OSError):
                            target.rmdir()
                    else:
                        target.unlink()
                    parent = target.parent
                    while parent != worktree_path:
                        try:
                            parent.rmdir()
                        except OSError:
                            break
                        parent = parent.parent
            kind = _clone_generation(
                generation.payload, worktree_path, overlay=overlay, **deadline_kwargs,
            )
            _check_deadline(deadline)
            if sparse:
                _configure_sparse(
                    worktree_path, pattern,
                    deadline=deadline, pass_fds=pass_fds,
                )
            git_dir = linked_git_dir(worktree_path)
            if git_dir is None:
                raise CowFallback("git-error: cannot locate seat index", **kwargs)
            index_lock = git_dir / "index.lock"
            with index_lock.open("xb") as output:
                try:
                    with (generation.payload.parent / "index").open("rb") as source:
                        shutil.copyfileobj(source, output)
                    output.close()
                    os.replace(index_lock, git_dir / "index")
                    trust_stat = _CLONE_STAT_CONFIG
                except BaseException:
                    _unlink_file(index_lock)
                    raise
            # A two-tree move keeps template blocks shared and writes only the target delta.
            if generation.commit != base_commit:
                if require_exact_payload:
                    _drop_untracked_caches(worktree_path, **deadline_kwargs)
                changes = _git_bytes(
                    project_root, "diff", "--name-status", "-z", "--no-renames",
                    "--diff-filter=AMT", generation.commit, base_commit, "--",
                    **deadline_kwargs,
                )
                records = changes.stdout.split(b"\0")
                if changes.returncode != 0 or records[-1] or len(records) % 2 != 1:
                    raise CowFallback("git-error: cannot verify changed paths", **kwargs)
                changed_paths = tuple(zip(records[:-1:2], records[1:-1:2]))
                for change, raw_path in changed_paths:
                    if change != b"A":
                        continue
                    path = worktree_path / os.fsdecode(raw_path)
                    # Existing directories may contain tracked paths deleted by
                    # the transition. Git reconciles that structural change.
                    try:
                        mode = path.lstat().st_mode
                    except (FileNotFoundError, NotADirectoryError):
                        continue
                    if not stat.S_ISDIR(mode):
                        raise CowFallback(
                            f"template-not-pristine: ?? {os.fsdecode(raw_path)}", **kwargs
                        )
                pool._plain_checkout_forbidden(
                    worktree_path, "read-tree -m -u", cow_proven=True
                )
                git(*trust_stat, "read-tree", "-m", "-u", generation.commit, base_commit)
                if changed_paths:
                    normalize_checkout_modes(
                        worktree_path, paths=tuple(path for _, path in changed_paths),
                        preserve_root_mode=True, **deadline_kwargs,
                    )
            if sparse and (generation.commit != base_commit or changed_attributes):
                git("sparse-checkout", "reapply")
                if changed_attributes:
                    listed = _git_bytes(
                        worktree_path,
                        "ls-files", "-t", "-z",
                        env=git_env,
                        **deadline_kwargs,
                    )
                    if listed.returncode != 0 or (
                        listed.stdout and not listed.stdout.endswith(b"\0")
                    ):
                        raise CowFallback(
                            "git-error: sparse attribute index listing failed", **kwargs
                        )
                    rows = [
                        row for row in listed.stdout.split(b"\0") if row
                    ]
                    if any(len(row) < 2 or row[1:2] != b" " for row in rows):
                        raise CowFallback(
                            "git-error: malformed sparse attribute index listing",
                            **kwargs,
                        )
                    materialized = {
                        row[2:]
                        for row in rows
                        if row[:1] not in {b"S", b"s"}
                    }
                    changed_attributes = tuple(
                        path for path in changed_attributes if path in materialized
                    )
            rewrites = tuple(
                path for path in changed_attributes
                if os.path.lexists(worktree_path / os.fsdecode(path))
            )
            if rewrites:
                pool._plain_checkout_forbidden(
                    worktree_path, "checkout-index --force", cow_proven=True,
                )
                _rewrite_index_paths(
                    worktree_path, rewrites, env=git_env, **deadline_kwargs,
                )
                normalize_checkout_modes(
                    worktree_path, paths=rewrites, preserve_root_mode=True, **deadline_kwargs,
                )
            dirty = cloned_tracked_changes()
            if dirty and not require_exact_payload:
                pool._plain_checkout_forbidden(worktree_path, "checkout-index --force")
                dirty_paths = [row[3:] for row in dirty]
                dirty = []
                for batch in _check_attr_batches(dirty_paths):
                    paths = tuple(map(os.fsdecode, batch))
                    git(*_CLONE_STAT_CONFIG, "checkout-index", "--force", "-u", "--", *paths)
                    normalize_checkout_modes(
                        worktree_path, paths=tuple(batch), preserve_root_mode=True, **deadline_kwargs,
                    )
                    dirty.extend(cloned_tracked_changes(paths))
            if dirty:
                raise CowFallback(
                    f"template-not-pristine: {_short(os.fsdecode(dirty[0]))}", **kwargs,
                )
        except CowFallback as exc:
            raise CowFallback(exc.reason, **kwargs) from exc
        except goalflight_subprocess.ProcessGroupTerminationUncertain:
            raise
        except subprocess.TimeoutExpired as exc:
            raise CowFallback(
                f"git timed out during seat population: {_short(exc)}", **kwargs
            ) from exc
        except OSError as exc:
            raise CowFallback(f"git-error: {_short(exc)}", **kwargs) from exc
        except pool.WorktreeSeatError as exc:
            raise CowFallback(f"git-error: {_short(exc)}", **kwargs) from exc
        return {
            "version": REPORT_VERSION,
            "population": "cow",
            "clone": kind,
            "reason": None,
            "generation": generation.gen_id,
            "template_commit": generation.commit,
            "base_commit": base_commit,
            "pattern": pattern,
            "sparse": sparse,
            "profile_digest": digest,
            "behind": generation.behind,
            "filesystem": filesystem,
            "operation": operation,
            "_checkout_config": generation.meta,
        }
    finally:
        if generation is not None:
            generation.release()


if __name__ == "__main__":
    worktree, template_commit = sys.argv[1:]
    print(_measure_seat_private_bytes(Path(worktree), template_commit))
