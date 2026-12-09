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

_ATTR_BIT_MAP_COUNT = 5
_ATTR_CMNEXT_CLONEID = 0x00000100
_FSOPT_ATTR_CMN_EXTENDED = 0x00000020
_FSOPT_NOFOLLOW = 0x00000001


class CowFallback(Exception):
    """Population cannot use a template. The caller checks out the same seat."""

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
        behind: int | None,
        fd: int,
        meta: dict,
    ) -> None:
        self.payload = payload
        self.commit = commit
        self.gen_id = gen_id
        self.digest = digest
        self.behind = behind
        self.meta = meta
        self._fd = fd

    def release(self) -> None:
        fd = self._fd
        self._fd = -1
        if fd < 0:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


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
        return max(
            deadline or 0.0,
            time.monotonic() + pool.READ_ONLY_POPULATION_TIMEOUT_S,
        )
    # One fresh sample-kb population took 115.742 s at load 42, leaving 4.258 s
    # under the old cap. Twice that sample is 231.484 s; round up to a
    # PROVISIONAL 240 s cap until repeated loaded runs establish more headroom.
    # Population holds no pool-wide lock: allocation is released before
    # claimed-seat preparation (goalflight_worktree_pool.py:11242) or fresh-slot
    # mutation (goalflight_worktree_pool.py:11542), and after_add releases the
    # mutation lock before population (:9434; remint :7135). Only the seat claim
    # remains held, plus remint's occupancy lock and transition fence.
    ceiling = time.monotonic() + 240.0
    return ceiling if deadline is None else min(deadline, ceiling)


def profile_digest(pattern: str) -> str:
    """Digest the sparse pattern text. The pattern filename is not the key."""
    return hashlib.sha256(pattern.encode("utf-8")).hexdigest()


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
    if deadline is not None and args[:2] != ("-c", "core.hooksPath=/dev/null"):
        args = (
            "-c", "core.hooksPath=/dev/null",
            "-c", "submodule.recurse=false",
            *args,
        )
    kwargs = {
        "cwd": str(cwd), "text": True, "encoding": "utf-8", "errors": "replace",
        "stdout": subprocess.PIPE, "stderr": subprocess.PIPE, "env": env,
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
    """Whether ``cp -c`` can be asked to clone onto this volume.

    Non-Darwin and non-APFS volumes never take the copy-on-write path.
    ``cp -c`` can still copy instead of clone; that is reported after the copy.
    """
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
    return fd


def _unlock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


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


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        return None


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


def _tree_rows(root: Path) -> list[tuple[str, str, str | None, int | None]]:
    rows: list[tuple[str, str, str | None, int | None]] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        base = Path(dirpath)
        relative = base.relative_to(root)
        dirnames.sort()
        filenames.sort()
        for name in list(dirnames):
            path = base / name
            rel = (relative / name).as_posix()
            if path.is_symlink():
                rows.append((rel, "symlink", os.readlink(path), None))
                dirnames.remove(name)
            else:
                rows.append((rel, "dir", None, None))
        for name in filenames:
            if relative == Path(".") and name == ".git":
                continue
            path = base / name
            rel = name if relative == Path(".") else (relative / name).as_posix()
            if path.is_symlink():
                rows.append((rel, "symlink", os.readlink(path), None))
            elif path.is_file():
                rows.append((rel, "file", None, path.stat().st_size))
            else:
                rows.append((rel, "other", None, None))
    rows.sort()
    return rows


def _classify_clone(
    src: Path,
    dst: Path,
    rows: list[tuple[str, str, str | None, int | None]] | None = None,
) -> str:
    matches = 0
    unproven = 0
    for rel, kind, _link, size in rows if rows is not None else _tree_rows(src):
        if kind != "file":
            continue
        src_path = src / rel
        dst_path = dst / rel
        src_id = _clone_id(src_path)
        dst_file = dst_path.is_file() and not dst_path.is_symlink()
        dst_id = _clone_id(dst_path) if dst_file else None
        if src_id is not None and src_id == dst_id:
            matches += 1
            continue
        if size == 0 and dst_file and dst_path.stat().st_size == 0:
            continue
        if src_id is None or dst_id is None:
            unproven += 1
        else:
            return "full-copy"
    if matches and not unproven:
        return "clonefile"
    return "full-copy"


def _check_overlay_layout(src: Path, dst: Path) -> None:
    """Refuse cp's ambiguous file/directory and symlink replacement cases."""
    for rel, kind, _link, _size in _tree_rows(src):
        source = src / rel
        target = dst / rel
        for parent in source.parents:
            if parent == src:
                break
            target_parent = dst / parent.relative_to(src)
            try:
                mode = target_parent.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(mode):
                raise OSError(f"overlay parent is not a directory: {target_parent}")
        try:
            mode = target.lstat().st_mode
        except FileNotFoundError:
            continue
        if kind == "dir":
            compatible = stat.S_ISDIR(mode)
        elif kind == "symlink":
            compatible = stat.S_ISLNK(mode)
        elif kind == "file":
            compatible = stat.S_ISREG(mode)
        else:
            compatible = False
        if not compatible:
            raise OSError(f"overlay path type differs: {target}")


def _clone_matches_source(
    src_rows: list[tuple[str, str, str | None, int | None]],
    dst: Path,
    *,
    allow_extra: bool,
) -> bool:
    dst_by_path = {row[0]: row[1:] for row in _tree_rows(dst)}
    for rel, kind, link, size in src_rows:
        if dst_by_path.get(rel) != (kind, link, size):
            return False
    return allow_extra or _tree_rows(dst) == src_rows


def _template_fits_base(
    project_root: Path,
    payload: Path,
    base_commit: str,
    *,
    deadline: float,
    pass_fds: tuple[int, ...] = (),
) -> bool:
    result = _git_bytes(
        project_root, "ls-tree", "-rz", "--full-tree", base_commit,
        deadline=deadline, pass_fds=pass_fds,
    )
    if result.returncode != 0:
        return False
    target: dict[str, str] = {}
    for row in result.stdout.split(b"\0"):
        if not row:
            continue
        try:
            header, raw_path = row.split(b"\t", 1)
            mode, object_type, _oid = header.decode("ascii").split()
            path = os.fsdecode(raw_path)
        except (ValueError, UnicodeError):
            return False
        kind = "symlink" if mode == "120000" else "gitlink" if object_type == "commit" else "file"
        target[path] = kind
    for rel, kind, _link, _size in _tree_rows(payload):
        if kind == "dir":
            if rel in target and target[rel] != "gitlink":
                return False
            continue
        if kind not in {"file", "symlink"} or target.get(rel) != kind:
            return False
        components = rel.split("/")
        if any("/".join(components[:end]) in target for end in range(1, len(components))):
            return False
    return True


def clone_tree_payload(
    src: Path, dst: Path, *, overlay: bool = False,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str:
    """Clone a template payload into a new checkout or a cleaned seat."""
    if overlay:
        _check_overlay_layout(src, dst)
    entries: list[str] = []
    with os.scandir(src) as source_entries:
        for entry in source_entries:
            _check_deadline(deadline)
            if entry.name != ".git":
                entries.append(entry.name)
    if not entries:
        raise OSError("template payload is empty")

    command = ["cp", "-c", "-R", "-p", "--", *entries, str(dst.resolve())]
    run = subprocess.run if deadline is None else goalflight_subprocess.run_with_deadline
    kwargs = {"cwd": str(src.resolve())}
    if deadline is not None:
        kwargs.update(
            deadline=deadline, pass_fds=pass_fds,
            kill_process_group_on_failure=True,
        )
    result = run(
        command,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
        **kwargs,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip() or f"exit {result.returncode}"
        raise OSError(f"cp -c payload failed: {detail}")
    src_rows = _tree_rows(src)
    if not _clone_matches_source(src_rows, dst, allow_extra=overlay):
        raise OSError("cloned payload does not match the template tree")
    return _classify_clone(src, dst, src_rows)


def normalize_checkout_modes(
    worktree_path: Path, *, preserve_root_mode: bool = False,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> None:
    """Apply the current checkout's umask modes to tracked files and directories."""
    shared = _config_get(
        worktree_path, "core.sharedRepository", deadline=deadline, pass_fds=pass_fds
    )
    preserve_root_mode = preserve_root_mode or (
        shared is not None
        and shared.lower() not in {"false", "umask"}
    )
    umask = os.umask(0)
    os.umask(umask)
    listed = _git_bytes(
        worktree_path, "ls-files", "-s", "-z", deadline=deadline,
        pass_fds=pass_fds,
    )
    if listed.returncode != 0:
        detail = listed.stderr.decode("utf-8", "replace").strip() or "git ls-files failed"
        raise OSError(detail)
    directories = set() if preserve_root_mode else {worktree_path}
    for row in listed.stdout.split(b"\0"):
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
                os.chmod(path, base_mode & ~umask)
        elif mode == b"120000" and path.is_symlink():
            lchmod = getattr(os, "lchmod", None)
            if lchmod is not None:
                try:
                    lchmod(path, 0o777 & ~umask)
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
            os.chmod(directory, 0o777 & ~umask)
    if not preserve_root_mode:
        os.chmod(worktree_path, 0o777 & ~umask)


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
    """Write ``commit``'s sparse files into ``payload`` without registering a worktree.

    Hooks do not run: the private git directory is not a checkout, and every
    command points ``core.hooksPath`` at an empty directory that is deleted
    with it.
    """
    pool = _pool()
    common = common_dir or pool._git_common_dir(
        project_root, deadline=deadline, pass_fds=pass_fds
    )
    remint_flagged = pool._remint_cow_flag_path().is_file()
    hooks = private / "no-hooks"
    info = private / "info"
    info.mkdir(parents=True, exist_ok=True)
    hooks.mkdir(exist_ok=True)
    payload.mkdir(parents=True, exist_ok=True)
    (private / "commondir").write_text(str(common) + "\n", encoding="utf-8")
    (private / "HEAD").write_text(commit + "\n", encoding="utf-8")
    (info / "sparse-checkout").write_text(pattern, encoding="utf-8")
    prefix = ("--git-dir", str(private), "--work-tree", str(payload))
    if remint_flagged:
        prefix += ("-c", "core.filemode=true")
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    context = _checkout_context(payload, commit, *prefix, **probe_kwargs)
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
                **probe_kwargs,
            )
        except CowFallback as exc:
            raise CowFallback(f"template-seed-context: {exc.reason}") from exc
        clone_tree_payload(source_payload, payload, **probe_kwargs)
        source_commit = source_meta["commit"]
        source_generation = source_payload.parent.name

    def git(*args: str) -> str:
        return _git_ok(
            payload,
            *prefix,
            "-c",
            f"core.hooksPath={hooks}",
            "-c",
            "core.sparseCheckout=true",
            "-c",
            "core.sparseCheckoutCone=false",
            *args,
            deadline=deadline,
            pass_fds=pass_fds,
        )

    def rewrite_index_paths(
        paths: tuple[bytes, ...], *, failure_reason: str | None = None,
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
            f"core.hooksPath={hooks}",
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
        )
        if rewritten.returncode != 0:
            detail = (rewritten.stderr or rewritten.stdout).decode(
                "utf-8", "replace"
            ).strip()
            if failure_reason is not None:
                raise CowFallback(f"{failure_reason}: {_short(detail)}")
            raise OSError(f"git checkout-index failed: {_short(detail)}")

    def dirty_index_paths() -> tuple[bytes, ...]:
        refreshed = _git_out(
            payload,
            *prefix,
            "-c",
            f"core.hooksPath={hooks}",
            "-c",
            "core.sparseCheckout=true",
            "-c",
            "core.sparseCheckoutCone=false",
            "update-index",
            "--refresh",
            deadline=deadline,
            pass_fds=pass_fds,
        )
        if refreshed.returncode not in (0, 1):
            detail = (refreshed.stderr or refreshed.stdout or "").strip()
            raise CowFallback(
                f"template-seed-dirty: cannot refresh index: {_short(detail)}"
            )
        result = _git_bytes(
            payload, *prefix, "diff-files", "--name-only", "-z",
            deadline=deadline, pass_fds=pass_fds,
        )
        if result.returncode != 0 or (
            result.stdout and not result.stdout.endswith(b"\0")
        ):
            raise CowFallback("template-seed-dirty: cannot list dirty index paths")
        paths = tuple(path for path in result.stdout.split(b"\0") if path)
        if result.stdout and len(paths) != len(result.stdout.split(b"\0")) - 1:
            raise CowFallback("template-seed-dirty: invalid dirty index paths")
        return paths

    def drop_untracked_caches() -> None:
        listed = _git_bytes(
            payload,
            *prefix,
            "ls-files",
            "-z",
            deadline=deadline,
            pass_fds=pass_fds,
        )
        if listed.returncode != 0:
            detail = (listed.stderr or listed.stdout).decode("utf-8", "replace").strip()
            raise CowFallback(f"git-error: {_short(detail)}")
        tracked = {
            os.fsdecode(path) for path in listed.stdout.split(b"\0") if path
        }
        for relative, kind, _link, _size in _tree_rows(payload):
            _check_deadline(deadline)
            if not pool._is_cache_payload_path(relative) or relative in tracked:
                continue
            if kind == "dir" and any(
                path.startswith(relative + "/") for path in tracked
            ):
                continue
            path = payload / relative
            if kind == "dir":
                _rm_real_dir(path)
            else:
                _unlink_file(path)

    def dirty_status() -> str | None:
        status = git(
            "status",
            "--porcelain",
            "--ignored",
            "--untracked-files=all",
        )
        return next(
            (
                line
                for line in status.splitlines()
                if line
                and (line[:2] in {"??", "!!"} or line[1] != " ")
                and not (
                    remint_flagged
                    and line[:2] in {"??", "!!"}
                    and pool._is_cache_payload_path(line[3:])
                )
            ),
            None,
        )

    def has_dirt() -> bool:
        prefix_args = (
            *prefix,
            "-c",
            f"core.hooksPath={hooks}",
            "-c",
            "core.sparseCheckout=true",
            "-c",
            "core.sparseCheckoutCone=false",
        )
        refreshed = _git_out(
            payload,
            *prefix_args,
            "update-index",
            "--refresh",
            deadline=deadline,
            pass_fds=pass_fds,
        )
        tracked = _git_out(
            payload,
            *prefix_args,
            "diff-files",
            "--quiet",
            deadline=deadline,
            pass_fds=pass_fds,
        )
        for result in (refreshed, tracked):
            if result.returncode not in (0, 1):
                detail = (result.stderr or result.stdout or "").strip()
                raise CowFallback(f"git-error: {_short(detail)}")
        return (
            refreshed.returncode != 0
            or tracked.returncode != 0
            or dirty_status() is not None
        )

    seeded = source_commit is not None
    if source_commit is None:
        git("read-tree", commit)
        git("sparse-checkout", "reapply")
        git("checkout-index", "--all")
    else:
        git("read-tree", source_commit)
        git("sparse-checkout", "reapply")
        if remint_flagged:
            drop_untracked_caches()
            dirty_paths = dirty_index_paths()
            if dirty_paths:
                rewrite_index_paths(
                    dirty_paths, failure_reason="template-seed-dirty"
                )
            seeded = not has_dirt()
        else:
            git("update-index", "--refresh")
        if seeded:
            git("read-tree", "-m", "-u", source_commit, commit)
            paths = [
                path
                for path in changed_attribute_paths
                if os.path.lexists(payload / os.fsdecode(path))
            ]
            rewrite_index_paths(paths)
    if remint_flagged and source_commit is not None:
        if not seeded or has_dirt():
            raise CowFallback("template-seed-dirty: dirty cloned payload")
    else:
        dirty = dirty_status()
        if dirty:
            raise CowFallback(f"template-not-pristine: {_short(dirty)}")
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
    if deadline is not None and args[:2] != ("-c", "core.hooksPath=/dev/null"):
        args = (
            "-c", "core.hooksPath=/dev/null",
            "-c", "submodule.recurse=false",
            *args,
        )
    if input_file is not None and deadline is None:
        deadline = time.monotonic() + _TEMPLATE_BUILD_MAX_TIMEOUT_S
    run = subprocess.run if deadline is None else goalflight_subprocess.run_with_deadline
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
    """Whether a plain fallback can recover on a later CoW attempt.

    A missing template is a builder race. Seed context, dirty-seed, attribute
    probe, timeout, and lock-deadline failures may clear on a later attempt;
    other conversion, path, pristine, and filesystem failures stay plain.
    """
    if not reason:
        return False
    if reason == "no-template":
        return True
    if reason == "conversion:check-attr" or reason.startswith((
        "template-seed-context:",
        "template-seed-dirty:",
    )):
        return True
    if reason.startswith((
        "conversion:",
        "template-path-mismatch",
        "template-not-pristine",
        "filesystem-not-apfs",
        "platform-not-darwin",
        "clonefile-not-proven",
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
    if _pool()._remint_cow_flag_path().is_file():
        return started + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S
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
# argv[0], the options, and the whole environment. 128 KiB leaves an order of
# magnitude of headroom for even a very large environment, and costs little:
# measured 2026-10-24, one call carrying 4000 of project-a's paths (~452 KiB of
# pathname text) returned in 0.81 s, so a 128 KiB batch is a fraction of that and
# a 17,156-path tree needs ~15 calls.
_CHECK_ATTR_BATCH_BYTES = 128 * 1024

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
    ``--stdin`` form of this call deadlocks. Measured 2026-10-24 on project-a (17,156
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
        *( ["-c", "core.hooksPath=/dev/null", "-c", "submodule.recurse=false"]
           if deadline is not None else [] ),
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
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> str:
    """Fingerprint Git's effective checkout attributes, or refuse conversion.

    Unsupported conversion settings are structural. A probe timeout stays a
    separate retryable reason. Git applies macros, ``info/attributes``, and the
    global and system files.
    """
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


def _checkout_context(
    cwd: Path, commit: str, *prefix: str,
    deadline: float | None = None, pass_fds: tuple[int, ...] = (),
) -> dict:
    """Record the checkout inputs in the private Git directory or linked seat."""
    probe_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    return {
        "git_build": _git_ok(cwd, "version", "--build-options", **probe_kwargs),
        "checkout_attributes": _checkout_attributes(cwd, commit, *prefix, **probe_kwargs),
        **_checkout_config(cwd, *prefix, **probe_kwargs),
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
    context = _checkout_context(cwd, commit, *prefix, **probe_kwargs)
    for key, value in context.items():
        if meta.get(key, ...) == value:
            continue
        reason = {
            "git_build": "template-git",
            "checkout_attributes": "template-attributes",
            "core.symlinks": "symlinks",
            "core.precomposeUnicode": "precomposeunicode",
        }.get(key, "template-config")
        raise CowFallback(f"conversion:{reason}")
    if base != commit and not target_attributes_checked:
        _checkout_attributes(cwd, base, *prefix, **probe_kwargs)
    return changed_paths


def _unlink_file(path: Path) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        return


def _drop_reader_lock_if_free(path: Path) -> None:
    """Unlink a reader lock when no reader holds it. Leave it when the lock is busy."""
    state, fd = _try_exclusive(path, create=False)
    if state != "free" or fd is None:
        return
    try:
        _unlink_file(path)
    finally:
        _unlock(fd)


def _read_meta(profile: Path, gen_id: str) -> dict | None:
    try:
        payload = json.loads((profile / "gens" / gen_id / "meta.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("commit"), str):
        return None
    return payload


def _remove_other_generations(
    template_root: Path,
    digest: str,
    *,
    keep: str,
) -> None:
    gens = template_root / "profiles" / digest / "gens"
    try:
        children = list(gens.iterdir())
    except FileNotFoundError:
        children = []
    for child in children:
        if child.name == keep or child.is_symlink() or not child.is_dir():
            continue
        lock = template_root / "locks" / digest / child.name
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
        if leftover.name == keep or leftover.is_symlink() or not leftover.is_file():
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
            gens = child / "gens"
            busy = False
            if gens.is_dir():
                for gen in gens.iterdir():
                    if gen.is_symlink() or not gen.is_dir():
                        continue
                    state, fd = _try_exclusive(
                        template_root / "locks" / child.name / gen.name,
                        create=False,
                    )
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
    try:
        parent_id = _read_text(profile / "current")
        parent_meta = _read_meta(profile, parent_id) if parent_id else None
        parent_payload = profile / "gens" / parent_id / "payload" if parent_id else None
        ready_parent = bool(
            parent_id
            and parent_meta is not None
            and (profile.parent.parent / "locks" / digest / parent_id).is_file()
            and parent_payload is not None
            and parent_payload.is_dir()
        )
        expected_seed_source = (
            {"generation_id": parent_id, "commit": parent_meta["commit"]}
            if ready_parent and parent_meta is not None and parent_id is not None
            else None
        )
        if ready_parent and (
            source_payload != parent_payload
            or source_meta is None
            or source_meta.get("commit") != parent_meta["commit"]
        ):
            raise CowFallback("template-seed-required: ready parent is available")
        context, seed_source = _materialize_sparse_payload(
            project_root, payload, private, commit, pattern,
            source_payload=source_payload,
            source_meta=source_meta,
            common_dir=template_root.parent,
            deadline=deadline, pass_fds=pass_fds,
        )
        if ready_parent and seed_source != expected_seed_source:
            raise CowFallback("template-seed-required: parent was not seeded")
        _rm_real_dir(private)
        _write_json_atomic(
            staging / "meta.json",
            {
                "version": REPORT_VERSION,
                "commit": commit,
                "profile_digest": digest,
                "seed_source": seed_source,
                **context,
            },
        )
        final.parent.mkdir(parents=True, exist_ok=True)
        os.rename(staging, final)
        # The reader lock exists before ``current`` moves. Readers do not create it.
        lock_fd = _open_lock(lock_path, create=True)
        os.close(lock_fd)
        pointer = profile / "current"
        temporary = profile / f".current.{os.getpid()}.tmp"
        temporary.write_text(gen_id + "\n", encoding="utf-8")
        os.replace(temporary, pointer)
    except BaseException:
        _rm_real_dir(staging)
        if final.exists() and _read_text(profile / "current") != gen_id:
            _rm_real_dir(final)
            _drop_reader_lock_if_free(lock_path)
        raise
    finally:
        with contextlib.suppress(OSError):
            staging.parent.rmdir()
    try:
        _remove_other_generations(template_root, digest, keep=gen_id)
    except OSError:
        pass
    return gen_id


def prepare_for_new_seat(
    project_root: Path,
    *,
    base_commit: str,
    pattern: str,
    force_refresh: bool = False,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str | None:
    """Publish a usable generation, or return a plain-fallback reason.

    Expected I/O failures stay in the reason. They do not escape to the caller,
    so a plain seat can still be created. No template directory is created when
    this volume cannot clone.
    """
    remint_flagged = _pool()._remint_cow_flag_path().is_file()
    deadline = _population_deadline(deadline)
    supported, fs_reason, _filesystem = clonefile_support(project_root)
    if not supported:
        return fs_reason or "filesystem-not-apfs"
    digest = profile_digest(pattern)
    try:
        template_root = templates_root(
            project_root, deadline=deadline, pass_fds=pass_fds
        )
        lock_deadline = (
            time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S
            if remint_flagged else deadline
        )
        fd = _lock(
            template_root / "locks" / f"{digest}.build",
            fcntl.LOCK_EX, create=True,
            deadline=lock_deadline,
        )
        if remint_flagged:
            deadline = time.monotonic() + _TEMPLATE_BUILD_FLAGGED_TIMEOUT_S
    except CowFallback as exc:
        return exc.reason
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except subprocess.TimeoutExpired as exc:
        return f"template-build-failed: git timed out: {_short(exc)}"
    except OSError as exc:
        return f"template-build-failed: {_short(exc)}"
    profile = template_root / "profiles" / digest
    current = None
    try:
        _check_deadline(deadline)
        try:
            _rm_real_dir(profile / "building")
        except OSError as exc:
            return f"template-build-failed: {_short(exc)}"
        current = _read_text(profile / "current")
        if not force_refresh:
            recent_failure = _recent_template_build_failure(
                profile, base_commit, source_generation=current,
            )
            if recent_failure is not None:
                return recent_failure
        meta = _read_meta(profile, current) if current else None
        commit = str(meta.get("commit")) if meta else ""
        same_commit = bool(commit) and commit == base_commit
        refresh_fraction = _template_refresh_fraction(project_root)
        diff = (
            _tree_diff_bytes(
                project_root, commit, base_commit, pattern,
                deadline=deadline, pass_fds=pass_fds,
            )
            if commit and not same_commit
            else None
        )
        lock_ready = bool(current) and (
            template_root / "locks" / digest / current
        ).is_file()
        remint_refresh = (
            force_refresh and remint_flagged
        )
        attributes_changed = bool(commit and lock_ready) and _attributes_changed(
            project_root, commit, base_commit, deadline=deadline, pass_fds=pass_fds,
        )
        # Flagged forced refreshes publish a new generation, seeded from the
        # current payload when its checkout context is still compatible.
        # Reuse a stale generation only while its per-seat rewritten blobs stay
        # within the threshold. Refreshes below still clone it to share unchanged
        # extents.
        reusable = (
            not remint_refresh
            and lock_ready
            and meta is not None
            and {"git_build", "checkout_attributes", "checkout_config"} <= meta.keys()
            and not attributes_changed
            and (
                same_commit
                or (
                    not force_refresh
                    and diff is not None
                    and _diff_within_refresh_fraction(diff, refresh_fraction)
                )
            )
        )
        if reusable:
            _clear_template_build_failure(profile, base_commit)
            try:
                _remove_other_generations(
                    template_root, digest, keep=current or ""
                )
                _retire_other_profiles(template_root, keep=digest)
            except OSError:
                pass
            return None
        _check_deadline(deadline)
        source_payload = None
        source_fd = None
        if (
            current
            and commit
            and lock_ready
            and meta is not None
        ):
            try:
                source_fd = _lock(
                    template_root / "locks" / digest / current,
                    fcntl.LOCK_SH, create=False, deadline=deadline,
                )
                candidate = profile / "gens" / current / "payload"
                if candidate.is_dir():
                    source_payload = candidate
            except OSError:
                pass
        published = None
        try:
            template_deadline = _template_build_deadline(
                project_root,
                base_commit,
                overall_deadline=deadline,
                pass_fds=pass_fds,
            )
            published = _publish_generation(
                project_root,
                template_root=template_root,
                digest=digest,
                commit=base_commit,
                pattern=pattern,
                source_payload=source_payload,
                source_meta=meta,
                deadline=template_deadline,
                pass_fds=pass_fds,
            )
        finally:
            if source_fd is not None:
                _unlock(source_fd)
        if source_payload is not None and published is not None:
            try:
                _remove_other_generations(
                    template_root, digest, keep=published
                )
            except OSError:
                pass
        try:
            _retire_other_profiles(template_root, keep=digest)
        except OSError:
            pass
        _clear_template_build_failure(profile, base_commit)
        return None
    except CowFallback as exc:
        if not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, exc.reason, source_generation=current,
            )
        return exc.reason
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except subprocess.TimeoutExpired as exc:
        reason = f"template-build-failed: git timed out: {_short(exc)}"
        if not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, reason, source_generation=current,
            )
        return reason
    except OSError as exc:
        reason = f"template-build-failed: {_short(exc)}"
        if not _deadline_expired_before_git_start(exc):
            _record_template_build_failure(
                profile, base_commit, reason, source_generation=current,
            )
        return reason
    finally:
        _unlock(fd)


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
    timeout = (
        pool._deadline_timeout(deadline) if deadline is not None else None
    )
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
        base_commit = pool._git(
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
        base_commit = pool._git(
            project_root,
            "rev-parse",
            "--verify",
            f"{reference}^{{commit}}",
            timeout=timeout,
            deadline=deadline,
            pass_fds=pass_fds,
        ).strip()
    pattern = pool._cow_profile_pattern(project_root)
    reason = prepare_for_new_seat(
        project_root,
        base_commit=base_commit,
        pattern=pattern,
        force_refresh=True,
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
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> _Generation | None:
    """Lock a published generation shared. The directory stays until release."""
    digest = profile_digest(pattern)
    deadline = _population_deadline(deadline)
    template_root = templates_root(
        project_root, deadline=deadline, pass_fds=pass_fds
    )
    profile = template_root / "profiles" / digest
    gen_id = _read_text(profile / "current")
    if not gen_id:
        return None
    meta = _read_meta(profile, gen_id)
    if meta is None:
        return None
    refresh_fraction = _template_refresh_fraction(project_root)
    commit = str(meta["commit"])
    same_commit = commit == base_commit
    diff = (
        _tree_diff_bytes(
            project_root, commit, base_commit, pattern,
            deadline=deadline, pass_fds=pass_fds,
        )
        if not same_commit
        else None
    )
    if not same_commit and not _diff_within_refresh_fraction(
        diff, refresh_fraction
    ):
        return None
    # The v1 report keeps its existing key; its value now records the exact
    # changed-byte measure used by the generation reuse gate.
    behind = 0 if same_commit else diff[0]
    payload = profile / "gens" / gen_id / "payload"
    try:
        fd = _lock(
            template_root / "locks" / digest / gen_id,
            fcntl.LOCK_SH,
            create=False,
            deadline=deadline,
        )
    except OSError:
        return None
    if _read_text(profile / "current") != gen_id or not payload.is_dir():
        _unlock(fd)
        return None
    return _Generation(
        payload=payload,
        commit=commit,
        gen_id=gen_id,
        digest=digest,
        behind=behind,
        fd=fd,
        meta=meta,
    )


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
            "-c", "core.hooksPath=/dev/null",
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
    remint_flagged = pool._remint_cow_flag_path().is_file()
    deadline_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    def git(*args: str) -> str:
        return pool._git(
            worktree_path,
            "-c", "core.hooksPath=/dev/null",
            "-c", "submodule.recurse=false",
            *args,
            timeout=max(0.0, deadline - time.monotonic()),
            deadline=deadline,
            pass_fds=pass_fds,
            population=True,
        ).strip()

    def git_proc(*args: str):
        return pool._git_proc(
            worktree_path,
            "-c", "core.hooksPath=/dev/null",
            "-c", "submodule.recurse=false",
            *args,
            timeout=max(0.0, deadline - time.monotonic()),
            deadline=deadline,
            pass_fds=pass_fds,
            population=True,
        )
    generation = None
    try:
        try:
            _check_deadline(deadline)
            generation = open_usable_generation(
                project_root, base_commit=base_commit, pattern=pattern,
                **deadline_kwargs,
            )
            if generation is None:
                raise CowFallback("no-template", **kwargs)
            _verify_template_context(worktree_path, generation.meta, base_commit, **deadline_kwargs)
            _check_deadline(deadline)
            if overlay:
                if not _template_fits_base(
                    project_root, generation.payload, base_commit,
                    deadline=deadline, pass_fds=pass_fds,
                ):
                    raise CowFallback("template-path-mismatch", **kwargs)
                current_head = git("rev-parse", "HEAD")
                pool._refuse_ignored_tree_collisions(
                    worktree_path,
                    head=current_head,
                    target=generation.commit,
                    deadline=deadline,
                    pass_fds=pass_fds,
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
            if overlay:
                kind = clone_tree_payload(
                    generation.payload, worktree_path, overlay=True,
                    **deadline_kwargs,
                )
            else:
                kind = clone_tree_payload(
                    generation.payload, worktree_path,
                    **deadline_kwargs,
                )
            if kind != "clonefile":
                raise CowFallback("clonefile-not-proven", **kwargs)
            _check_deadline(deadline)
            if sparse:
                _configure_sparse(
                    worktree_path, pattern,
                    deadline=deadline, pass_fds=pass_fds,
                )
            git("read-tree", generation.commit)
            if sparse:
                git("sparse-checkout", "reapply")
            refreshed = git_proc("update-index", "-q", "--refresh")
            _check_deadline(deadline)
            if refreshed is None or refreshed.returncode not in (0, 1):
                detail = "could not run"
                if refreshed is not None:
                    detail = (
                        refreshed.stderr or refreshed.stdout or ""
                    ).strip() or f"exit {refreshed.returncode}"
                raise CowFallback(f"git-error: refresh-failed: {_short(detail)}", **kwargs)
            changed = _git_bytes(
                worktree_path, "diff-files", "--no-ext-diff", "--no-renames",
                "--name-only", "-z", **deadline_kwargs,
            )
            if changed.returncode != 0:
                raise CowFallback("git-error: diff-files failed", **kwargs)
            paths = [path for path in changed.stdout.split(b"\0") if path]
            if paths and require_exact_payload:
                raise CowFallback(
                    "template payload differs from the exact-base clone", **kwargs
                )
            for batch in _check_attr_batches(paths):
                from goalflight_worktree_pool import _plain_checkout_forbidden

                _plain_checkout_forbidden(
                    worktree_path, "checkout-index --force"
                )
                git("checkout-index", "--force", "--", *map(os.fsdecode, batch))
            status = git(
                "status", "--porcelain", "--ignored", "--untracked-files=all"
            )
            # HEAD can already be the target commit while the index describes
            # the template. Only worktree changes and extra files matter here.
            junk = next(
                (
                    line
                    for line in status.split("\n")
                    if line
                    and line[1] != " "
                    and not (
                        remint_flagged
                        and pool._is_cache_payload_path(line[3:])
                    )
                ),
                None,
            )
            if junk:
                raise CowFallback(
                    f"template-not-pristine: {_short(junk)}", **kwargs,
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
            label = "git-error" if str(exc).startswith("git ") else "clone-copy-failed"
            raise CowFallback(f"{label}: {_short(exc)}", **kwargs) from exc
        except pool.WorktreeSeatError as exc:
            raise CowFallback(f"git-error: {_short(exc)}", **kwargs) from exc
        return {
            "version": REPORT_VERSION,
            "population": "cow",
            "clone": kind,
            "reason": None,
            "generation": generation.gen_id,
            "template_commit": generation.commit,
            "profile_digest": digest,
            "behind": generation.behind,
            "filesystem": filesystem,
            "operation": operation,
            "_checkout_config": generation.meta,
        }
    finally:
        if generation is not None:
            generation.release()
