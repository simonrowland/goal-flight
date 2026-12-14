#!/usr/bin/env python3
"""Retire clean, idle writer seats while retaining a plain HEAD ref."""
from __future__ import annotations

import argparse, csv, datetime as dt, fcntl, hashlib, json, os, shutil, signal, stat, subprocess, sys, tempfile, threading, time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import goalflight_cleanup_progress as cleanup_progress
import goalflight_awake, goalflight_ledger, goalflight_reap_dispatch_homes as reap, goalflight_seat_dedupe, goalflight_worktree_gc as gc, goalflight_worktree_pool as pool

MAX_WALK_DIRS = 50000; PRIVATE_FILE_LIMIT = 50 * 1024 * 1024
# The APFS sample measured directory inodes rather than seat contents, so its
# reported zero bytes across writer seats is not a valid remint baseline.
PRIVATE_BYTES_REMINT_THRESHOLD = 0
ORPHAN_READONLY_MIN_AGE_SECONDS = 24 * 60 * 60
ZERO_COUNTS = {
    "seats_total": 0, "seats_free": 0, "seats_held": 0,
    "private_bytes": None, "private_bytes_sampled": 0,
    "private_bytes_complete": 0, "private_bytes_over_threshold": 0,
}
_RESUME_QUEUE_UNSET = object()
STOP_REQUESTED = False


class Progress:
    def __init__(self, every: float = 60.0) -> None:
        self.every = every
        self.started = self.last = time.monotonic()
        self.fields = {"items_done": 0, "items_left": "discovering"}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._heartbeat, daemon=True)
        self.thread.start()
        self.line()

    def update(self, *, items_done, items_left) -> None:
        with self.lock:
            self.fields = {"items_done": items_done, "items_left": items_left}
        if time.monotonic() - self.last >= self.every:
            self.line()

    def line(self) -> None:
        with self.lock:
            fields = dict(self.fields)
        self.last = time.monotonic()
        print(f"PROGRESS: items_done={fields['items_done']} items_left={fields['items_left']} "
              f"elapsed={self.last - self.started:.0f}s", file=sys.stderr, flush=True)

    def _heartbeat(self) -> None:
        while not self.stop.wait(self.every):
            self.line()

    def close(self) -> None:
        self.stop.set()
        self.thread.join(timeout=1)


def _stop_requested() -> bool:
    return STOP_REQUESTED


def _git(root: Path, *args: str, deadline: float, input_text: str | None = None,
         env: dict[str, str] | None = None) -> str:
    return pool._git(root, *args, deadline=deadline, input_text=input_text, env=env)


def _operation_error(error: object, _deadline: float) -> str:
    return str(error)


def _skip(path: Path, reason: str) -> None:
    event = {"event": "skip", "path": str(path), "reason": reason}
    event["lock"] = "busy/unknown"
    print(json.dumps(event), flush=True)


def _all_registered_projects(*, deadline: float) -> tuple[list[Path], list[str]]:
    """Resolve registry projects that currently own managed pooled worktrees."""
    projects: list[Path] = []
    errors: list[str] = []
    seen_common_dirs: set[Path] = set()
    for row in reap._read_project_registry_strict():
        supplied = Path(row["project_root"]).expanduser()
        try:
            if not supplied.is_dir():
                continue
            top = Path(_git(
                supplied, "rev-parse", "--show-toplevel", deadline=deadline,
            )).resolve()
            registered = pool._registered_worktree_paths(top, deadline=deadline)
            if not registered:
                continue
            root = registered[0].resolve()
            worktrees = pool.repository_worktree_root(root)
            if worktrees.is_symlink() or not worktrees.is_dir():
                continue
            if not any(
                pool.managed_worktree_path_verdict(path, project_root=root)[0] == pool.YES
                for path in registered
            ):
                continue
            common = pool._git_common_dir(root, deadline=deadline).resolve()
            if common in seen_common_dirs:
                continue
            seen_common_dirs.add(common)
            projects.append(root)
        except (OSError, TimeoutError, RuntimeError, ValueError, subprocess.SubprocessError,
                pool.WorktreeSeatError) as exc:
            if (supplied / "worktrees").is_dir():
                errors.append(f"{supplied}: registered-project scan failed: {_operation_error(exc, deadline)}")
    return sorted(projects, key=str), errors


def _orphan_readonly_open(path: Path, *, deadline: float) -> bool | None:
    # Unknown libproc results retain the checkout; this caller disables EPERM reprobes.
    if sys.platform != "darwin":
        return None
    timeout = max(0.0, min(
        pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S, deadline - time.monotonic(),
    ))
    try:
        return goalflight_seat_dedupe._seat_has_open_handles(
            path, timeout, deadline=deadline, all_users=True,
            allow_eperm_reprobe=False,
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return None


def _orphan_clone_git_state(
    project_root: Path, path: Path, snapshot: dict, *, deadline: float,
) -> tuple[str, str]:
    prefix = f"{path.name}/.git/"
    if any(
        entry.startswith(prefix) and entry.rsplit("/", 1)[-1].endswith(".lock")
        for entry in snapshot["entries"]
    ):
        return "locked", "Git lock file is present"
    try:
        refs = _git(path, "for-each-ref", "--format=%(refname)", deadline=deadline)
        for ref in ["HEAD", *(line for line in refs.splitlines() if line)]:
            commit = _git(
                path, "rev-parse", "--verify", f"{ref}^{{commit}}", deadline=deadline,
            ).strip()
            if not commit:
                return "unknown", f"{ref} does not resolve to a commit"
            _git(project_root, "cat-file", "-e", f"{commit}^{{commit}}", deadline=deadline)
    except (OSError, TimeoutError, RuntimeError, ValueError, subprocess.SubprocessError,
            pool.WorktreeSeatError) as exc:
        return "unknown", f"Git refs are not all present in the parent: {exc}"
    return "clone", ""


def _orphan_git_file_state(
    common: Path, path: Path, git_metadata: Path,
) -> tuple[str, str]:
    try:
        content = git_metadata.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        return "unknown", f"Git pointer could not be read: {exc}"
    pointer = next((
        line.partition(":")[2].strip()
        for line in content.splitlines()
        if line.lower().startswith("gitdir:")
    ), "")
    if not pointer:
        return "unknown", "Git pointer is invalid"
    admin = Path(pointer).expanduser()
    if not admin.is_absolute():
        admin = path / admin
    admin_root = common / "worktrees"
    try:
        if admin.is_symlink():
            return "unknown", "Git admin entry is a symlink"
        admin_info = admin.lstat()
    except FileNotFoundError:
        return "dangling", "Git admin entry is missing"
    except OSError as exc:
        return "unknown", f"Git admin entry could not be inspected: {exc}"
    if not stat.S_ISDIR(admin_info.st_mode):
        return "unknown", "Git admin entry is not a directory"
    try:
        admin_real = admin.resolve(strict=True)
        admin_root_real = admin_root.resolve(strict=True)
    except OSError as exc:
        return "unknown", f"Git admin path could not be resolved: {exc}"
    if admin_real.parent != admin_root_real:
        return "unknown", "Git admin entry is outside the common worktrees directory"
    backlink = admin_real / "gitdir"
    try:
        backlink_info = backlink.lstat()
    except FileNotFoundError:
        return "dangling", "Git admin backlink is missing"
    except OSError as exc:
        return "unknown", f"Git admin backlink could not be inspected: {exc}"
    if stat.S_ISLNK(backlink_info.st_mode) or not stat.S_ISREG(backlink_info.st_mode):
        return "unknown", "Git admin backlink is not a regular file"
    try:
        backlink_text = backlink.read_text(encoding="utf-8").strip()
        target = Path(backlink_text).expanduser()
        if not target.is_absolute():
            target = admin_real / target
        if target.resolve(strict=False) != git_metadata.resolve(strict=False):
            return "dangling", "Git admin backlink points elsewhere"
    except (OSError, UnicodeError, ValueError) as exc:
        return "unknown", f"Git admin backlink could not be verified: {exc}"
    return "registered", "Git admin entry points back to this checkout"


def _orphan_readonly_git_state(
    project_root: Path, common: Path, path: Path, snapshot: dict, *, deadline: float,
) -> tuple[str, str]:
    git_metadata = path / ".git"
    try:
        mode = git_metadata.lstat().st_mode
    except FileNotFoundError:
        return "plain", ""
    except OSError as exc:
        return "unknown", f"Git metadata could not be inspected: {exc}"
    if stat.S_ISDIR(mode):
        return _orphan_clone_git_state(project_root, path, snapshot, deadline=deadline)
    if stat.S_ISREG(mode):
        return _orphan_git_file_state(common, path, git_metadata)
    return "unknown", "Git metadata is not a regular pointer or directory"


def _orphan_readonly_status(
    project_root: Path, common: Path, path: Path, registered: set[Path], *,
    cutoff: float, deadline: float,
) -> tuple[dict | None, str]:
    verdict, reason = pool.read_only_worktree_path_verdict(path, project_root=project_root)
    if verdict != pool.YES:
        return None, reason
    root = pool.read_only_worktree_root(project_root)
    try:
        root_real = root.resolve(strict=False)
        resolved = path.resolve(strict=False)
        if resolved.parent != root_real:
            return None, "checkout resolves outside the read-only root"
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            return None, "not a real directory"
        if resolved in registered:
            return None, "registered worktree"
        snapshot = reap._tree_snapshot(path, deadline=deadline)
    except (OSError, TimeoutError, RuntimeError, ValueError, reap._TreeWalkLimitExceeded) as exc:
        return None, f"tree unmeasured: {exc}"
    if snapshot["newest_mtime"] > cutoff:
        return None, "recent"
    git_state, reason = _orphan_readonly_git_state(
        project_root, common, path, snapshot, deadline=deadline,
    )
    if git_state not in {"plain", "clone", "dangling"}:
        return None, reason or git_state
    opened = _orphan_readonly_open(path, deadline=deadline)
    if opened is not False:
        return None, "open" if opened else "open-path snapshot unknown"
    snapshot["orphan_git_state"] = git_state
    return snapshot, ""


def _orphan_readonly_pass(
    project_root: Path, common: Path, *, apply: bool, deadline: float,
) -> tuple[dict[str, int], list[str]]:
    counts = {
        "orphan_readonly_candidates": 0,
        "orphan_readonly_removed": 0,
        "orphan_readonly_bytes": 0,
        "orphan_readonly_bytes_would_remove": 0,
    }
    errors: list[str] = []
    root = pool.read_only_worktree_root(project_root)
    try:
        if root.parent.is_symlink() or root.resolve(strict=False) != root:
            raise OSError(f"read-only root crosses a symlink: {root}")
        info = root.lstat()
    except FileNotFoundError:
        return counts, errors
    except OSError as exc:
        return counts, [f"{project_root}: orphan read-only scan failed: {exc}"]
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        return counts, [f"{project_root}: read-only root is not a real directory: {root}"]
    try:
        paths = sorted(root.iterdir(), key=lambda path: path.name)
        registered = {
            path.resolve(strict=False)
            for path in pool._registered_worktree_paths(project_root, deadline=deadline)
        }
    except (OSError, TimeoutError, ValueError, subprocess.SubprocessError,
            pool.WorktreeSeatError) as exc:
        return counts, [f"{project_root}: orphan read-only inventory failed: {_operation_error(exc, deadline)}"]

    cutoff = time.time() - ORPHAN_READONLY_MIN_AGE_SECONDS
    for path in paths:
        snapshot, reason = _orphan_readonly_status(
            project_root, common, path, registered,
            cutoff=cutoff, deadline=deadline,
        )
        if snapshot is None:
            if reason != "not a real directory":
                print(json.dumps({
                    "event": "orphan-readonly-skip", "path": str(path),
                    "reason": reason,
                }, sort_keys=True), flush=True)
            continue
        counts["orphan_readonly_candidates"] += 1
        tree_bytes = int(snapshot["allocated_bytes"])
        if not apply:
            counts["orphan_readonly_bytes_would_remove"] += tree_bytes
            print(json.dumps({
                "event": "would-remove-orphan-readonly", "path": str(path),
                "bytes": tree_bytes,
            }, sort_keys=True), flush=True)
            continue
        quarantine = root / (
            f".goalflight-orphan-{path.name}-{os.getpid()}-{time.monotonic_ns()}"
        )
        moved = False
        try:
            with pool._read_only_allocation_lock(
                project_root, deadline=deadline, git_common_dir=common,
            ):
                with pool._hold_worktree_mutation_lock(project_root, deadline=deadline):
                    current_registered = {
                        candidate.resolve(strict=False)
                        for candidate in pool._registered_worktree_paths(
                            project_root, deadline=deadline,
                        )
                    }
                    final_snapshot, reason = _orphan_readonly_status(
                        project_root, common, path, current_registered,
                        cutoff=cutoff, deadline=deadline,
                    )
                    if final_snapshot is None:
                        print(json.dumps({
                            "event": "orphan-readonly-skip", "path": str(path),
                            "reason": f"changed before removal: {reason}",
                        }, sort_keys=True), flush=True)
                        continue
                    git_state = final_snapshot["orphan_git_state"]
                    gc._rename_exclusive(path, quarantine)
                    moved = True
                    moved_info = quarantine.lstat()
                    fingerprint = final_snapshot["fingerprints"].get(path.name)
                    if fingerprint is None or (moved_info.st_dev, moved_info.st_ino) != fingerprint[:2]:
                        gc._rename_exclusive(quarantine, path)
                        moved = False
                        pool._fsync_directory(root)
                        print(json.dumps({
                            "event": "orphan-readonly-skip", "path": str(path),
                            "reason": "checkout inode changed before quarantine",
                        }, sort_keys=True), flush=True)
                        continue
                    opened = _orphan_readonly_open(quarantine, deadline=deadline)
                    if opened is not False:
                        gc._rename_exclusive(quarantine, path)
                        moved = False
                        pool._fsync_directory(root)
                        print(json.dumps({
                            "event": "orphan-readonly-skip", "path": str(path),
                            "reason": "open after quarantine" if opened else "open-path snapshot unknown after quarantine",
                        }, sort_keys=True), flush=True)
                        continue
                    shutil.rmtree(quarantine)
                    moved = False
                    counts["orphan_readonly_removed"] += 1
                    counts["orphan_readonly_bytes"] += int(final_snapshot["allocated_bytes"])
                    pool._fsync_directory(root)
                    if git_state == "dangling":
                        removed, detail = gc._remove_named_checkout_admin(
                            project_root, str(path), deadline=deadline,
                        )
                        if not removed and "no admin dir" not in detail:
                            errors.append(f"{path}: dangling Git admin cleanup failed: {detail}")
                    tree_bytes = int(final_snapshot["allocated_bytes"])
            print(json.dumps({
                "event": "removed-orphan-readonly", "path": str(path),
                "bytes": tree_bytes,
            }, sort_keys=True), flush=True)
        except (OSError, TimeoutError, ValueError, RuntimeError, subprocess.SubprocessError,
                pool.WorktreeSeatError) as exc:
            if moved and not os.path.lexists(path) and os.path.lexists(quarantine):
                try:
                    gc._rename_exclusive(quarantine, path)
                    pool._fsync_directory(root)
                    moved = False
                except (OSError, RuntimeError, pool.WorktreeSeatError) as restore_exc:
                    errors.append(f"{path}: quarantine restore failed at {quarantine}: {restore_exc}")
            errors.append(f"{path}: orphan read-only removal failed: {_operation_error(exc, deadline)}")
    print(json.dumps({
        "event": "orphan-readonly-summary", "project": str(project_root),
        "apply": apply, **counts,
    }, sort_keys=True), flush=True)
    return counts, errors


def _metadata(stream, *, allow_empty: bool = False) -> dict | None:
    try:
        stream.seek(0)
        raw = stream.read()
        if not raw.strip():
            return {} if allow_empty else None
        value = json.loads(raw)
    except (AttributeError, OSError, UnicodeError, ValueError, TypeError):
        return None
    if not isinstance(value, dict): return None
    if any(value.get(key) is not None and not isinstance(value[key], str)
           for key in ("dispatch_id", "controller_label", "start_token")):
        return None
    return None if value and type(value.get("pid")) is not int else value


def _locks(root: Path, path: Path, common: Path, deadline: float, *,
           dry_run: bool, acting: bool = False):
    guard, error = gc._acquire_pool_action_lock(
        root, str(path), deadline=deadline, registry_root=common,
        allow_registry_migration=not dry_run,
    )
    if guard is None or error: raise pool.WorktreePathLockBusy(error or "seat action lock unavailable")
    fence = None
    try:
        if acting: fence = pool._acquire_worktree_path_transition_fence(path, shared=False, deadline=deadline, nonblocking=True, common_dir=common)
        lock_path = pool.worktree_path_lock_path(path)
        identity = pool._registered_lock_identity(lock_path, registry_root=common, deadline=deadline, allow_migration=not dry_run)
        if identity is None: raise pool.WorktreePathLockUnknown(f"occupancy lock is not registered: {lock_path}")
        flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = pool._open_lock_path_safely(lock_path, flags, expected_stat=identity)
        try:
            handle = os.fdopen(fd, "r+", encoding="utf-8")
        except OSError:
            os.close(fd); raise
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            handle.close(); raise
        occupancy = pool.WorktreePathLock(path=path, lock_file=handle, dispatch_id="seat-refresh")
        return guard, occupancy, fence
    except BaseException:
        if fence is not None: fence.close()
        guard.close(); raise


def _release(locks) -> None:
    if locks:
        guard, occupancy, fence = locks
        occupancy.release(); guard.close()
        if fence is not None: fence.close()


def _nested(path: Path, deadline: float) -> list[str]:
    found, visited = [], 0
    for current, dirs, files in os.walk(path, followlinks=False, onerror=lambda exc: (_ for _ in ()).throw(exc)):
        cleanup_progress.advance()
        here = Path(current)
        visited += 1
        if visited > MAX_WALK_DIRS: raise OSError("nested checkout scan limit exceeded")
        if here != path and (".git" in dirs or ".git" in files):
            found.append(here.relative_to(path).as_posix())
            dirs[:] = []
        else:
            dirs[:] = [name for name in dirs if name != ".git"]
    return found


def _status(path: Path, deadline: float) -> tuple[str, str, list[str]]:
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0"}; mode = ("-c", "core.fileMode=true")
    changed = pool._git_nul(path, *mode, "status", "--porcelain=v1", "-z", "--untracked-files=all", env=env, deadline=deadline)
    ignored = pool._git_nul(path, *mode, "status", "--porcelain=v1", "-z", "--ignored=matching", "--", "docs-private", env=env, deadline=deadline)
    return changed, ignored, _nested(path, deadline)


def _ignored_docs_private_files(path: Path, deadline: float) -> list[tuple[str, Path, int]]:
    private = path / "docs-private"
    if private.is_symlink(): raise OSError("docs-private contains a symlink")
    if not private.exists(): return []
    if not private.is_dir(): raise OSError("docs-private is not a directory")
    paths, visited = [], 0
    for current, dirs, files in os.walk(
        private, followlinks=False,
        onerror=lambda exc: (_ for _ in ()).throw(exc),
    ):
        visited += 1
        if visited > MAX_WALK_DIRS: raise OSError("docs-private scan limit exceeded")
        here = Path(current)
        for name in dirs:
            cleanup_progress.advance()
            if (here / name).is_symlink(): raise OSError("docs-private contains a symlink directory")
        for name in files:
            cleanup_progress.advance()
            candidate = here / name
            info = candidate.lstat()
            if candidate.is_symlink() or not candidate.is_file():
                raise OSError("docs-private contains a non-regular file")
            paths.append((candidate.relative_to(path).as_posix(), candidate, info.st_size))
    if not paths: return []
    paths.sort(key=lambda row: row[0])
    payload = "".join(relative + "\0" for relative, _candidate, _size in paths)
    result = pool._git_proc(
        path, "check-ignore", "-z", "--stdin", input_text=payload,
        deadline=deadline,
    )
    if result is None or result.returncode not in (0, 1):
        detail = (result.stderr or result.stdout or "") if result is not None else "git check-ignore could not run"
        raise pool.WorktreeSeatError(f"git check-ignore failed: {detail.strip()}")
    ignored = set(value for value in result.stdout.split("\0") if value)
    return [(relative, candidate, size) for relative, candidate, size in paths if relative in ignored]


def _sha256(path: Path, deadline: float) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while True:
            block = stream.read(1024 * 1024)
            cleanup_progress.advance()
            if not block: break
            digest.update(block)
    return digest.hexdigest()


def _clean(path: Path, deadline: float) -> tuple[bool, dict]:
    changed, ignored, nested = _status(path, deadline); tokens = [value for value in changed.split("\0") if value]
    flags = pool._git_nul(path, "ls-files", "-v", "-z", env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"}, deadline=deadline)
    index_flags = {"skip_worktree": [], "assume_unchanged": []}
    for record in flags.split("\0"):
        cleanup_progress.advance()
        if len(record) < 3 or record[1] != " ": continue
        if record[0] == "S": index_flags["skip_worktree"].append(record[2:])
        elif record[0].islower(): index_flags["assume_unchanged"].append(record[2:])
    detail = {"changed_entries": len(tokens), "changed_statuses": sorted({v[:2] for v in tokens if len(v) >= 2}), "ignored_docs_private": sum(bool(v) for v in ignored.split("\0")), "nested_checkouts": nested, "index_flags": index_flags, "index_flagged_entries": sum(len(paths) for paths in index_flags.values())}
    try:
        _ignored_docs_private_files(path, deadline)
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        detail["ignored_docs_private_error"] = str(exc)
        return False, detail
    return not (changed or nested or detail["index_flagged_entries"]), detail


def _holder_clear(root: Path, path: Path, metadata: list[dict], *, resumable_ok: bool) -> tuple[bool, str]:
    for item in metadata:
        if not isinstance(item, dict): return False, "holder metadata is malformed"
        if item and type(item.get("pid")) is not int:
            return False, "holder metadata is malformed"
        dispatch_id = item.get("dispatch_id")
        if pool._lock_identity_liveness(item) is True:
            return False, "lock holder process is live"
        if not dispatch_id:
            item["_holder_state"] = "none"
            continue
        record, live = pool._holder_record(dispatch_id, project_root=root, lock_metadata=item)
        item["_holder_state"] = str((record or {}).get("state") or "unknown")
        if live is True: return False, f"holder {dispatch_id} is live"
    return True, ""


def _unowned(root: Path, path: Path, index, cwd, *, resumable_ok: bool,
             deadline: float) -> tuple[bool, str]:
    if cwd is not None and pool._process_cwd_under_seat(cwd, path) is True:
        return False, "live process cwd"
    branch_result = pool._git_proc(path, "symbolic-ref", "--short", "HEAD", deadline=deadline)
    branch = branch_result.stdout.strip() if branch_result and branch_result.returncode == 0 else ""
    for row in index.records:
        named = gc._record_cwd_matches(row, str(path), ledger_index=index) or gc._pathless_record_names_worktree(row, str(path), branch)
        if named and gc._identity_live(row) is True:
            return False, f"dispatch {row.get('dispatch_id') or 'unknown'} is live"
    return True, ""


def _resume_blocked(
    path: Path,
    ids: set[str],
    index,
    pending=_RESUME_QUEUE_UNSET,
    *,
    resumable_ok: bool = False,
) -> tuple[bool, str]:
    if pending is _RESUME_QUEUE_UNSET: pending = reap._pending_codex_home_resume_ids()
    if pending is None: return True, "resume queue unreadable"
    by_id = {str(row.get("dispatch_id")): row for row in index.records if row.get("dispatch_id")}
    related = set(ids)
    for dispatch_id in ids:
        chain = reap._resume_chain_ids(dispatch_id, by_id)
        if chain is not None: related.update(chain)
    if pending & related and not resumable_ok:
        return True, "dispatch or lineage is pending resume"
    return False, ""


def _record_survey(state: dict, key: str, *, free: bool) -> None:
    surveyed = state.setdefault("surveyed_seats", set())
    busy = state.setdefault("busy_seats", set())
    surveyed.add(key)
    if free:
        busy.discard(key)
    else:
        busy.add(key)


def _seat_state_key(path: Path, root: Path) -> str:
    return f"seat-refresh\0{root}\0{path}"


AWAKE_IDLE_SCAN_CURSOR_VERSION = 1


def _scan_project_signature(projects: list[Path]) -> list[str]:
    return [str(project.expanduser().absolute()) for project in projects]


def _load_awake_idle_scan_cursor(home: Path, projects: list[Path]) -> dict | None:
    path = home / "seat-refresh-awake-idle-cursor.json"
    try:
        cursor = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None
    if (not isinstance(cursor, dict)
            or cursor.get("version") != AWAKE_IDLE_SCAN_CURSOR_VERSION
            or cursor.get("projects") != _scan_project_signature(projects)
            or type(cursor.get("project_index")) is not int
            or not 0 <= cursor["project_index"] <= len(projects)
            or type(cursor.get("complete")) is not bool
            or not isinstance(cursor.get("candidate_ids"), list)
            or not all(isinstance(value, str) for value in cursor["candidate_ids"])):
        return None
    current_root = cursor.get("current_root")
    remaining_paths = cursor.get("remaining_paths")
    if current_root is not None and not isinstance(current_root, str):
        return None
    if remaining_paths is not None and (
        not isinstance(remaining_paths, list)
        or not all(isinstance(value, str) for value in remaining_paths)
    ):
        return None
    if current_root is None and remaining_paths not in (None, []):
        return None
    return cursor


def _save_awake_idle_scan_cursor(
    home: Path, projects: list[Path], *, project_index: int,
    current_root: str | None, remaining_paths: list[str] | None,
    candidate_ids: set[str], complete: bool,
) -> None:
    path = home / "seat-refresh-awake-idle-cursor.json"
    payload = {
        "version": AWAKE_IDLE_SCAN_CURSOR_VERSION,
        "projects": _scan_project_signature(projects),
        "project_index": project_index,
        "current_root": current_root,
        "remaining_paths": remaining_paths,
        "candidate_ids": sorted(candidate_ids),
        "complete": complete,
    }
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=path.parent,
            prefix=".seat-refresh-awake-idle-", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            json.dump(payload, stream, separators=(",", ":"), sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        pool._fsync_directory(path.parent)
    except OSError:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def _is_claude_session_scratchpad(path: Path) -> bool:
    try:
        parts = Path(os.path.realpath(path)).parts
    except OSError:
        parts = path.absolute().parts
    return (parts[:3] == ("/", "private", "tmp") and len(parts) > 4
            and parts[3].startswith("claude-") and "scratchpad" in parts[4:])


def _activity(path: Path, root: Path, state: dict, deadline: float) -> tuple[float | None, float]:
    key = _seat_state_key(path, root)
    idle = state.get("seats", {}).get(key)
    try:
        info = path.stat(); oldest = getattr(info, "st_birthtime", info.st_ctime)
    except (KeyError, TypeError, ValueError, OSError): oldest = time.time()
    return idle, oldest


def _unmerged(path: Path, deadline: float) -> int:
    branch = pool._git_proc(path, "symbolic-ref", "-q", "HEAD", deadline=deadline)
    current = branch.stdout.strip() if branch and branch.returncode == 0 else ""
    others = [ref for ref in _git(path, "for-each-ref", "--format=%(refname)", "refs/heads", deadline=deadline).splitlines() if ref and ref != current]
    return int(_git(path, "rev-list", "--count", "HEAD", *( ["--not", *others] if others else []), deadline=deadline))


def _append_ledger(home: Path, row: list[str]) -> None:
    path = home / "harvest-ledger" / "pins.tsv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+", encoding="utf-8", newline="") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX); stream.seek(0, os.SEEK_END)
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        if stream.tell() == 0: writer.writerow(["controller_label", "project", "seat", "ref", "file_count", "unmerged_count", "issue"])
        writer.writerow(row); stream.flush(); os.fsync(stream.fileno())


def _label(path: Path, metadata: list[dict], index) -> str:
    for item in metadata:
        record = goalflight_ledger.read_record(item["dispatch_id"]) if item.get("dispatch_id") else None
        if (record or {}).get("controller_label") or item.get("controller_label"):
            return str((record or {}).get("controller_label") or item.get("controller_label"))
    owners = [row for row in index.records if gc._record_cwd_matches(row, str(path), ledger_index=index)]
    owners.sort(key=lambda row: str(row.get("updated_at") or row.get("ended_at") or ""), reverse=True)
    return str(owners[0].get("controller_label") or "unlabeled") if owners else "unlabeled"


def _dirty_row(home: Path, root: Path, path: Path, metadata: list[dict], index,
               details: dict, deadline: float) -> None:
    issue = json.dumps(details, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    label = _label(path, metadata, index)
    _append_ledger(home, [label, str(root), path.name, "", str(details["changed_entries"] + details["ignored_docs_private"] + len(details["nested_checkouts"]) + details.get("index_flagged_entries", 0)), str(_unmerged(path, deadline)), issue])


def _pin(root: Path, path: Path, deadline: float) -> tuple[str, str]:
    head = _git(path, "rev-parse", "HEAD^{commit}", deadline=deadline)
    private_files = _ignored_docs_private_files(path, deadline)
    pinned = head
    if private_files:
        small_files, dropped = [], []
        for relative, candidate, size in private_files:
            if size > PRIVATE_FILE_LIMIT:
                dropped.append({"path": relative, "size_bytes": size, "sha256": _sha256(candidate, deadline)})
            else:
                small_files.append(relative)
        with tempfile.TemporaryDirectory(prefix="seat-refresh-index-", dir=os.environ.get("TMPDIR") or None) as scratch:
            env = {**os.environ, "GIT_INDEX_FILE": str(Path(scratch) / "index")}
            _git(path, "read-tree", head, deadline=deadline, env=env)
            if small_files: _git(path, "add", "-f", "--", *small_files, deadline=deadline, env=env)
            tree = _git(path, "write-tree", deadline=deadline, env=env)
            lines = ["Seat refresh private data pin", ""]
            if small_files: lines.append(f"Pinned {len(small_files)} ignored docs-private file(s) under the size limit.")
            if dropped:
                lines.extend(["", "Dropped ignored docs-private files over 50 MiB (JSON lines):"])
                lines.extend(json.dumps(row, sort_keys=True, ensure_ascii=True) for row in dropped)
            pinned = _git(
                path, "commit-tree", tree, "-p", head, deadline=deadline,
                input_text="\n".join(lines) + "\n",
            ).strip()
    seat = pool.sanitize_controller_ring_label(os.path.relpath(path, root).replace(os.sep, "-"))
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ref = f"refs/keep/seat-refresh/{seat}-{stamp}"
    _git(root, "update-ref", "--create-reflog", ref, pinned, "", deadline=deadline)
    if _git(root, "rev-parse", ref, deadline=deadline) != pinned: raise OSError(f"pin verification failed: {ref}")
    return ref, head


def _verify(root: Path, path: Path, locks, index, *, resumable_ok: bool, deadline: float,
            cwd_snapshot=None, fresh_cwd: bool = True, pending_resume_ids=_RESUME_QUEUE_UNSET) -> tuple[bool, str, list[dict], dict, str]:
    guard, occupancy, _fence = locks; metadata = [_metadata(guard, allow_empty=True), _metadata(occupancy._lock_file)]
    if path.is_symlink() or not path.is_dir(): return False, "seat path changed or is not a directory", metadata, {}, ""
    clear, reason = _holder_clear(root, path, metadata, resumable_ok=resumable_ok)
    if not clear: return False, reason, metadata, {}, ""
    cwd = pool._native_process_cwd_snapshot(timeout_s=pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S, deadline=deadline) if fresh_cwd else cwd_snapshot
    clear, reason = _unowned(root, path, index, cwd, resumable_ok=resumable_ok, deadline=deadline)
    if not clear: return False, reason, metadata, {}, ""
    ids = {str(item["dispatch_id"]) for item in metadata if item.get("dispatch_id")}
    ids.update(str(row["dispatch_id"]) for row in index.records if row.get("dispatch_id") and gc._record_cwd_matches(row, str(path), ledger_index=index))
    blocked, reason = _resume_blocked(
        path, ids, index, pending_resume_ids, resumable_ok=resumable_ok,
    )
    if blocked: return False, reason, metadata, {}, ""
    if reap._cleanup_hold_reason(path, ids, match_path_name=True): return False, "cleanup hold", metadata, {}, ""
    clean, details = _clean(path, deadline)
    head = _git(path, "rev-parse", "HEAD^{commit}", deadline=deadline)
    reason = "" if clean else f"dirty: {json.dumps(details, sort_keys=True)}"
    return clean, reason, metadata, details, head


def _survey(root: Path, common: Path, deadline: float, state: dict, resumable_ok: bool,
            *, dry_run: bool, progress: Progress | None = None) -> tuple[list[dict], dict]:
    paths = [path for path in pool._registered_worktree_paths(root, deadline=deadline)
             if not _is_claude_session_scratchpad(path)]
    work_paths = [path for path in paths if path.resolve(strict=False) != root.resolve(strict=False)]
    seats = state.setdefault("seats", {})
    scanned = {_seat_state_key(path, root) for path in work_paths}
    prefix = f"seat-refresh\0{root}\0"
    for key in list(seats):
        if key.startswith(prefix) and key not in scanned: seats.pop(key, None)
    index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
    cwd = pool._native_process_cwd_snapshot(timeout_s=pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S, deadline=deadline)
    pending_resume_ids = reap._pending_codex_home_resume_ids()
    items, total, free, private, sampled, complete = [], 0, 0, 0, 0, 0
    for path_index, path in enumerate(work_paths):
        cleanup_progress.advance()
        if progress is not None:
            progress.update(items_done=path_index, items_left=len(work_paths) - path_index)
        state_key = _seat_state_key(path, root)
        if _stop_requested():
            raise InterruptedError("stop requested")
        readonly, readonly_reason = pool.read_only_worktree_path_verdict(path, project_root=root)
        if readonly != pool.NO:
            seats.pop(state_key, None)
            _record_survey(state, state_key, free=False)
            _skip(path, readonly_reason if readonly == pool.UNKNOWN else "read-only checkout")
            continue
        verdict, why, _, _ = pool._registered_pool_seat_lock_info(
            path, project_root=root, deadline=deadline, registry_root=common,
            allow_registry_migration=not dry_run,
        )
        if verdict == pool.NO:
            seats.pop(state_key, None)
            _record_survey(state, state_key, free=False)
            items.append({"path": path, "kind": "loose", "free": False})
            print(json.dumps({"event": "loose-worktree", "path": str(path), "action": "report-and-pin-only"}), flush=True)
            continue
        if verdict != pool.YES:
            reason = _operation_error(why, deadline)
            if "deadline expired" in reason.lower():
                _skip(path, reason)
                continue
            seats.pop(state_key, None)
            _record_survey(state, state_key, free=False)
            _skip(path, reason)
            continue
        total += 1
        item = {"path": path, "kind": "writer", "free": False, "oldest": time.time(), "idle": None}
        locks = None
        try:
            locks = _locks(root, path, common, deadline, dry_run=dry_run)
            ok, reason, metadata, details, head = _verify(
                root, path, locks, index, resumable_ok=resumable_ok, deadline=deadline,
                cwd_snapshot=cwd, fresh_cwd=False, pending_resume_ids=pending_resume_ids,
            )
            if not ok: reason = _operation_error(reason, deadline)
            item.update(free=ok, reason=reason, metadata=metadata, details=details, head=head)
            if ok:
                item["idle"], item["oldest"] = _activity(path, root, state, deadline)
                free += 1
                if sys.platform == "darwin":
                    started = time.monotonic()
                    try:
                        item["private_bytes"] = goalflight_seat_dedupe._private_bytes(
                            path, stop_after=PRIVATE_BYTES_REMINT_THRESHOLD,
                            deadline=deadline, progress=cleanup_progress.advance,
                        )
                        item["private_measurement"] = (
                            "over_threshold"
                            if item["private_bytes"] > PRIVATE_BYTES_REMINT_THRESHOLD
                            else "measured"
                        )
                        private += item["private_bytes"]
                        sampled += 1
                        if item["private_measurement"] == "measured":
                            complete += 1
                    except OSError:
                        item["private_bytes"] = None
                        item["private_measurement"] = "unmeasured"
                    finally:
                        item["private_walk_seconds"] = round(time.monotonic() - started, 6)
            else: seats.pop(state_key, None)
        except (OSError, ValueError, TimeoutError, pool.WorktreeSeatError) as exc: item["reason"] = _operation_error(exc, deadline)
        finally:
            _release(locks)
        if not item["free"]: seats.pop(state_key, None)
        _record_survey(state, state_key, free=bool(item["free"]))
        items.append(item)
        holder = ",".join(value.get("_holder_state", "unknown") if isinstance(value, dict) else "malformed" for value in item.get("metadata", [])) or "unknown"
        event = {"event": "survey", "project": str(root), "path": str(path), "holder": holder,
                 "free": item["free"], "idle_seconds": item.get("idle"), "reason": item.get("reason", "")}
        if sys.platform == "darwin" and item["free"]:
            if item.get("private_measurement") == "over_threshold":
                event["private_bytes_lower_bound"] = item["private_bytes"]
            else:
                event["private_bytes"] = (
                    item["private_bytes"]
                    if item.get("private_bytes") is not None else "unmeasured"
                )
            event.update(
                private_measurement=item.get("private_measurement", "unmeasured"),
                private_walk_seconds=item.get("private_walk_seconds"),
            )
        event["lock"] = "free" if item["free"] else "busy/unknown"
        print(json.dumps(event, sort_keys=True), flush=True)
    if progress is not None:
        progress.update(items_done=len(work_paths), items_left=0)
    return items, {"seats_total": total, "seats_free": free, "seats_held": total - free,
                   "private_bytes": private if sys.platform == "darwin" and complete == total else None,
                   "private_bytes_sampled": sampled,
                   "private_bytes_complete": complete,
                   "private_bytes_over_threshold": sampled - complete}


def _cow_hygiene_remint(root: Path, path: Path, common: Path, *, args,
                        deadline: float) -> str:
    locks = None
    try:
        locks = _locks(root, path, common, deadline, dry_run=False, acting=True)
        index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
        ok, reason, _metadata_rows, _details, _head = _verify(
            root, path, locks, index, resumable_ok=args.resumable_ok, deadline=deadline,
        )
        if not ok:
            return f"skipped: {reason}"
        if _unmerged(path, deadline):
            return "skipped: unharvested commits"
        try:
            private_bytes = goalflight_seat_dedupe._private_bytes(
                path, stop_after=PRIVATE_BYTES_REMINT_THRESHOLD,
                deadline=deadline, progress=cleanup_progress.advance,
            )
        except TimeoutError:
            raise
        except OSError as exc:
            return f"unmeasured: {exc}"
        if private_bytes <= PRIVATE_BYTES_REMINT_THRESHOLD:
            return f"current: private_bytes={private_bytes}"
        branch = _git(path, "symbolic-ref", "--short", "HEAD", deadline=deadline)
        base_ref = pool.default_seat_base(root)
        base_commit = _git(root, "rev-parse", "--verify", f"{base_ref}^{{commit}}", deadline=deadline)
        cow_plan = pool._cow_prepare_outside_locks(
            root, base_commit, deadline=deadline, require_cow=True,
        )
        if not cow_plan[0] or cow_plan[1]:
            raise pool.WorktreeSeatUnavailable(
                f"CoW-only remint unavailable: {cow_plan[1] or 'CoW template disabled'}",
                seat_name=path.name, reason="cow_required",
            )
        pool._remint_reused_seat(
            root, path, branch=branch, base_commit=base_commit,
            keep_id="seat-refresh-cow-hygiene", cow_plan=cow_plan,
            occupancy_lock=locks[1],
            require_cow=True,
        )
        return f"reminted: private_bytes={private_bytes}"
    finally:
        _release(locks)


def _process(project: Path, args, home: Path, state: dict,
             deadline: float, progress: Progress | None = None) -> tuple[Path | None, dict, list[str]]:
    try:
        root = Path(_git(project.expanduser().resolve(), "rev-parse", "--show-toplevel", deadline=deadline)).resolve()
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        return None, {}, [_operation_error(exc, deadline)]
    try:
        common = pool._git_common_dir(root, deadline=deadline)
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        return root, ZERO_COUNTS | {"retired": 0}, [_operation_error(exc, deadline)]
    orphan_counts, errors = _orphan_readonly_pass(
        root, common, apply=args.apply, deadline=deadline,
    )
    if args.apply:
        try:
            base = pool.default_seat_base(root)
            prepared = pool._cow_prepare_outside_locks(root, base, deadline=deadline)
            if prepared[1]: print(f"seat refresh: template preparation warning for {root}: {prepared[1]}", file=sys.stderr, flush=True)
        except (OSError, pool.WorktreeSeatError) as exc:
            return root, ZERO_COUNTS | {"retired": 0} | orphan_counts, [*errors, _operation_error(exc, deadline)]
    try: items, counts = _survey(root, common, deadline, state, args.resumable_ok,
                                 dry_run=not args.apply, progress=progress)
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        return root, ZERO_COUNTS | {"retired": 0} | orphan_counts, [*errors, _operation_error(exc, deadline)]
    if args.apply:
        index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
        for item in (row for row in items if row["kind"] == "loose"):
            try:
                clean, details = _clean(item["path"], deadline)
                if clean:
                    ref, _ = _pin(root, item["path"], deadline); unmerged = _unmerged(item["path"], deadline)
                    if unmerged: _append_ledger(home, [_label(item["path"], [], index), str(root), item["path"].name, ref, "0", str(unmerged), "unmerged commits"])
                    print(json.dumps({"event": "loose-pinned", "path": str(item["path"]), "ref": ref}), flush=True)
                else: _dirty_row(home, root, item["path"], [], index, details, deadline)
            except (OSError, TimeoutError, ValueError, pool.WorktreeSeatError) as exc:
                reason = _operation_error(exc, deadline)
                print(json.dumps({"event": "loose-skip", "path": str(item["path"]), "reason": reason}, sort_keys=True), flush=True)
    free = sorted(
        (item for item in items if item["kind"] == "writer" and item["free"]),
        key=lambda item: (
            item.get("idle") is None,
            -(item.get("idle") or 0),
            item["oldest"],
            str(item["path"]),
        ),
    )
    if not args.apply:
        for item in free:
            if (sys.platform == "darwin"
                    and item.get("private_measurement") == "over_threshold"
                    and _unmerged(item["path"], deadline) == 0):
                print(json.dumps({"event": "would-remint", "path": str(item["path"]),
                                  "reason": "CoW divergence",
                                  "private_bytes_lower_bound": item["private_bytes"],
                                  "private_measurement": "over_threshold",
                                  "threshold_bytes": PRIVATE_BYTES_REMINT_THRESHOLD,
                                  "private_walk_seconds": item.get("private_walk_seconds")},
                                 sort_keys=True), flush=True)
        return root, {**counts, "retired": 0, **orphan_counts}, errors
    retired = reminted = 0
    writer_items = [row for row in sorted(
        (row for row in items if row["kind"] == "writer"),
        key=lambda row: (row.get("oldest", float("inf")), str(row["path"])),
    )]
    free_items = iter(free)
    writer_items = [next(free_items) if row["free"] else row for row in writer_items]
    for item_index, item in enumerate(writer_items):
        cleanup_progress.advance()
        if progress is not None:
            progress.update(items_done=item_index, items_left=len(writer_items) - item_index)
        path = item["path"]
        if _stop_requested():
            break
        if item.get("reason", "").startswith("dirty:"):
            try:
                index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
                _dirty_row(home, root, path, item.get("metadata", []), index, item["details"], deadline)
            except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
                errors.append(f"{path}: dirty report failed: {_operation_error(exc, deadline)}")
        if not item["free"]: continue
        if (sys.platform == "darwin"
                and item.get("private_measurement") == "over_threshold"
                and _unmerged(path, deadline) == 0):
            try:
                result = _cow_hygiene_remint(root, path, common, args=args, deadline=deadline)
                if result.startswith("reminted:"):
                    reminted += 1
                    print(json.dumps({"event": "reminted", "project": str(root), "path": str(path),
                                      "reason": "CoW divergence",
                                      "private_bytes_lower_bound": item["private_bytes"],
                                      "private_measurement": "over_threshold",
                                      "private_walk_seconds": item.get("private_walk_seconds")},
                                     sort_keys=True), flush=True)
                    continue
                if result.startswith("current:"):
                    pass
                else:
                    print(json.dumps({"event": "cow-remint-skipped", "path": str(path),
                                      "reason": result,
                                      "private_measurement": "unmeasured" if result.startswith("unmeasured:") else "measured"},
                                     sort_keys=True), flush=True)
            except (OSError, TimeoutError, ValueError, pool.WorktreeSeatError) as exc:
                errors.append(f"{path}: CoW hygiene remint failed: {exc}")
                _skip(path, f"CoW hygiene remint failed: {exc}")
                continue
    if progress is not None:
        progress.update(items_done=len(writer_items), items_left=0)
    return root, {**counts, "retired": retired, "reminted": reminted, **orphan_counts}, errors


def _census(home: Path, root: Path, counts: dict) -> None:
    path, now = home / "seat-census.jsonl", dt.datetime.now(dt.timezone.utc)
    try:
        history = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    except (OSError, ValueError): history = []
    recent = []
    for row in history:
        try:
            stamp = dt.datetime.fromisoformat(row["timestamp"])
            if row.get("type") == "census" and row.get("project_root") == str(root) and now - dt.timedelta(days=7) <= stamp < now: recent.append((stamp, row))
        except (KeyError, TypeError, ValueError): pass
    warnings = []
    if recent:
        old = min(recent, key=lambda pair: pair[0])[1]
        for key in ("seats_total", "private_bytes"):
            current_private_complete = counts.get(
                "private_bytes_complete", counts.get("private_bytes_sampled"),
            )
            previous_private_complete = old.get(
                "private_bytes_complete", old.get("private_bytes_sampled"),
            )
            same_sample = key != "private_bytes" or (
                counts.get("private_bytes_sampled") == counts.get("seats_total")
                and current_private_complete == counts.get("seats_total")
                and old.get("private_bytes_sampled") == old.get("seats_total")
                and previous_private_complete == old.get("seats_total")
            )
            before, after = old.get(key), counts.get(key)
            if same_sample and isinstance(before, int) and isinstance(after, int) and (after > before * 1.2 if before else after > 0): warnings.append(f"{key} grew from {before} to {after} (>20% over 7 days)")
    home.mkdir(parents=True, exist_ok=True)
    rows = [{"type": "census", "timestamp": now.isoformat(), "project_root": str(root), **counts}]
    rows.extend({"type": "warning", "timestamp": now.isoformat(), "project_root": str(root), "warning": text} for text in warnings)
    with path.open("a", encoding="utf-8") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        stream.writelines(json.dumps(row, sort_keys=True) + "\n" for row in rows); stream.flush(); os.fsync(stream.fileno())


def _report_incomplete(reason: str, items_done: int, items_left: int) -> None:
    print(f"seat refresh: INCOMPLETE: {reason}; items_done={items_done}; "
          f"items_left={items_left}", flush=True)


def _request_stop(_signum, _frame) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True


def main(argv: list[str] | None = None) -> int:
    with cleanup_progress.reporting():
        return _run(argv)


def _run(argv: list[str] | None) -> int:
    global STOP_REQUESTED
    STOP_REQUESTED = False
    parser = argparse.ArgumentParser(description=__doc__)
    project_selection = parser.add_mutually_exclusive_group()
    project_selection.add_argument("--project-root", action="append", default=[], type=Path)
    project_selection.add_argument("--all-registered-projects", action="store_true")
    parser.add_argument("--idle-hours", type=float, default=None,
                        help="hard-expiry age in hours (defaults to 6 and is capped at 6)")
    parser.add_argument("--warm", type=int, default=4)
    parser.add_argument(
        "--resumable-ok", action="store_true",
        help="allow seat maintenance when its dispatch or lineage is queued to resume",
    )
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if args.idle_hours is not None and args.idle_hours < 0:
        parser.error("idle hours must be non-negative")
    selection_errors: list[str] = []
    if args.all_registered_projects:
        try:
            projects, selection_errors = _all_registered_projects(deadline=float("inf"))
        except (OSError, TypeError, ValueError, pool.WorktreeSeatError) as exc:
            print(f"seat refresh: registered-project discovery failed: {exc}", file=sys.stderr, flush=True)
            return 1
    else:
        projects = args.project_root or [Path.cwd()]
    old_sigterm = None
    if threading.current_thread() is threading.main_thread():
        old_sigterm = signal.signal(signal.SIGTERM, _request_stop)
    progress = Progress()
    deadline = float("inf")
    home = Path(os.environ.get("GOALFLIGHT_CODEX_STATE_DIR", "~/.goal-flight")).expanduser()
    for error in selection_errors:
        print(f"seat refresh: {error}", file=sys.stderr, flush=True)
    state_lock = None
    state_lock_acquired = False
    try:
        if args.apply:
            home.mkdir(parents=True, exist_ok=True)
            state_lock = (home / "seat-refresh-activity.lock").open("a+")
            while True:
                progress.update(items_done=0, items_left=len(projects))
                if _stop_requested():
                    _report_incomplete("stop requested while waiting for activity lock", 0, len(projects))
                    return 1
                try:
                    fcntl.flock(state_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    state_lock_acquired = True
                    break
                except BlockingIOError:
                    time.sleep(0.05)
        expiry_status = False
        try:
            expiry_report = pool.retire_expired_pool_seats(
                projects,
                apply=args.apply,
                idle_hours=args.idle_hours,
            )
        except (OSError, TimeoutError, ValueError, pool.WorktreeSeatError) as exc:
            print(f"seat refresh: hard-expiry pass failed: {exc}", file=sys.stderr, flush=True)
            expiry_status = True
        else:
            for repository in expiry_report.get("repositories", []):
                repo = repository.get("repo")
                for seat in repository.get("retired_seats", []):
                    print(json.dumps({
                        "event": seat.get("action"),
                        "project": repo,
                        **seat,
                    }, sort_keys=True), flush=True)
                for skip in repository.get("skips", []):
                    print(json.dumps({
                        "event": "expiry-skip",
                        "project": repo,
                        **skip,
                    }, sort_keys=True), flush=True)
            for error in expiry_report.get("errors", []):
                print(f"seat refresh: {error}", file=sys.stderr, flush=True)
            expiry_status = bool(expiry_report.get("errors"))
        candidate_ids = set()
        scan_done = 0
        cursor = _load_awake_idle_scan_cursor(home, projects) if args.apply else None
        if cursor is not None:
            candidate_ids.update(cursor["candidate_ids"])
        scan_project_index = cursor["project_index"] if cursor is not None else 0
        resume_root = cursor.get("current_root") if cursor is not None else None
        resume_paths = cursor.get("remaining_paths") if cursor is not None else None
        scan_complete = bool(cursor and cursor["complete"])
        for index, project in enumerate(projects):
            if scan_complete:
                break
            if index < scan_project_index:
                continue
            if _stop_requested():
                if args.apply:
                    _save_awake_idle_scan_cursor(
                        home, projects, project_index=index, current_root=resume_root,
                        remaining_paths=resume_paths, candidate_ids=candidate_ids,
                        complete=False,
                    )
                _report_incomplete("stop requested during awake-idle scan", scan_done,
                                   max(1, len(projects) - index))
                return 1
            try:
                if index == scan_project_index and resume_root is not None and resume_paths is not None:
                    root = Path(resume_root)
                    registered_paths = [Path(value) for value in resume_paths]
                else:
                    root = Path(_git(
                        project.expanduser().resolve(), "rev-parse", "--show-toplevel",
                        deadline=deadline,
                    )).resolve()
                    registered_paths = list(pool._registered_worktree_paths(root, deadline=deadline))
                if args.apply:
                    _save_awake_idle_scan_cursor(
                        home, projects, project_index=index, current_root=str(root),
                        remaining_paths=[str(item) for item in registered_paths],
                        candidate_ids=candidate_ids, complete=False,
                    )
                for path_index, path in enumerate(registered_paths):
                    cleanup_progress.advance()
                    if _stop_requested():
                        remaining = [str(item) for item in registered_paths[path_index:]]
                        if args.apply:
                            _save_awake_idle_scan_cursor(
                                home, projects, project_index=index, current_root=str(root),
                                remaining_paths=remaining, candidate_ids=candidate_ids,
                                complete=False,
                            )
                        _report_incomplete("stop requested during awake-idle scan", scan_done,
                                           len(remaining) + len(projects) - index - 1)
                        return 1
                    if path.resolve(strict=False) == root.resolve(strict=False):
                        pass
                    elif not _is_claude_session_scratchpad(path):
                        candidate_ids.add(_seat_state_key(path, root))
                    scan_done += 1
                    progress.update(items_done=scan_done,
                                    items_left=len(registered_paths) - path_index - 1
                                    + len(projects) - index - 1)
                    if args.apply:
                        _save_awake_idle_scan_cursor(
                            home, projects, project_index=index, current_root=str(root),
                            remaining_paths=[str(item) for item in registered_paths[path_index + 1:]],
                            candidate_ids=candidate_ids, complete=False,
                        )
                if args.apply:
                    _save_awake_idle_scan_cursor(
                        home, projects, project_index=index + 1, current_root=None,
                        remaining_paths=None, candidate_ids=candidate_ids, complete=False,
                    )
                scan_project_index, resume_root, resume_paths = index + 1, None, None
            except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
                reason = _operation_error(exc, deadline)
                print(f"seat refresh: awake-idle scan failed for {project}: {reason}",
                      file=sys.stderr, flush=True)
                if args.apply:
                    _save_awake_idle_scan_cursor(
                        home, projects, project_index=index, current_root=resume_root,
                        remaining_paths=resume_paths, candidate_ids=candidate_ids,
                        complete=False,
                    )
                _report_incomplete(f"awake-idle scan failed for {project}", scan_done,
                                   len(projects) - index)
                return 1
        if args.apply and not scan_complete:
            try:
                _save_awake_idle_scan_cursor(
                    home, projects, project_index=len(projects),
                    current_root=None, remaining_paths=None,
                    candidate_ids=candidate_ids, complete=True,
                )
            except OSError as exc:
                _report_incomplete(f"awake-idle scan cursor save failed: {exc}", scan_done, 0)
                return 1
        state = {"seats": goalflight_awake.sweep_home_awake_ages(
            {seat_id: seat_id for seat_id in candidate_ids}, candidate_ids,
            namespace="seats", persist=False,
        )}
        state["surveyed_seats"] = set()
        state["busy_seats"] = set()
        status, completed = expiry_status or bool(selection_errors), []
        projects_done = 0
        for index, project in enumerate(projects):
            if _stop_requested():
                status = True
                break
            progress.update(items_done=projects_done, items_left=len(projects) - projects_done)
            root, counts, errors = _process(project, args, home, state, deadline, progress)
            for error in errors: print(f"seat refresh: {error}", file=sys.stderr, flush=True)
            if root is not None and args.apply: completed.append((root, counts))
            status |= bool(errors)
            projects_done += 1
            progress.update(items_done=projects_done, items_left=len(projects) - projects_done)
            if _stop_requested():
                status = True
                break
        if args.apply:
            busy_marker = time.monotonic_ns()
            finished_seat_keys = {
                key: f"{key}:busy:{busy_marker}" if key in state["busy_seats"] else key
                for key in state["surveyed_seats"]
            }
            try:
                goalflight_awake.sweep_home_awake_ages(
                    finished_seat_keys, candidate_ids, namespace="seats",
                )
                if not status:
                    _save_awake_idle_scan_cursor(
                        home, projects, project_index=0,
                        current_root=None, remaining_paths=None,
                        candidate_ids=set(), complete=False,
                    )
            except OSError as exc:
                print(f"seat refresh: awake-idle state save failed: {exc}", file=sys.stderr, flush=True)
                status = True
        if completed:
            for root, counts in completed: _census(home, root, counts)
        if status:
            reason = "stop requested" if _stop_requested() else "one or more seat checks failed"
            _report_incomplete(reason, projects_done, max(1, len(projects) - projects_done))
        return int(status)
    finally:
        if state_lock is not None:
            if state_lock_acquired:
                fcntl.flock(state_lock.fileno(), fcntl.LOCK_UN)
            state_lock.close()
        progress.close()
        if old_sigterm is not None:
            signal.signal(signal.SIGTERM, old_sigterm)
        STOP_REQUESTED = False


if __name__ == "__main__":
    raise SystemExit(main())
