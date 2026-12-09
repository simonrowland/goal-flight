#!/usr/bin/env python3
"""Retire clean, idle writer seats while retaining a plain HEAD ref."""
from __future__ import annotations

import argparse, csv, datetime as dt, fcntl, hashlib, json, os, sys, tempfile, time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import goalflight_awake, goalflight_ledger, goalflight_reap_dispatch_homes as reap, goalflight_seat_dedupe, goalflight_worktree_gc as gc, goalflight_worktree_pool as pool

IDLE_HOURS = 24.0; MAX_WALK_DIRS = 50000; PRIVATE_FILE_LIMIT = 50 * 1024 * 1024; ZERO_COUNTS = {"seats_total": 0, "seats_free": 0, "seats_held": 0, "private_bytes": None, "private_bytes_sampled": 0}
_RESUME_QUEUE_UNSET = object()


class _SeatBecameHeld(pool.WorktreePathLockBusy):
    """The seat was claimed after survey and before its retirement action."""


def _git(root: Path, *args: str, deadline: float, input_text: str | None = None,
         env: dict[str, str] | None = None) -> str:
    return pool._git(root, *args, deadline=deadline, input_text=input_text, env=env)


def _budget(error: object, deadline: float) -> str:
    text = str(error); return "skipped: time budget" if time.monotonic() >= deadline or "deadline expired" in text.lower() else text


def _skip(path: Path, reason: str) -> None:
    event = {"event": "skip", "path": str(path), "reason": reason}
    if reason != "skipped: time budget": event["lock"] = "busy/unknown"
    print(json.dumps(event), flush=True)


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
    if error is gc._PoolActionLockReason.BECAME_HELD_BEFORE_ACTION:
        raise _SeatBecameHeld(str(error))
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
        if time.monotonic() >= deadline: raise TimeoutError("time budget")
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
        if time.monotonic() >= deadline: raise TimeoutError("time budget")
        visited += 1
        if visited > MAX_WALK_DIRS: raise OSError("docs-private scan limit exceeded")
        here = Path(current)
        for name in dirs:
            if (here / name).is_symlink(): raise OSError("docs-private contains a symlink directory")
        for name in files:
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
            if time.monotonic() >= deadline: raise TimeoutError("time budget")
            block = stream.read(1024 * 1024)
            if not block: break
            digest.update(block)
    return digest.hexdigest()


def _clean(path: Path, deadline: float) -> tuple[bool, dict]:
    changed, ignored, nested = _status(path, deadline); tokens = [value for value in changed.split("\0") if value]
    flags = pool._git_nul(path, "ls-files", "-v", "-z", env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"}, deadline=deadline)
    index_flags = {"skip_worktree": [], "assume_unchanged": []}
    for record in flags.split("\0"):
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
    if time.monotonic() >= deadline: return False, "skipped: time budget"
    if cwd is not None and pool._process_cwd_under_seat(cwd, path) is True:
        return False, "live process cwd"
    branch_result = pool._git_proc(path, "symbolic-ref", "--short", "HEAD", deadline=deadline)
    branch = branch_result.stdout.strip() if branch_result and branch_result.returncode == 0 else ""
    for row in index.records:
        named = gc._record_cwd_matches(row, str(path), ledger_index=index) or gc._pathless_record_names_worktree(row, str(path), branch)
        if named and gc._identity_live(row) is True:
            return False, f"dispatch {row.get('dispatch_id') or 'unknown'} is live"
    if time.monotonic() >= deadline: return False, "skipped: time budget"
    return True, ""


def _resume_blocked(path: Path, ids: set[str], index, pending=_RESUME_QUEUE_UNSET) -> tuple[bool, str]:
    if pending is _RESUME_QUEUE_UNSET: pending = reap._pending_codex_home_resume_ids()
    if pending is None: return True, "resume queue unreadable"
    by_id = {str(row.get("dispatch_id")): row for row in index.records if row.get("dispatch_id")}
    related = set(ids)
    for dispatch_id in ids:
        chain = reap._resume_chain_ids(dispatch_id, by_id)
        if chain is not None: related.update(chain)
    return (True, "dispatch or lineage is pending resume") if pending & related else (False, "")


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
    blocked, reason = _resume_blocked(path, ids, index, pending_resume_ids)
    if blocked: return False, reason, metadata, {}, ""
    if reap._cleanup_hold_reason(path, ids, match_path_name=True): return False, "cleanup hold", metadata, {}, ""
    clean, details = _clean(path, deadline)
    head = _git(path, "rev-parse", "HEAD^{commit}", deadline=deadline)
    reason = "" if clean else f"dirty: {json.dumps(details, sort_keys=True)}"
    return clean, reason, metadata, details, head


def _survey(root: Path, common: Path, deadline: float, state: dict, resumable_ok: bool,
            *, dry_run: bool) -> tuple[list[dict], dict]:
    paths = [path for path in pool._registered_worktree_paths(root, deadline=deadline)
             if not _is_claude_session_scratchpad(path)]
    seats = state.setdefault("seats", {})
    scanned = {_seat_state_key(path, root) for path in paths if path.resolve(strict=False) != root.resolve(strict=False)}
    prefix = f"seat-refresh\0{root}\0"
    for key in list(seats):
        if key.startswith(prefix) and key not in scanned: seats.pop(key, None)
    index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
    cwd = pool._native_process_cwd_snapshot(timeout_s=pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S, deadline=deadline)
    pending_resume_ids = reap._pending_codex_home_resume_ids()
    items, total, free, private, sampled = [], 0, 0, 0, 0
    for path in paths:
        if path.resolve(strict=False) == root.resolve(strict=False): continue
        state_key = _seat_state_key(path, root)
        if time.monotonic() >= deadline:
            seats.pop(state_key, None)
            _skip(path, "skipped: time budget")
            raise TimeoutError("time budget")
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
            reason = _budget(why, deadline)
            if reason == "skipped: time budget":
                _skip(path, reason)
                continue
            seats.pop(state_key, None)
            _record_survey(state, state_key, free=False)
            _skip(path, reason)
            continue
        total += 1
        item = {"path": path, "kind": "writer", "free": False, "oldest": time.time(), "idle": None}
        if sys.platform == "darwin":
            try:
                item["private_bytes"] = goalflight_seat_dedupe._private_bytes(path); private += item["private_bytes"]; sampled += 1
            except OSError:
                item["private_bytes"] = None
        locks = None
        try:
            locks = _locks(root, path, common, deadline, dry_run=dry_run)
            ok, reason, metadata, details, head = _verify(
                root, path, locks, index, resumable_ok=resumable_ok, deadline=deadline,
                cwd_snapshot=cwd, fresh_cwd=False, pending_resume_ids=pending_resume_ids,
            )
            if not ok: reason = _budget(reason, deadline)
            item.update(free=ok, reason=reason, metadata=metadata, details=details, head=head)
            if ok:
                item["idle"], item["oldest"] = _activity(path, root, state, deadline)
                free += 1
            else: seats.pop(state_key, None)
        except (OSError, ValueError, TimeoutError, pool.WorktreeSeatError) as exc: item["reason"] = _budget(exc, deadline)
        finally:
            _release(locks)
        if not item["free"]: seats.pop(state_key, None)
        if item.get("reason") != "skipped: time budget":
            _record_survey(state, state_key, free=bool(item["free"]))
        items.append(item)
        holder = ",".join(value.get("_holder_state", "unknown") if isinstance(value, dict) else "malformed" for value in item.get("metadata", [])) or "unknown"
        event = {"event": "survey", "project": str(root), "path": str(path), "holder": holder,
                 "free": item["free"], "idle_seconds": item.get("idle"), "reason": item.get("reason", "")}
        if event["reason"] != "skipped: time budget": event["lock"] = "free" if item["free"] else "busy/unknown"
        print(json.dumps(event, sort_keys=True), flush=True)
    if time.monotonic() >= deadline:
        raise TimeoutError("time budget")
    return items, {"seats_total": total, "seats_free": free, "seats_held": total - free,
                   "private_bytes": private if sys.platform == "darwin" else None,
                   "private_bytes_sampled": sampled}


def _marker(path: Path) -> Path:
    marker = pool._worktree_seat_unusable_path(path)
    fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        stream.write("seat refresh retirement in progress\n"); stream.flush(); os.fsync(stream.fileno())
    pool._fsync_directory(marker.parent); return marker


def _process(project: Path, args, home: Path, state: dict,
             deadline: float) -> tuple[Path | None, dict, list[str]]:
    try:
        root = Path(_git(project.expanduser().resolve(), "rev-parse", "--show-toplevel", deadline=deadline)).resolve()
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        return None, {}, [_budget(exc, deadline)]
    try:
        common = pool._git_common_dir(root, deadline=deadline)
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
        return root, ZERO_COUNTS | {"retired": 0}, [_budget(exc, deadline)]
    if args.apply:
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("time budget")
            base = pool.default_seat_base(root, timeout=remaining)
            if time.monotonic() >= deadline:
                raise TimeoutError("time budget")
            prepared = pool._cow_prepare_outside_locks(root, base, deadline=deadline)
            if prepared[1]: print(f"seat refresh: template preparation warning for {root}: {prepared[1]}", file=sys.stderr, flush=True)
        except (OSError, pool.WorktreeSeatError) as exc:
            return root, ZERO_COUNTS | {"retired": 0}, [_budget(exc, deadline)]
    try: items, counts = _survey(root, common, deadline, state, args.resumable_ok, dry_run=not args.apply)
    except (OSError, TimeoutError, pool.WorktreeSeatError) as exc: return root, ZERO_COUNTS | {"retired": 0}, [_budget(exc, deadline)]
    errors = []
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
                reason = _budget(exc, deadline)
                print(json.dumps({"event": "loose-skip", "path": str(item["path"]), "reason": reason}, sort_keys=True), flush=True)
                if reason == "skipped: time budget":
                    errors.append(f"{item['path']}: {reason}")
                    break
    free = sorted((item for item in items if item["kind"] == "writer" and item["free"]), key=lambda item: (item["oldest"], str(item["path"])))
    excess = max(0, len(free) - args.warm)
    cap_paths = {str(item["path"]) for item in free[:excess]}
    if not args.apply:
        for number, item in enumerate(free):
            cap = number < excess
            idle = item.get("idle") is not None and item["idle"] >= args.idle_hours * 3600
            if number < excess and (cap or idle):
                print(json.dumps({"event": "would-retire", "path": str(item["path"]), "reason": "warm-cap" if cap else "awake-idle"}, sort_keys=True), flush=True)
        return root, {**counts, "retired": 0}, []
    retired = 0
    remaining_free = len(free)
    for item in sorted(items, key=lambda row: (row.get("oldest", float("inf")), str(row["path"]))):
        path = item["path"]
        if item["kind"] != "writer": continue
        if time.monotonic() >= deadline:
            _skip(path, "skipped: time budget")
            errors.append(f"{path}: skipped: time budget")
            break
        if item.get("reason", "").startswith("dirty:"):
            try:
                index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
                _dirty_row(home, root, path, item.get("metadata", []), index, item["details"], deadline)
            except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
                errors.append(f"{path}: dirty report failed: {_budget(exc, deadline)}")
        if not item["free"]: continue
        cap = str(path) in cap_paths
        idle = item.get("idle") is not None and item["idle"] >= args.idle_hours * 3600
        if remaining_free <= args.warm or (not cap and not idle): continue
        locks = marker = None
        seat_removed = False
        try:
            locks = _locks(root, path, common, deadline, dry_run=False, acting=True)
            index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
            ok, reason, metadata, details, head = _verify(
                root, path, locks, index, resumable_ok=args.resumable_ok, deadline=deadline
            )
            if not ok:
                reason = _budget(reason, deadline)
                if reason.startswith("dirty:"): _dirty_row(home, root, path, metadata, index, details, deadline)
                remaining_free -= 1
                state.setdefault("seats", {}).pop(_seat_state_key(path, root), None)
                _record_survey(state, _seat_state_key(path, root), free=False)
                _skip(path, reason)
                continue
            ref, pinned = _pin(root, path, deadline)
            if pinned != head: raise OSError("HEAD changed while pinning")
            unmerged = _unmerged(path, deadline)
            index = gc.ledger_index_for_dir(goalflight_ledger.runs_dir(create=False), deadline=deadline)
            ok, reason, metadata, details, final_head = _verify(
                root, path, locks, index, resumable_ok=args.resumable_ok, deadline=deadline
            )
            if not ok or final_head != pinned:
                reason = _budget(reason, deadline)
                if reason.startswith("dirty:"): _dirty_row(home, root, path, metadata, index, details, deadline)
                if not ok: remaining_free -= 1
                state.setdefault("seats", {}).pop(_seat_state_key(path, root), None)
                _record_survey(state, _seat_state_key(path, root), free=False)
                _skip(path, reason or "HEAD changed after pin")
                continue
            marker = _marker(path)
            if unmerged: _append_ledger(home, [_label(path, metadata, index), str(root), path.name, ref, "0", str(unmerged), "unmerged commits"])
            pool._retire_seat_worktree(root, path, occupancy_lock=locks[1], deadline=deadline, registry_root=common)
            seat_removed = True
            retired += 1
            remaining_free -= 1
            state.setdefault("seats", {}).pop(_seat_state_key(path, root), None)
            _record_survey(state, _seat_state_key(path, root), free=False)
            marker.unlink(missing_ok=True); pool._fsync_directory(marker.parent)
            print(json.dumps({"event": "retired", "project": str(root), "path": str(path), "ref": ref, "reason": "warm-cap" if cap else "awake-idle"}, sort_keys=True), flush=True)
        except _SeatBecameHeld as exc:
            remaining_free -= 1
            state.setdefault("seats", {}).pop(_seat_state_key(path, root), None)
            _record_survey(state, _seat_state_key(path, root), free=False)
            _skip(path, str(exc))
        except (OSError, TimeoutError, ValueError, pool.WorktreeSeatError) as exc:
            reason = _budget(exc, deadline)
            if not seat_removed: remaining_free -= 1
            if reason != "skipped: time budget":
                errors.append(f"{path}: {reason}")
            _skip(path, reason)
        finally: _release(locks)
    return root, {**counts, "retired": retired}, errors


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
            same_sample = key != "private_bytes" or (counts.get("private_bytes_sampled") == counts.get("seats_total") and old.get("private_bytes_sampled") == old.get("seats_total"))
            before, after = old.get(key), counts.get(key)
            if same_sample and isinstance(before, int) and isinstance(after, int) and (after > before * 1.2 if before else after > 0): warnings.append(f"{key} grew from {before} to {after} (>20% over 7 days)")
    home.mkdir(parents=True, exist_ok=True)
    rows = [{"type": "census", "timestamp": now.isoformat(), "project_root": str(root), **counts}]
    rows.extend({"type": "warning", "timestamp": now.isoformat(), "project_root": str(root), "warning": text} for text in warnings)
    with path.open("a", encoding="utf-8") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        stream.writelines(json.dumps(row, sort_keys=True) + "\n" for row in rows); stream.flush(); os.fsync(stream.fileno())


def _report_budget_stop(reason: str, projects_not_reached: list[Path] = ()) -> None:
    message = f"run time budget exhausted {reason}"
    if projects_not_reached:
        message += f"; projects not reached: {', '.join(map(str, projects_not_reached))}"
    print(f"seat refresh: {message}", file=sys.stderr, flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", action="append", default=[], type=Path)
    parser.add_argument("--budget-seconds", type=float, default=900.0)
    parser.add_argument("--idle-hours", type=float, default=IDLE_HOURS)
    parser.add_argument("--warm", type=int, default=4)
    parser.add_argument("--resumable-ok", action="store_true")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if args.budget_seconds <= 0 or args.idle_hours < 0 or args.warm < 0: parser.error("budget must be positive; idle hours and warm must be non-negative")
    deadline = time.monotonic() + args.budget_seconds
    home = Path(os.environ.get("GOALFLIGHT_CODEX_STATE_DIR", "~/.goal-flight")).expanduser()
    projects = args.project_root or [Path.cwd()]
    state_lock = None
    state_lock_acquired = False
    try:
        if args.apply:
            home.mkdir(parents=True, exist_ok=True)
            state_lock = (home / "seat-refresh-activity.lock").open("a+")
            while True:
                if time.monotonic() >= deadline:
                    _report_budget_stop("waiting for activity lock", projects)
                    return 1
                try:
                    fcntl.flock(state_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    state_lock_acquired = True
                    break
                except BlockingIOError:
                    time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
        candidate_ids = set()
        scan_errors = []
        scan_budget_exhausted = False
        scan_unreached: list[Path] = []
        scan_stop_reason = "during awake-idle scan"
        for index, project in enumerate(projects):
            if time.monotonic() >= deadline:
                scan_budget_exhausted = True
                scan_unreached = projects[index:]
                break
            try:
                root = Path(_git(
                    project.expanduser().resolve(), "rev-parse", "--show-toplevel",
                    deadline=deadline,
                )).resolve()
                for path in pool._registered_worktree_paths(root, deadline=deadline):
                    if time.monotonic() >= deadline:
                        scan_budget_exhausted = True
                        scan_unreached = projects[index + 1:]
                        scan_stop_reason = f"during awake-idle scan of {project}"
                        break
                    if path.resolve(strict=False) == root.resolve(strict=False):
                        continue
                    if not _is_claude_session_scratchpad(path):
                        candidate_ids.add(_seat_state_key(path, root))
            except (OSError, TimeoutError, pool.WorktreeSeatError) as exc:
                reason = _budget(exc, deadline)
                if reason == "skipped: time budget":
                    scan_budget_exhausted = True
                    scan_unreached = projects[index + 1:]
                    scan_stop_reason = f"during awake-idle scan of {project}"
                else:
                    scan_errors.append(f"{project}: awake-idle scan failed: {reason}")
            if scan_budget_exhausted:
                break
        if time.monotonic() >= deadline and not scan_budget_exhausted:
            scan_budget_exhausted = True
            scan_stop_reason = "during awake-idle scan"
        for error in scan_errors:
            print(f"seat refresh: {error}", file=sys.stderr, flush=True)
        if scan_budget_exhausted:
            _report_budget_stop(scan_stop_reason, scan_unreached)
            return 1
        state = {"seats": goalflight_awake.sweep_home_awake_ages(
            {seat_id: seat_id for seat_id in candidate_ids}, candidate_ids,
            namespace="seats", persist=False,
        )}
        state["surveyed_seats"] = set()
        state["busy_seats"] = set()
        status, completed = bool(scan_errors), []
        if time.monotonic() >= deadline:
            _report_budget_stop("before project processing", projects)
            return 1
        for index, project in enumerate(projects):
            if time.monotonic() >= deadline:
                _report_budget_stop("before project processing", projects[index:])
                status = True
                break
            root, counts, errors = _process(project, args, home, state, deadline)
            for error in errors: print(f"seat refresh: {error}", file=sys.stderr, flush=True)
            if root is not None and args.apply and time.monotonic() < deadline: completed.append((root, counts))
            status |= bool(errors)
            if time.monotonic() >= deadline:
                status = True
                _report_budget_stop(
                    f"while processing {project}", projects[index + 1:],
                )
                break
        if args.apply:
            busy_marker = time.monotonic_ns()
            finished_seat_keys = {
                key: f"{key}:busy:{busy_marker}" if key in state["busy_seats"] else key
                for key in state["surveyed_seats"]
            }
            goalflight_awake.sweep_home_awake_ages(
                finished_seat_keys, candidate_ids, namespace="seats",
            )
        if completed:
            for root, counts in completed: _census(home, root, counts)
        return int(status)
    finally:
        if state_lock is not None:
            if state_lock_acquired:
                fcntl.flock(state_lock.fileno(), fcntl.LOCK_UN)
            state_lock.close()


if __name__ == "__main__":
    raise SystemExit(main())
