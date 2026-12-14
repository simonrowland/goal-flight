#!/usr/bin/env python3
"""Dispatch --worktree acquires a pooled seat; exhaustion refuses; fd is inherited."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("worktree seat leases require POSIX fcntl locks")

import contextlib
import ctypes
import datetime as dt
import errno
import fcntl
import io
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
DISPATCH = ROOT / "scripts" / "goalflight_dispatch.py"
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import goalflight_dispatch  # noqa: E402
import goalflight_capacity  # noqa: E402
import goalflight_compat  # noqa: E402
import goalflight_ledger  # noqa: E402
import goalflight_journal  # noqa: E402
import goalflight_worktree_holder_diagnostic  # noqa: E402
import goalflight_worktree_gc  # noqa: E402
import goalflight_worktree_pool  # noqa: E402
import goalflight_seat_dedupe  # noqa: E402
from test_worktree_seat_pool import (
    _AdvancingDeadlineClock,
    _rewrite_seat_holder_as_dead,
    finish_seat_holder,
    record_finished_holder,
)


@pytest.fixture(autouse=True)
def no_live_open_handle_census(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )


def test_skipped_seat_diagnostics_keep_full_status_and_bound_printed_list(
    capsys: pytest.CaptureFixture[str],
) -> None:
    rows = [(f"s-{index}", "identity_unknown[src=journal]") for index in range(1, 15)]
    error = goalflight_worktree_pool.WorktreeSeatUnavailable(
        "busy", skipped_slots=rows
    )
    args = SimpleNamespace()

    goalflight_dispatch._emit_skipped_worktree_seat_failure(error, args)

    printed = json.loads(capsys.readouterr().err)
    assert len(printed["skipped_worktree_seats"]) == 12
    assert printed["more"] == 2
    assert len(args._skipped_worktree_seats) == 14
    warning = goalflight_dispatch._skipped_worktree_seat_warning(
        args._skipped_worktree_seats
    )
    assert "... 2 more" in warning
    assert "s-13=" not in warning


@pytest.fixture(autouse=True)
def pool_ledger_matches_child(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(tmp_path / "dispatch"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journal"))
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"git {' '.join(args)} failed: {result.stderr or result.stdout}"
        )
    return result.stdout.strip()


def _make_repo(root: Path) -> Path:
    repo = root / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "goalflight-test@example.invalid")
    _git(repo, "config", "user.name", "Goal Flight Test")
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "-m", "base")
    return repo


def _make_expiry_seat(repo: Path, name: str = "s-1") -> Path:
    seat = repo / "worktrees" / name
    _git(repo, "worktree", "add", "--detach", str(seat), "HEAD")
    return seat


def _set_expiry_seat_activity(repo: Path, seat: Path, mtime: float) -> None:
    admin = repo / ".git" / "worktrees" / seat.name
    for path in (
        seat,
        admin,
        admin / "index",
        admin / "HEAD",
        admin / "logs" / "HEAD",
    ):
        if path.exists():
            os.utime(path, (mtime, mtime))


def test_expired_dirty_pool_seat_is_pinned_and_removed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        goalflight_worktree_pool, "configured_worktree_seats", lambda: 1,
    )
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "expiry-test")
    seat = lease.path
    lease.release()
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    occupancy_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
    common = goalflight_worktree_pool._git_common_dir(repo)
    lock_key = goalflight_worktree_pool._lock_registry_key(lock_path)

    _git(repo, "-C", str(seat), "update-index", "--assume-unchanged", "tracked.txt")
    (seat / "tracked.txt").write_text("assume-unchanged edit\n", encoding="utf-8")
    (seat / "untracked.txt").write_text("untracked payload\n", encoding="utf-8")
    index_lock = Path(_git(
        seat,
        "rev-parse",
        "--path-format=absolute",
        "--git-path",
        "index.lock",
    ))
    index_lock.write_text("stale index lock\n", encoding="utf-8")
    (repo / ".git" / "info" / "exclude").write_text("*.ignored\n", encoding="utf-8")
    ignored = seat / "payload.ignored"
    ignored.write_bytes(b"ignored payload")
    ignored_directory = seat / "nested.ignored"
    ignored_directory.mkdir()
    ignored_nested_file = ignored_directory / "payload.bin"
    ignored_nested_file.write_bytes(b"nested ignored payload")
    now = time.time()
    _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: [],
    )

    with goalflight_worktree_pool.try_acquire_worktree_path_lock(seat, "expiry-holder"):
        result = goalflight_worktree_pool.retire_expired_pool_seats(
            [repo], apply=True, now=now,
        )

    repository = result["repositories"][0]
    retired = repository["retired_seats"][0]
    assert retired["action"] == "retired"
    assert retired["pin"]["dirty"] is True
    assert retired["ignored_bytes"] == (
        len(b"ignored payload") + len(b"nested ignored payload")
    )
    assert not seat.exists()
    assert _git(repo, "show", f"{retired['pin']['ref']}:tracked.txt") == "assume-unchanged edit"
    assert _git(repo, "show", f"{retired['pin']['ref']}:untracked.txt") == "untracked payload"
    assert not lock_path.exists()
    assert lock_key not in goalflight_worktree_pool._read_lock_registry(common)["locks"]
    assert goalflight_worktree_pool._lock_registry_key(occupancy_path) not in goalflight_worktree_pool._read_lock_registry(common)["locks"]
    replacement = goalflight_worktree_pool.acquire_worktree_seat(repo, "expiry-reuse")
    try:
        assert replacement.path == seat
    finally:
        replacement.release()


def test_expiry_pin_preserves_staged_and_later_worktree_edits(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "staged-expiry")
    seat = lease.path
    lease.release()
    (seat / "tracked.txt").write_text("staged version\n", encoding="utf-8")
    _git(seat, "add", "tracked.txt")
    (seat / "tracked.txt").write_text("worktree version\n", encoding="utf-8")
    (repo / ".git" / "info" / "exclude").write_text("*.ignored\n", encoding="utf-8")
    ignored = seat / "force-added.ignored"
    ignored.write_text("staged ignored version\n", encoding="utf-8")
    _git(seat, "add", "-f", ignored.name)
    ignored.write_text("worktree ignored version\n", encoding="utf-8")
    now = time.time()
    _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: [])

    result = goalflight_worktree_pool.retire_expired_pool_seats([repo], apply=True, now=now)

    retired = result["repositories"][0]["retired_seats"][0]
    ref = retired["pin"]["ref"]
    assert _git(repo, "show", f"{ref}:tracked.txt") == "worktree version"
    assert _git(repo, "show", f"{ref}^2:tracked.txt") == "staged version"
    assert _git(repo, "show", f"{ref}:{ignored.name}") == "worktree ignored version"
    assert _git(repo, "show", f"{ref}^2:{ignored.name}") == "staged ignored version"


def test_expired_seats_get_fresh_cwd_scans_and_scan_failure_is_per_seat(
    tmp_path: Path, monkeypatch,
) -> None:
    repo = _make_repo(tmp_path)
    leases = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"expiry-cwd-{index}")
        for index in range(2)
    ]
    seats = [lease.path for lease in leases]
    for lease in leases:
        lease.release()
    now = time.time()
    for seat in seats:
        _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    snapshots = iter([None, []])
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: next(snapshots),
    )

    result = goalflight_worktree_pool.retire_expired_pool_seats([repo], apply=True, now=now)

    repository = result["repositories"][0]
    assert repository["skips"] == [{
        "seat": seats[0].name,
        "reason": "libproc cwd census unavailable",
    }]
    assert [row["seat"] for row in repository["retired_seats"]] == [seats[1].name]
    assert seats[0].is_dir()
    assert not seats[1].exists()


def test_expired_seats_use_a_fresh_cwd_scan_before_each_removal(
    tmp_path: Path, monkeypatch,
) -> None:
    repo = _make_repo(tmp_path)
    leases = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"expiry-live-{index}")
        for index in range(2)
    ]
    seats = [lease.path for lease in leases]
    for lease in leases:
        lease.release()
    now = time.time()
    for seat in seats:
        _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    snapshots = iter([[], [(321, str(seats[1] / "child"))]])
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: next(snapshots),
    )

    result = goalflight_worktree_pool.retire_expired_pool_seats([repo], apply=True, now=now)

    repository = result["repositories"][0]
    assert [row["seat"] for row in repository["retired_seats"]] == [seats[0].name]
    assert repository["skips"] == [{
        "seat": seats[1].name,
        "reason": "live cwd",
        "pids": [321],
    }]
    assert not seats[0].exists()
    assert seats[1].is_dir()


def test_expiry_uses_all_processes_for_the_cwd_census(monkeypatch) -> None:
    class Function:
        def __init__(self, callback):
            self.callback = callback

        def __call__(self, *args):
            return self.callback(*args)

    calls = {"listall": 0}

    def list_all_pids(buffer, size):
        calls["listall"] += 1
        if buffer is None:
            return 1
        ctypes.cast(buffer, ctypes.POINTER(ctypes.c_int))[0] = 4242
        return 1

    class FakeLibproc:
        proc_listpids = Function(lambda *_args: pytest.fail("uid-scoped list used"))
        proc_listallpids = Function(list_all_pids)
        proc_pidinfo = Function(lambda *_args: 0)

    monkeypatch.setattr(goalflight_worktree_pool.sys, "platform", "darwin")
    monkeypatch.setattr(goalflight_worktree_pool.ctypes, "CDLL", lambda *_args, **_kwargs: FakeLibproc())

    assert goalflight_worktree_pool._native_process_cwd_snapshot(
        timeout_s=2,
        tolerate_unreadable=True,
        all_pids=True,
    ) == []
    assert calls["listall"] == 2


def test_expiry_uses_the_admin_directory_from_the_git_pointer(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    seat = _make_expiry_seat(repo)
    admin = repo / ".git" / "worktrees" / seat.name
    actual_admin = admin.with_name("different-admin-name")
    admin.rename(actual_admin)
    (seat / ".git").write_text(f"gitdir: {actual_admin}\n", encoding="utf-8")
    (actual_admin / "gitdir").write_text(f"{seat / '.git'}\n", encoding="utf-8")
    now = time.time()
    for path in (seat, actual_admin, actual_admin / "index", actual_admin / "HEAD", actual_admin / "logs" / "HEAD"):
        if path.exists():
            os.utime(path, (now, now))
    os.utime(seat, (now - 8 * 60 * 60, now - 8 * 60 * 60))
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: [])

    result = goalflight_worktree_pool.retire_expired_pool_seats([repo], apply=False, now=now)

    assert result["repositories"][0]["summary"]["young"] == 1
    assert result["repositories"][0]["retired_seats"] == []


def test_young_pool_seat_is_kept_without_cwd_scan(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    seat = _make_expiry_seat(repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: pytest.fail("young seats do not need a cwd scan"),
    )

    result = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], apply=True, now=time.time(),
    )

    assert result["repositories"][0]["summary"]["young"] == 1
    assert seat.is_dir()


def test_expiry_defaults_to_six_hours_and_caps_idle_hours_override(
    tmp_path: Path, monkeypatch,
) -> None:
    repo = _make_repo(tmp_path)
    seat = _make_expiry_seat(repo)
    now = time.time()
    _set_expiry_seat_activity(repo, seat, now - 3 * 60 * 60)
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: [])

    default = goalflight_worktree_pool.retire_expired_pool_seats([repo], now=now)
    override = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], now=now, idle_hours=2,
    )

    assert default["hours"] == 6
    assert default["repositories"][0]["summary"]["young"] == 1
    assert override["hours"] == 2
    assert override["repositories"][0]["retired_seats"][0]["action"] == "would-retire"

    _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    capped = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], now=now, idle_hours=24,
    )
    assert capped["hours"] == 6
    assert capped["repositories"][0]["retired_seats"][0]["action"] == "would-retire"


def test_expired_pool_seat_with_live_cwd_is_skipped(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    seat = _make_expiry_seat(repo)
    now = time.time()
    _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    admin = repo / ".git" / "worktrees" / seat.name
    activity_paths = (seat, admin, admin / "index", admin / "HEAD", admin / "logs" / "HEAD")
    before = {path: path.stat().st_mtime_ns for path in activity_paths}
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: [(321, str(seat / "subdir"))],
    )

    result = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], apply=True, now=now,
    )

    repository = result["repositories"][0]
    assert repository["skips"] == [{"seat": seat.name, "reason": "live cwd", "pids": [321]}]
    assert seat.is_dir()
    assert _git(repo, "for-each-ref", "refs/keep/seat-retired/")
    assert {path: path.stat().st_mtime_ns for path in activity_paths} == before


def test_expired_pool_seat_with_pin_failure_is_kept(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    seat = _make_expiry_seat(repo)
    now = time.time()
    _set_expiry_seat_activity(repo, seat, now - 8 * 60 * 60)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_pin_seat_for_expiry",
        lambda *_args, **_kwargs: (None, "update-ref failed: injected"),
    )

    result = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], apply=True, now=now,
    )

    repository = result["repositories"][0]
    assert repository["skips"] == [{
        "seat": seat.name,
        "reason": "update-ref failed: injected",
    }]
    assert seat.is_dir()


def test_hollow_pool_seat_is_reported_and_left_untouched(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    seat = repo / "worktrees" / "s-1"
    seat.mkdir(parents=True)
    payload = seat / "payload.txt"
    payload.write_text("keep me\n", encoding="utf-8")

    result = goalflight_worktree_pool.retire_expired_pool_seats(
        [repo], apply=True, now=time.time(),
    )

    repository = result["repositories"][0]
    assert repository["summary"]["not_git"] == 1
    assert repository["skips"] == [{"seat": seat.name, "reason": "no .git file"}]
    assert payload.read_text(encoding="utf-8") == "keep me\n"


def _write_seat_refresh_pin(
    repo: Path, seat: Path, dispatch_id: str
) -> tuple[str, str, str]:
    head = _git(seat, "rev-parse", "HEAD^{commit}")
    _git(seat, "add", "-A")
    tree = _git(seat, "write-tree")
    pin_commit = _git(
        repo,
        "commit-tree",
        tree,
        "-p",
        head,
        "-m",
        f"seat refresh for {dispatch_id}",
    )
    ref = f"refs/keep/seat-refresh/{seat.name}-{time.time_ns()}"
    _git(repo, "update-ref", ref, pin_commit)
    return head, tree, ref


def _resume_args(parent_id: str, child_id: str, repo: Path, seat: Path):
    return SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id=child_id,
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )


def _seat_payload_stash(seat: Path, owner: str) -> Path:
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    matches = list(stash_parent.glob(f"{seat.name}-{owner}-*"))
    assert len(matches) == 1, matches
    return matches[0]


def _interrupt_read_only_worktree_add(
    repo: Path, base: str, *, remove_lock: bool = True
) -> tuple[Path, Path, Path]:
    goalflight_ledger.runs_dir()
    checkout, _ = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    seed = goalflight_worktree_pool._try_acquire_worktree_path_lock(
        checkout, "read-only-lock-seed", shared=True
    )
    seed.release()
    admin_dir = Path(_git(checkout, "rev-parse", "--absolute-git-dir"))
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(checkout)
    assert lock_path == admin_dir / goalflight_worktree_pool.OCCUPANCY_LOCK_NAME
    assert goalflight_worktree_pool._registered_lock_identity(
        lock_path,
        registry_root=goalflight_worktree_pool._git_common_dir(repo),
    ) is not None

    _git(repo, "worktree", "lock", "--reason", "initializing", str(checkout))
    (admin_dir / "index.lock").touch()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "read-only-interrupted-initializer",
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(checkout),
            "worktree_id": checkout.name,
            "worktree_path": str(checkout),
            "worktree_head": _git(checkout, "rev-parse", "HEAD"),
        }
    )
    if remove_lock:
        lock_path.unlink()
    return checkout, admin_dir, lock_path


def _mark_test_seat_lock_identity_dead(lock_file) -> None:
    metadata = goalflight_worktree_pool._lock_metadata(lock_file)
    if not isinstance(metadata.get("dispatch_id"), str):
        return
    metadata.update(pid=2147483647, start_token="exited-test-worker")
    lock_file.seek(0)
    lock_file.truncate()
    json.dump(metadata, lock_file, sort_keys=True)
    lock_file.write("\n")
    lock_file.flush()


def _rewrite_test_seat_lock_identity_dead(repo: Path, seat_name: str) -> None:
    """Stamp a synthetic dead owner without releasing the fixture's flock."""
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat_name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        _mark_test_seat_lock_identity_dead(lock_file)


def _write_terminal_seat_record(
    dispatch_id: str,
    repo: Path,
    seat: Path,
    *,
    parent_dispatch_id: str | None = None,
) -> None:
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "state": "complete",
        "terminal_state": "complete",
        "worker_pid": 2147483647,
        "worker_identity": {
            "pid": 2147483647,
            "start_token": "exited-test-worker",
        },
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
        "worktree_head": _git(seat, "rev-parse", "HEAD"),
    }
    if parent_dispatch_id:
        record["parent_dispatch_id"] = parent_dispatch_id
    goalflight_ledger.write_record(record)
    _rewrite_test_seat_lock_identity_dead(
        repo, seat.name
    )


def _write_terminal_read_only_path_record(repo: Path, path: Path) -> None:
    goalflight_ledger.runs_dir(create=True)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": f"terminal-read-only-{path.name}",
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(path),
            "worktree_id": path.name,
            "worktree_path": str(path),
        }
    )


def _write_seat_holder_record(
    dispatch_id: str,
    repo: Path,
    lease,
    *,
    state: str,
    live: bool = False,
    ended_at: str | None = None,
    **extra,
) -> None:
    pid = os.getpid() if live else 2147483647
    identity = (
        goalflight_ledger.process_identity(pid)
        if live
        else {"pid": pid, "start_token": "exited-test-worker"}
    )
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "state": state,
        "terminal_state": goalflight_ledger.terminal_state_for(state),
        "worker_pid": pid,
        "worker_identity": identity,
        "project_root": str(repo),
        "worker_cwd": str(lease.path),
        "worktree_id": lease.path.name,
        "worktree_path": str(lease.path),
        "worktree_branch": _git(lease.path, "rev-parse", "--abbrev-ref", "HEAD"),
        "worktree_head": _git(lease.path, "rev-parse", "HEAD"),
        **extra,
    }
    if ended_at:
        record["ended_at"] = ended_at
    goalflight_ledger.write_record(record)
    reclaimed_dispatch_id = extra.get("worktree_reclaimed_dispatch_id")
    if reclaimed_dispatch_id and (
        extra.get("worktree_keep_ref") or extra.get("worktree_quarantine_ref")
    ):
        reclaimed = goalflight_ledger.read_record(str(reclaimed_dispatch_id))
        if isinstance(reclaimed, dict) and not goalflight_ledger.record_is_unreadable(
            reclaimed
        ):
            if extra.get("worktree_keep_ref"):
                reclaimed["worktree_keep_ref"] = extra["worktree_keep_ref"]
            if extra.get("worktree_quarantine_ref"):
                reclaimed["worktree_quarantine_ref"] = extra[
                    "worktree_quarantine_ref"
                ]
            goalflight_ledger.write_record(reclaimed)
    if not live:
        if lease._lock_file is not None:
            _mark_test_seat_lock_identity_dead(lease._lock_file)
        else:
            _rewrite_test_seat_lock_identity_dead(repo, lease.path.name)


def test_resume_child_inherits_parent_recovery_refs_for_its_own_row(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "inherit-recovery-parent"
    head = _git(repo, "rev-parse", "HEAD")
    keep_ref = f"refs/keep/seat-retire/{parent_id}-saved"
    quarantine_ref = f"refs/heads/goalflight/quarantine/s-1-{parent_id}-saved"
    tree = _git(repo, "rev-parse", f"{head}^{{tree}}")
    quarantine_commit = _git(
        repo, "commit-tree", tree, "-p", head, "-m", "saved dirty state"
    )
    _git(repo, "update-ref", keep_ref, head)
    _git(repo, "update-ref", quarantine_ref, quarantine_commit)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worktree_branch": f"worktree/{parent_id}",
            "worktree_head": head,
            "worktree_keep_ref": keep_ref,
            "worktree_quarantine_ref": quarantine_ref,
        }
    )
    child_id = "inherit-recovery-child"
    child = goalflight_dispatch._build_launch_parser().parse_args(
        [
            "--agent",
            "codex",
            "--dispatch-id",
            child_id,
            "--parent-dispatch-id",
            parent_id,
            "--prompt",
            "resume child",
        ]
    )
    child.project_root = str(repo)

    goalflight_dispatch._inherit_resume_recovery_refs(child)

    goalflight_dispatch._record_ledger(
        child,
        project_root=repo,
        prompt_path=None,
        status_json=tmp_path / f"{child_id}.status.json",
        tail=tmp_path / f"{child_id}.tail",
        lease_id=None,
        worker_pid=None,
        state="waiting_capacity",
    )

    assert child._worktree_keep_ref == keep_ref
    assert child._worktree_quarantine_ref == quarantine_ref
    child_record = goalflight_ledger.read_record(child_id)
    assert child_record is not None
    assert child_record["worktree_keep_ref"] == keep_ref
    assert child_record["worktree_quarantine_ref"] == quarantine_ref


def test_reclaim_records_recovery_refs_on_the_reclaimed_dispatch_row(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "reclaim-ref-owner"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "tracked.txt").write_text("tracked work\n", encoding="utf-8")
    (seat / "untracked.txt").write_text("preserve me\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "reclaim-ref-writer",
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    assert reclaimer.keep_ref and reclaimer.quarantine_branch
    args = SimpleNamespace(
        dispatch_id="reclaim-ref-writer",
        from_queue=False,
        parent_dispatch_id=None,
    )
    try:
        goalflight_dispatch._record_dispatch_worktree(args, reclaimer)
        reclaimed = goalflight_ledger.read_record(parent_id)
        assert reclaimed is not None
        assert reclaimed["worktree_keep_ref"] == reclaimer.keep_ref
        assert reclaimed["worktree_quarantine_ref"] == reclaimer.quarantine_branch
        assert goalflight_dispatch._resume_recovery_refs_for_parent(
            repo, parent_id
        ) == [reclaimer.keep_ref, f"refs/heads/{reclaimer.quarantine_branch}"]
        assert "untracked.txt" not in _git(
            repo, "ls-tree", "-r", "--name-only", reclaimer.quarantine_branch
        ).splitlines()
        stash = _seat_payload_stash(seat, parent_id)
        assert (stash / "payload" / "untracked.txt").read_text(
            encoding="utf-8"
        ) == "preserve me\n"
    finally:
        reclaimer.release()


def _write_terminal_unknown_status(
    dispatch_id: str,
    repo: Path,
    seat: Path,
    *,
    lock_holder: str | None = None,
) -> None:
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    status = {
        "schema": "goalflight.status.v1",
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "worker_pid": os.getpid(),
        "worker_identity": identity,
        "expected_worker_identity": identity,
        "worker_alive": False,
        "watcher_pid": os.getpid(),
        "detached": True,
        "pgid": os.getpgrp(),
        "worker_identity_reason": "identity probe unavailable",
        "pgroup_cpu_pct": 0.0,
        "tail_path": str(seat / "tail"),
        "terminal_marker": "!COMPLETE",
        "state": "complete",
        "updated_at": int(time.time()),
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
        "worktree_head": _git(seat, "rev-parse", "HEAD"),
    }
    if lock_holder is not None:
        status["lock_holder"] = lock_holder
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(status, sort_keys=True) + "\n", encoding="utf-8"
    )


@pytest.fixture
def isolated_pool_state(tmp_path, monkeypatch):
    paths = {
        "GOALFLIGHT_STATE_DIR": "state",
        "GOALFLIGHT_DISPATCH_DIR": "dispatch",
        "GOALFLIGHT_JOURNAL_DIR": "journal",
        "GOALFLIGHT_PIDFILE_DIR": "pidfiles",
        "GOAL_FLIGHT_PIDFILE_DIR": "pidfiles",
        "GOALFLIGHT_TASK_STORE": "task-store",
        "GOALFLIGHT_TASK_STORE_DIR": "task-store",
        "GOALFLIGHT_MESSAGES_DIR": "messages",
        "GOALFLIGHT_WAKE_LEDGER": "wake-ledger",
        "GOALFLIGHT_WAKE_LEDGER_DIR": "wake-ledger",
    }
    for variable, directory in paths.items():
        monkeypatch.setenv(variable, str(tmp_path / directory))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    return tmp_path


def _make_journal_only_seat(
    tmp_path: Path,
    dispatch_id: str,
    *,
    journal_state: str,
    lock_pid: int | None,
    lock_start_token: object,
    dirty: bool = False,
    terminal_state: str = "complete",
) -> tuple[Path, Path, dict]:
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    if dirty:
        (seat / "journal-holder-untracked.txt").write_text(
            "preserve through quarantine\n", encoding="utf-8"
        )
    lease.release()

    lock_path = goalflight_worktree_pool._seat_lock_root(repo) / f"{seat.name}.lock"
    lock_metadata = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_metadata.update(
        {
            "pid": lock_pid,
            "start_token": lock_start_token,
            "controller_label": "test-controller",
        }
    )
    lock_path.write_text(
        json.dumps(lock_metadata, sort_keys=True) + "\n", encoding="utf-8"
    )

    if journal_state == "unreadable":
        journal_path = goalflight_journal.resolve_journal_path(repo)
        journal_path.parent.mkdir(parents=True, exist_ok=True)
        journal_path.write_bytes(b"not a sqlite journal\n")
    else:
        authority = goalflight_journal.open_or_create_journal(repo)
        attempt = authority.prepare_attempt(dispatch_id).value
        if journal_state in {
            goalflight_journal.ATTEMPT_STARTING,
            goalflight_journal.ATTEMPT_RUNNING,
        }:
            starting = authority.start_attempt(
                attempt.attempt_id, attempt.launch_token
            ).value
            if journal_state == goalflight_journal.ATTEMPT_RUNNING:
                assert authority.mark_attempt_running(
                    starting.attempt_id,
                    starting.launch_token,
                    launch_epoch=starting.launch_epoch,
                    worker_instance={
                        "pid": lock_pid,
                        "start_token": lock_start_token,
                    },
                ).committed
        elif journal_state == goalflight_journal.ATTEMPT_TERMINAL:
            assert authority.commit_terminal(
                attempt.attempt_id, terminal_state=terminal_state
            ).committed
        else:
            assert journal_state == goalflight_journal.ATTEMPT_PREPARED

    assert goalflight_ledger.read_record(dispatch_id) is None
    status_path = tmp_path / "dispatch" / f"{dispatch_id}.status.json"
    assert not status_path.exists()
    return repo, seat, lock_metadata


def test_journal_terminal_unknown_identity_retains_without_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "journal-terminal-dead"
    repo, seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )

    journal_path = goalflight_journal.resolve_journal_path(repo)
    files_before_probe = {path.name for path in journal_path.parent.iterdir()}
    description = goalflight_worktree_pool._holder_description(
        seat.name, metadata, project_root=repo
    )
    assert {path.name for path in journal_path.parent.iterdir()} == files_before_probe
    assert "journal=TERMINAL" in description
    assert "lock_pid=absent_or_reused" in description
    census_calls: list[Path] = []

    def fail_census(*, timeout_s: float):
        census_calls.append(seat)
        raise AssertionError("unknown journal identity must retain without census")

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", fail_census)
    assert not goalflight_worktree_pool._holder_is_terminal(
        dispatch_id, project_root=repo, lock_metadata=metadata
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
    assert any(
        name == seat.name and reason.startswith("identity_unknown[")
        for name, reason in caught.value.skipped_slots
    )
    skip_reason = next(
        reason for name, reason in caught.value.skipped_slots if name == seat.name
    )
    assert "src=journal lock=False journal=TERMINAL" in skip_reason
    assert "worker=probe_unknown dead=False rec=False flock=free" in skip_reason
    assert census_calls == []
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{dispatch_id}"


@pytest.mark.parametrize("lock_holder", ("native", "wrapper", None))
def test_terminal_unknown_identity_is_not_terminal_for_any_lock_holder(
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
) -> None:
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_holder_record",
        lambda *_args, **_kwargs: (
            {"state": "complete", "lock_holder": lock_holder},
            None,
        ),
    )

    assert not goalflight_worktree_pool._holder_is_terminal("terminal-unknown")


def test_terminal_prelaunch_proof_normalizes_absent_worker_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = {
        "state": "failed",
        "prelaunch_failure": True,
        "spawn_state": "none",
    }
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_holder_record",
        lambda *_args, **_kwargs: (record, None),
    )

    assert not goalflight_worktree_pool._holder_is_terminal("raw-unknown-prelaunch")
    assert goalflight_worktree_pool._holder_effective_liveness(record, None) is False
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_holder_record",
        lambda *_args, **_kwargs: (
            record,
            goalflight_worktree_pool._holder_effective_liveness(record, None),
        ),
    )
    assert goalflight_worktree_pool._holder_is_terminal("proven-no-launch")


@pytest.mark.parametrize("holder_source", ("ledger", "journal"))
def test_live_lock_metadata_retains_when_branch_owner_is_dead(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    holder_source: str,
) -> None:
    repo = _make_repo(tmp_path)
    branch_owner_id = "dead-branch-owner"
    live_holder_id = f"live-lock-holder-{holder_source}"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, branch_owner_id)
    seat = lease.path
    lease.release()
    _write_terminal_seat_record(branch_owner_id, repo, seat)
    marker = seat / "preserve-live-lock-holder.txt"
    marker.write_text("live holder owns this checkout\n", encoding="utf-8")

    if holder_source == "ledger":
        _write_seat_holder_record(
            live_holder_id,
            repo,
            lease,
            state="running",
            live=True,
            worker_cwd=str(repo),
        )
    else:
        journal_path = goalflight_journal.resolve_journal_path(repo)
        journal_path.parent.mkdir(parents=True, exist_ok=True)
        journal_path.write_bytes(b"unreadable journal\n")

    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        goalflight_worktree_pool._write_occupant(
            lock_file, seat_name=seat.name, dispatch_id=live_holder_id
        )
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [],
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "live-lock-reclaimer")

    assert marker.read_text(encoding="utf-8") == "live holder owns this checkout\n"
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{branch_owner_id}"
    )
    assert _lock_dispatch_id(lock_path) == live_holder_id


def test_native_dead_holder_requires_clear_cwd_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    holder_id = "native-dead-census-holder"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = lease.path
    _write_seat_holder_record(
        holder_id,
        repo,
        lease,
        state="complete",
        lock_holder="native",
    )
    marker = seat / "preserve-native-census-holder.txt"
    marker.write_text("seat cwd remains occupied\n", encoding="utf-8")
    lease.release()
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [(os.getpid(), str(seat))],
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "native-census-reclaimer")

    assert marker.read_text(encoding="utf-8") == "seat cwd remains occupied\n"
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{holder_id}"


def test_running_prelaunch_row_does_not_bypass_holder_validation(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    branch_owner_id = "prelaunch-branch-owner"
    child_id = "running-prelaunch-child"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, branch_owner_id)
    seat = lease.path
    lease.release()
    _write_terminal_seat_record(branch_owner_id, repo, seat)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "project_root": str(repo),
            "parent_dispatch_id": branch_owner_id,
            "state": "running",
            "terminal_state": "unknown",
            "prelaunch_failure": True,
            "worker_pid": None,
            "worker_identity": None,
            "worker_cwd": None,
            "worktree_path": str(seat),
        }
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [],
    )
    assert goalflight_worktree_pool._attribute_prelaunch_seat_holder(
        seat, child_id, project_root=repo
    ) == child_id
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        goalflight_worktree_pool._write_occupant(
            lock_file, seat_name=seat.name, dispatch_id=child_id
        )
        _mark_test_seat_lock_identity_dead(lock_file)
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    marker = seat / "preserve-running-prelaunch-row.txt"
    marker.write_text("do not reset an active row\n", encoding="utf-8")

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "prelaunch-reclaimer")

    assert marker.read_text(encoding="utf-8") == "do not reset an active row\n"
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{branch_owner_id}"
    )


def test_journal_terminal_live_lock_identity_keeps_seat_held(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    dispatch_id = "journal-terminal-live"
    repo, seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=identity["start_token"],
    )

    description = goalflight_worktree_pool._holder_description(
        seat.name, metadata, project_root=repo
    )
    assert "journal=TERMINAL" in description
    assert "lock_pid=live" in description
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


@pytest.mark.parametrize(
    ("lock_pid", "lock_start_token"),
    ((None, "missing-pid"), (os.getpid(), None), (os.getpid(), 7)),
)
def test_journal_terminal_unknown_lock_identity_keeps_seat_held(
    tmp_path: Path,
    isolated_pool_state: Path,
    lock_pid: int | None,
    lock_start_token: object,
) -> None:
    dispatch_id = "journal-unknown-identity"
    repo, _seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=lock_pid,
        lock_start_token=lock_start_token,
    )

    assert "lock_pid=unknown" in goalflight_worktree_pool._holder_description(
        "s-1", metadata, project_root=repo
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


def test_journal_terminal_reused_pid_with_different_start_token_retains_seat(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-reused-pid"
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    stale_token = f"{identity['start_token']}:older-generation"
    assert goalflight_worktree_pool.goalflight_compat.process_identity_matches(
        os.getpid(), stale_token
    ) is False
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=stale_token,
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
    assert any(
        name == seat.name and reason.startswith("identity_unknown[")
        for name, reason in caught.value.skipped_slots
    )
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{dispatch_id}"


def test_journal_terminal_unknown_identity_probe_keeps_seat_held(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    repo, _seat, metadata = _make_journal_only_seat(
        tmp_path,
        "journal-identity-probe-unknown",
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=identity["start_token"],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: None,
    )

    assert "lock_pid=unknown" in goalflight_worktree_pool._holder_description(
        "s-1", metadata, project_root=repo
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


def test_journal_terminal_unknown_identity_without_lifetime_holder_is_retained(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    dispatch_id = "journal-terminal-unknown-lock-lifetime"
    repo, seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=identity["start_token"],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: None,
    )

    record, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=repo,
        lock_metadata=metadata,
    )
    assert record["_holder_source"] == "journal"
    assert record["journal_state"] == goalflight_journal.ATTEMPT_TERMINAL
    assert record["_lock_identity_live"] is None
    assert live is None
    assert goalflight_ledger.read_record(dispatch_id) is None
    assert not (tmp_path / "dispatch" / f"{dispatch_id}.status.json").exists()

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


@pytest.mark.parametrize("lock_holder", ("native", "wrapper", None))
def test_unknown_status_lock_holder_is_retained_without_cwd_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"status-holder-{lock_holder}"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    holder.release()

    _write_terminal_unknown_status(
        dispatch_id, repo, seat, lock_holder=lock_holder
    )
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: None,
    )
    census_calls = []

    def empty_census(**_kwargs):
        census_calls.append(True)
        return []

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", empty_census)

    record, live = goalflight_worktree_pool._holder_record(dispatch_id)
    assert record.get("lock_holder") == lock_holder
    assert live is None
    assert goalflight_ledger.read_record(dispatch_id) is None
    assert not goalflight_worktree_pool._holder_is_terminal(dispatch_id)

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"status-{lock_holder or 'missing'}-reclaimer"
        )
    assert census_calls == []
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


@pytest.mark.parametrize("engine_in_seat", (True, False))
def test_proven_dead_wrapper_worker_requires_cwd_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    engine_in_seat: bool,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"dead-wrapper-engine-{engine_in_seat}"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    holder.release()
    _write_terminal_unknown_status(dispatch_id, repo, seat, lock_holder="wrapper")
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []
    native_census_calls = []

    def census(**_kwargs):
        census_calls.append(True)
        return [(424242, str(seat))] if engine_in_seat else []

    def native_census(**_kwargs):
        native_census_calls.append(True)
        return [(424242, str(seat))] if engine_in_seat else []

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", native_census)
    if engine_in_seat:
        monkeypatch.setattr(goalflight_worktree_pool, "_cwd_pid_liveness", lambda _pid: True)
        monkeypatch.setattr(
            goalflight_worktree_pool.os,
            "getpgid",
            lambda _pid: os.getpgrp(),
        )
    record, live = goalflight_worktree_pool._holder_record(dispatch_id)
    assert record["lock_holder"] == "wrapper"
    assert live is False

    if engine_in_seat:
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, f"dead-wrapper-reclaimer-{engine_in_seat}"
            )
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{dispatch_id}"
        )
    else:
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"dead-wrapper-reclaimer-{engine_in_seat}"
        )
        try:
            assert replacement.path == seat
            assert replacement.reclaimed_dispatch_id == dispatch_id
        finally:
            replacement.release()
    assert census_calls == [True]
    assert native_census_calls == ([] if engine_in_seat else [True])


def test_allocator_reset_refuses_proven_dead_nonterminal_holder(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    repo = _make_repo(tmp_path)
    dispatch_id = "dead-nonterminal-reset-holder"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    _write_seat_holder_record(dispatch_id, repo, holder, state="running")
    marker = seat / "preserve-crashed-worker.txt"
    marker.write_text("keep this checkout\n", encoding="utf-8")
    holder.release()
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: census_calls.append(True) or [],
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as retained:
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "reset-after-dead-nonterminal",
            occupy_path=seat,
            reset=True,
        )

    assert retained.value.reason == "state_not_terminal"
    assert census_calls == []
    assert marker.read_text(encoding="utf-8") == "keep this checkout\n"
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


@pytest.mark.parametrize(
    "failed_evidence",
    [
        {"lock_identity_live": True},
        {"lock_identity_live": None},
        {"lock_dispatch_id": "other-dispatch"},
        {"journal_dispatch_id": None},
        {"journal_state": "RUNNING"},
        {"journal_state": "unreadable"},
        {"worker_identity_live": True},
        {"worker_identity_live": None},
        {"lock_label": "other-controller"},
    ],
)
def test_proven_dead_owner_requires_each_evidence_conjunct(
    failed_evidence: dict,
) -> None:
    evidence = {
        "dispatch_id": "dead-owner",
        "lock_dispatch_id": "dead-owner",
        "journal_dispatch_id": "dead-owner",
        "lock_identity_live": False,
        "journal_state": goalflight_worktree_pool.goalflight_journal.ATTEMPT_TERMINAL,
        "worker_identity_live": False,
        "lock_label": None,
        "journal_label": "controller",
    }
    evidence.update(failed_evidence)

    assert not goalflight_worktree_pool.proven_dead_owner(**evidence)


def test_proven_dead_owner_accepts_null_lock_label() -> None:
    assert goalflight_worktree_pool.proven_dead_owner(
        dispatch_id="dead-owner",
        lock_dispatch_id="dead-owner",
        journal_dispatch_id="dead-owner",
        lock_identity_live=False,
        journal_state=goalflight_worktree_pool.goalflight_journal.ATTEMPT_ABANDONED,
        worker_identity_live=False,
        lock_label=None,
        journal_label="controller",
    )
def test_proven_dead_native_holder_with_occupied_cwd_is_retained(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = "dead-native-occupied-cwd"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    holder.release()
    _write_terminal_unknown_status(dispatch_id, repo, seat, lock_holder="native")
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []

    def occupied_census(**_kwargs):
        census_calls.append(True)
        return [(os.getpid(), str(seat))]

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", occupied_census
    )

    record, live = goalflight_worktree_pool._holder_record(dispatch_id)
    assert record.get("lock_holder") == "native"
    assert live is False
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "native-cwd-reclaimer")
    assert census_calls == [True]
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


def test_live_lock_identity_retains_dead_branch_owner_after_clear_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    branch_owner = "dead-branch-owner"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, branch_owner)
    seat = holder.path
    holder.release()
    _write_seat_holder_record(
        branch_owner,
        repo,
        holder,
        state="complete",
        lock_holder="native",
    )

    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    lock_path = goalflight_worktree_pool._seat_lock_root(repo) / f"{seat.name}.lock"
    metadata = json.loads(lock_path.read_text(encoding="utf-8"))
    metadata.update(
        {
            "dispatch_id": "live-lock-holder",
            "pid": os.getpid(),
            "start_token": identity["start_token"],
        }
    )
    lock_path.write_text(
        json.dumps(metadata, sort_keys=True) + "\n", encoding="utf-8"
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "case-f-reclaimer")
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{branch_owner}"
    )


@pytest.mark.parametrize("lock_holder", (None, "wrapper"))
@pytest.mark.parametrize("cwd_kind", ("seat", "subdirectory"))
def test_legacy_unknown_holder_with_live_seat_cwd_is_retained_without_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
    cwd_kind: str,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"legacy-{lock_holder or 'missing'}-{cwd_kind}"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    holder.release()
    _write_terminal_unknown_status(dispatch_id, repo, seat, lock_holder=lock_holder)
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: None,
    )

    if cwd_kind == "seat":
        process_cwd = seat
    elif cwd_kind == "subdirectory":
        process_cwd = seat / "nested"
        process_cwd.mkdir()
    census_calls = []

    def live_census(**_kwargs):
        census_calls.append(True)
        return [(os.getpid(), str(process_cwd))]

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        live_census,
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"legacy-{lock_holder or 'missing'}-reclaimer"
        )
    assert census_calls == []
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


@pytest.mark.parametrize("failure", ("timeout", "error", "partial"))
def test_dead_legacy_holder_is_retained_when_cwd_census_is_unknown(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"legacy-census-{failure}"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = holder.path
    holder.release()
    _write_terminal_unknown_status(dispatch_id, repo, seat, lock_holder="wrapper")
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []
    lsof_commands = []

    def lsof(**kwargs):
        census_calls.append(True)
        lsof_commands.append(kwargs["args"])
        if failure == "timeout":
            raise subprocess.TimeoutExpired(kwargs["args"], kwargs["timeout"])
        if failure == "error":
            raise OSError("lsof unavailable")
        return subprocess.CompletedProcess(
            kwargs["args"],
            0,
            stdout=f"p{os.getpid()}\nfcwd\nn{seat}",
            stderr="",
        )

    original_run = goalflight_worktree_pool.goalflight_subprocess.run_with_deadline

    def run_with_lsof(args, **kwargs):
        if args and args[0] == "lsof":
            return lsof(args=args, **kwargs)
        return original_run(args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_subprocess,
        "run_with_deadline",
        run_with_lsof,
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"legacy-census-{failure}-reclaimer"
        )
    assert census_calls == [True, True]
    assert lsof_commands == [
        ["lsof", "-nP", "-d", "cwd", "-Fpfn"],
        ["lsof", "-nP", "-d", "cwd", "-Fpfn"],
    ]
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


def test_cwd_census_is_fresh_for_each_locked_proven_dead_candidate(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "2")
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "legacy-first")
    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "legacy-second")
    first_seat = first.path
    second_seat = second.path
    assert first_seat != second_seat
    first.release()
    second.release()
    _write_terminal_unknown_status("legacy-first", repo, first_seat)
    _write_terminal_unknown_status("legacy-second", repo, second_seat)
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []
    current_candidate = None
    original_validate = goalflight_worktree_pool._validate_holder

    def trace_validate(worktree_path, *args, **kwargs):
        nonlocal current_candidate
        if kwargs.get("process_cwd_census") is not None:
            current_candidate = worktree_path
        return original_validate(worktree_path, *args, **kwargs)

    def changing_census(**_kwargs):
        census_calls.append(current_candidate)
        if len(census_calls) == 1:
            return []
        return [(os.getpid(), str(current_candidate))]

    def refuse_first_reset(worktree_path, _prior_dispatch_id):
        if not census_calls or len(census_calls) == 1:
            raise goalflight_worktree_pool.WorktreeSeatResetRefused(
                "advance to the next candidate"
            )
        return None

    monkeypatch.setattr(goalflight_worktree_pool, "_validate_holder", trace_validate)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        changing_census,
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatResetRefused):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "legacy-sweep-reclaimer",
            before_reset=refuse_first_reset,
        )
    assert census_calls == [first_seat, second_seat]
    assert _git(first_seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        "worktree/legacy-first"
    )
    assert _git(second_seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        "worktree/legacy-second"
    )


def test_journal_prepared_holder_stays_held_with_state_description(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-prepared"
    repo, seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_PREPARED,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )

    description = goalflight_worktree_pool._holder_description(
        seat.name, metadata, project_root=repo
    )
    assert "state=PREPARED" in description
    assert "journal=PREPARED" in description
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


@pytest.mark.parametrize(
    "journal_state",
    (goalflight_journal.ATTEMPT_STARTING, goalflight_journal.ATTEMPT_RUNNING),
)
def test_journal_starting_or_running_holder_stays_held_even_with_dead_pid(
    tmp_path: Path, isolated_pool_state: Path, journal_state: str
) -> None:
    dispatch_id = f"journal-{journal_state.lower()}"
    repo, _seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=journal_state,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )

    assert f"journal={journal_state}" in goalflight_worktree_pool._holder_description(
        "s-1", metadata, project_root=repo
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


def test_preboot_running_journal_attempt_is_terminalized_and_seat_reused(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "journal-boot-orphan"
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
        dirty=True,
    )
    (seat / "tracked.txt").write_text("boot orphan edit\n", encoding="utf-8")
    authority = goalflight_journal.Journal(repo)
    assert authority.prepare_attempt(
        dispatch_id,
        owner_controller_label="test-controller",
        owner_session_nonce="test-session",
    ).committed
    branch = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    head = _git(seat, "rev-parse", "HEAD")
    attempt = authority.attempt_for_dispatch(dispatch_id)
    assert attempt is not None
    recorded = authority.update_attempt_resume_metadata(
        dispatch_id,
        {
            "agent": "grok",
            "engine": "grok",
            "account": "account-a",
            "effective_account": "account-a",
            "engine_session_id": "boot-recovery-session",
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
            "worktree_branch": branch,
            "worktree_head": head,
            "worktree_base": head,
        },
    )
    assert recorded.committed and recorded.value is True
    monkeypatch.setattr(
        goalflight_compat,
        "_current_boot_time",
        lambda: time.time() + 120,
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: False
    )

    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == [dispatch_id]
    holder, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=repo,
        lock_metadata=_metadata,
        allow_missing_worker_identity=True,
    )
    assert live is False, (holder, live)

    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "journal-boot-reclaimer"
    )
    assert goalflight_ledger.read_record(dispatch_id) is None

    args = SimpleNamespace(
        dispatch_id="journal-boot-reclaimer",
        project_root=str(repo),
        from_queue=False,
        parent_dispatch_id=None,
        _worktree_seat=None,
    )
    goalflight_dispatch._record_dispatch_worktree(args, lease)

    row = authority.read_all(
        "SELECT lifecycle_state, terminal_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_TERMINAL
    assert row["terminal_state"] == "boot_orphaned"
    assert lease.path == seat
    assert lease.reclaimed_dispatch_id == dispatch_id
    assert lease.keep_ref
    assert lease.quarantine_branch
    worker = json.loads(
        authority.read_all(
            "SELECT worker_instance_json FROM dispatch_attempts WHERE dispatch_id = ?",
            (dispatch_id,),
        )[0]["worker_instance_json"]
    )
    metadata = worker["resume_metadata"]
    assert metadata["worktree_keep_ref"] == lease.keep_ref
    assert metadata["worktree_quarantine_ref"] == lease.quarantine_branch
    reclaimed = goalflight_ledger.read_record(dispatch_id)
    assert reclaimed is not None
    assert reclaimed["worktree_keep_ref"] == lease.keep_ref
    assert reclaimed["worktree_quarantine_ref"] == lease.quarantine_branch
    refs = goalflight_dispatch._resume_recovery_refs_for_parent(repo, dispatch_id)
    assert lease.keep_ref in refs
    normalized_quarantine = f"refs/heads/{lease.quarantine_branch}"
    assert normalized_quarantine in refs
    journal_record = goalflight_dispatch._resume_record_from_journal_attempt(
        repo, dispatch_id
    )
    assert journal_record is not None
    assert goalflight_dispatch._resume_worktree_branch_spec(
        repo, dispatch_id, journal_record, recovery_refs=refs
    ) == (branch, head, lease.keep_ref, normalized_quarantine)
    assert "journal-holder-untracked.txt" not in _git(
        repo, "ls-tree", "-r", "--name-only", normalized_quarantine
    ).splitlines()
    stash = _seat_payload_stash(seat, dispatch_id)
    assert (stash / "payload" / "journal-holder-untracked.txt").read_text(
        encoding="utf-8"
    ) == "preserve through quarantine\n"
    lease.release()


@pytest.mark.parametrize("ledger_state", ("absent", "unreadable"))
def test_reclaim_without_recoverable_ledger_row_still_refuses(
    tmp_path: Path, isolated_pool_state: Path, ledger_state: str
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "reclaim-no-record-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "tracked.txt").write_text("tracked work\n", encoding="utf-8")
    (seat / "untracked.txt").write_text("preserve me\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "reclaim-no-record-writer",
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    ledger_path = goalflight_ledger.record_path(parent_id, create=False)
    if ledger_state == "absent":
        ledger_path.unlink()
    else:
        ledger_path.write_text("{unreadable\n", encoding="utf-8")
    args = SimpleNamespace(
        dispatch_id="reclaim-no-record-writer",
        project_root=str(repo),
        from_queue=False,
        parent_dispatch_id=None,
        _worktree_seat=None,
    )

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="its ledger row is unavailable",
        ):
            goalflight_dispatch._record_dispatch_worktree(args, reclaimer)
        assert reclaimer.keep_ref
        assert reclaimer.quarantine_branch
        stash = _seat_payload_stash(seat, parent_id)
        assert (stash / "payload" / "untracked.txt").read_text(
            encoding="utf-8"
        ) == "preserve me\n"
        if ledger_state == "absent":
            assert not goalflight_journal.resolve_journal_path(repo).exists()
            assert goalflight_ledger.read_record(parent_id) is None
        else:
            assert goalflight_ledger.record_is_unreadable(
                goalflight_ledger.read_record(parent_id)
            )
    finally:
        reclaimer.release()


def test_pid_only_preboot_attempt_terminalizes_when_pid_is_absent(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "pid-only-preboot-attempt"
    repo, _seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token=None,
    )
    journal_path = goalflight_journal.resolve_journal_path(repo)
    with sqlite3.connect(journal_path) as connection:
        row = connection.execute(
            "SELECT worker_instance_json FROM dispatch_attempts WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        worker = json.loads(row[0])
        worker.pop("machine_id", None)
        connection.execute(
            "UPDATE dispatch_attempts SET worker_instance_json = ? WHERE dispatch_id = ?",
            (json.dumps(worker), dispatch_id),
        )
    monkeypatch.setattr(
        goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        goalflight_journal.os,
        "kill",
        lambda _pid, _sig: (_ for _ in ()).throw(ProcessLookupError()),
    )

    terminalized = goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    )

    assert terminalized == [dispatch_id]
    row = goalflight_journal.Journal.open_reader(repo).read_all(
        "SELECT lifecycle_state, terminal_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_TERMINAL
    assert row["terminal_state"] == "boot_orphaned"


def test_resume_lineage_uses_journal_terminal_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    authority = goalflight_journal.open_or_create_journal(repo)

    def terminal_attempt(dispatch_id: str, *, parent_dispatch_id: str | None = None) -> None:
        prepared = authority.prepare_attempt(
            dispatch_id, engine="codex", effective_account="account-a"
        )
        assert prepared.committed and prepared.value is not None
        started = authority.start_attempt(
            prepared.value.attempt_id, prepared.value.launch_token
        )
        assert started.committed and started.value is not None
        assert authority.mark_attempt_running(
            started.value.attempt_id,
            started.value.launch_token,
            launch_epoch=started.value.launch_epoch,
            worker_instance={
                "pid": 2147483647,
                "start_token": "dead-test-generation",
            },
        ).committed
        assert authority.update_attempt_resume_metadata(
            dispatch_id,
            {
                "agent": "codex",
                "engine": "codex",
                "effective_account": "account-a",
                "parent_dispatch_id": parent_dispatch_id,
                "worktree_branch": f"worktree/{dispatch_id}",
            },
        ).committed
        assert authority.commit_terminal(
            started.value.attempt_id, terminal_state="complete"
        ).committed

    terminal_attempt("terminal-root")
    terminal_attempt("terminal-resume", parent_dispatch_id="terminal-root")

    assert goalflight_dispatch._resume_lineage_dispatch_ids(
        "terminal-resume", project_root=repo
    ) == ["terminal-resume", "terminal-root"]


def test_boot_orphan_requires_same_host_and_determinate_worker_probe(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "boot-orphan-host-probe"
    repo, _seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )
    monkeypatch.setattr(
        goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: False
    )
    actual_machine = goalflight_capacity.machine_id()
    monkeypatch.setattr(
        goalflight_capacity, "machine_id", lambda: f"different:{actual_machine}"
    )
    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == []
    row = goalflight_journal.Journal.open_reader(repo).read_all(
        "SELECT lifecycle_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_RUNNING

    monkeypatch.setattr(goalflight_capacity, "machine_id", lambda: actual_machine)
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: True
    )
    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == []
    row = goalflight_journal.Journal.open_reader(repo).read_all(
        "SELECT lifecycle_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_RUNNING

    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: None
    )
    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == []
    row = goalflight_journal.Journal.open_reader(repo).read_all(
        "SELECT lifecycle_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_RUNNING


def test_null_worker_instance_is_indeterminate_for_boot_orphan(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "boot-orphan-null-worker"
    repo, _seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )
    path = goalflight_journal.resolve_journal_path(repo)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE dispatch_attempts SET worker_instance_json = NULL WHERE dispatch_id = ?",
            (dispatch_id,),
        )
    monkeypatch.setattr(
        goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: False
    )

    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == []
    row = goalflight_journal.Journal.open_reader(repo).read_all(
        "SELECT lifecycle_state, terminal_state FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )[0]
    assert row["lifecycle_state"] == goalflight_journal.ATTEMPT_RUNNING
    assert row["terminal_state"] is None


def test_holder_diagnostic_does_not_terminalize_preboot_attempt(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dispatch_id = "diagnostic-preboot-running"
    repo, _seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )
    monkeypatch.setattr(
        goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: False
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
    )
    authority = goalflight_journal.Journal.open_reader(repo)
    before = authority.read_all(
        "SELECT lifecycle_state, terminal_state, terminal_transition_id, "
        "terminal_outcome_json FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )

    assert goalflight_worktree_holder_diagnostic.diagnose(repo) == 0

    after = authority.read_all(
        "SELECT lifecycle_state, terminal_state, terminal_transition_id, "
        "terminal_outcome_json FROM dispatch_attempts WHERE dispatch_id = ?",
        (dispatch_id,),
    )
    assert after == before
    assert json.loads(capsys.readouterr().out.splitlines()[0])["journal_state"] == (
        goalflight_journal.ATTEMPT_RUNNING
    )


def test_boot_orphan_unknown_probe_is_reported_as_retained(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "boot-orphan-unknown-probe"
    repo, seat, lock_metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_RUNNING,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )
    monkeypatch.setattr(
        goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: False
    )
    assert goalflight_worktree_pool.terminalize_boot_orphaned_holder(
        repo, dispatch_id
    ) == [dispatch_id]
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda _pid, _token: None
    )

    record, live = goalflight_worktree_pool._holder_record(
        dispatch_id,
        project_root=repo,
        lock_metadata=lock_metadata,
        allow_missing_worker_identity=True,
    )
    reason = goalflight_worktree_pool._holder_validation_reason(
        seat,
        record,
        live,
        process_cwd_census=lambda: [],
        allow_missing_worker_identity=True,
    )

    assert live is None
    assert reason == "boot_orphaned_identity_probe_unknown"


def test_journal_worker_dead_terminal_with_live_pid_stays_held(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-worker-dead-live"
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    repo, _seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=identity["start_token"],
        terminal_state="worker_dead",
    )

    assert "journal=TERMINAL" in goalflight_worktree_pool._holder_description(
        "s-1", metadata, project_root=repo
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


def test_unreadable_journal_holder_stays_held_with_description(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-unreadable"
    repo, seat, metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state="unreadable",
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )

    description = goalflight_worktree_pool._holder_description(
        seat.name, metadata, project_root=repo
    )
    assert "journal=unreadable" in description
    assert "lock_pid=absent_or_reused" in description
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")


def test_unreadable_journal_does_not_claim_terminal_reclaim_during_resume(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        "journal-unreadable-resume",
        journal_state="unreadable",
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatReclaimed) as caught:
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "journal-resume",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id="different-recorded-holder",
        )
    assert caught.value.terminal_reclaimed is False


def test_journal_terminal_dirty_seat_is_retained_without_quarantine(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-terminal-dirty"
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
        dirty=True,
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
    assert any(
        name == seat.name and reason.startswith("identity_unknown[")
        for name, reason in caught.value.skipped_slots
    )
    assert (seat / "journal-holder-untracked.txt").read_text(encoding="utf-8") == (
        "preserve through quarantine\n"
    )


def test_locked_journal_probe_is_bounded_and_keeps_seat_held(
    tmp_path: Path, isolated_pool_state: Path
) -> None:
    dispatch_id = "journal-locked"
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=2147483647,
        lock_start_token="dead-test-generation",
    )
    journal_path = goalflight_journal.resolve_journal_path(repo)
    code = (
        "import sqlite3, sys, time; "
        "db = sqlite3.connect(sys.argv[1], timeout=0, isolation_level=None); "
        "db.execute('PRAGMA journal_mode=DELETE'); "
        "db.execute('BEGIN EXCLUSIVE'); "
        "print('locked', flush=True); time.sleep(10)"
    )
    writer = subprocess.Popen(
        [sys.executable, "-c", code, str(journal_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert writer.stdout is not None
        assert writer.stdout.readline().strip() == "locked"
        started = time.monotonic()
        assert goalflight_worktree_pool._bounded_journal_attempt_state(
            repo, dispatch_id
        ) == "unreadable"
        assert time.monotonic() - started < 0.5

        started = time.monotonic()
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
            goalflight_worktree_pool.acquire_worktree_seat(repo, "journal-reclaimer")
        assert time.monotonic() - started < 1.0
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{dispatch_id}"
        )
    finally:
        writer.terminate()
        writer.communicate(timeout=3)


def test_resume_racing_reclaim_serializes_without_losing_seat_work(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatch_id = "journal-race-holder"
    identity = goalflight_ledger.process_identity(os.getpid())
    assert identity and identity.get("start_token")
    repo, seat, _metadata = _make_journal_only_seat(
        tmp_path,
        dispatch_id,
        journal_state=goalflight_journal.ATTEMPT_TERMINAL,
        lock_pid=os.getpid(),
        lock_start_token=f"{identity['start_token']}:older-generation",
        dirty=True,
    )
    (seat / "tracked.txt").write_text("racing tracked work\n", encoding="utf-8")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
        }
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [],
    )
    reclaim_holds_seat = threading.Event()
    resume_finished = threading.Event()
    results: dict[str, tuple[object | None, Exception | None]] = {}

    def hold_reclaim_until_resume() -> None:
        reclaim_holds_seat.set()
        assert resume_finished.wait(timeout=5)

    def resume() -> None:
        assert reclaim_holds_seat.wait(timeout=5)
        try:
            lease = goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "journal-racer-resume",
                occupy_path=seat,
                reset=False,
                expected_prior_dispatch_id=dispatch_id,
            )
            results["resume"] = (lease, None)
            lease.release_unlaunched()
        except Exception as exc:
            results["resume"] = (None, exc)
        finally:
            resume_finished.set()

    def reclaim() -> None:
        try:
            results["reclaimer"] = (
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo,
                    "journal-racer-reclaimer",
                    before_reset=lambda _path, _prior: hold_reclaim_until_resume(),
                ),
                None,
            )
        except Exception as exc:
            results["reclaimer"] = (None, exc)

    reclaim_worker = threading.Thread(target=reclaim)
    reclaim_worker.start()
    assert reclaim_holds_seat.wait(timeout=5)
    resume_worker = threading.Thread(target=resume)
    resume_worker.start()
    resume_worker.join(timeout=15)
    reclaim_worker.join(timeout=15)
    assert not resume_worker.is_alive()
    assert not reclaim_worker.is_alive()
    assert results["resume"][0] is None
    assert isinstance(results["resume"][1], goalflight_worktree_pool.WorktreeSeatError)
    lease = results["reclaimer"][0]
    assert lease is not None, repr(results["reclaimer"][1])
    try:
        assert lease.path == seat
        assert lease.quarantine_branch
        quarantine = f"refs/heads/{lease.quarantine_branch}"
        assert _git(repo, "show", f"{quarantine}:tracked.txt") == "racing tracked work"
        assert "journal-holder-untracked.txt" not in _git(
            repo, "ls-tree", "-r", "--name-only", quarantine
        ).splitlines()
        stash = _seat_payload_stash(seat, dispatch_id)
        assert (stash / "payload" / "journal-holder-untracked.txt").read_text(
            encoding="utf-8"
        ) == "preserve through quarantine\n"
    finally:
        lease.release()


def _write_grok_resume_source(
    account: str, seat: Path, session_id: str
) -> None:
    session = goalflight_dispatch._seat_session_dir(
        account, "grok", str(seat), session_id
    )
    assert session is not None
    session.mkdir(parents=True)
    (session / "summary.json").write_text("{}\n", encoding="utf-8")
    (session / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")


def _env(tmp: Path, *, seats: int) -> dict[str, str]:
    env = os.environ.copy()
    env["GOALFLIGHT_STATE_DIR"] = str(tmp / "state")
    env["GOALFLIGHT_DISPATCH_DIR"] = str(tmp / "dispatch")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
    env["GOALFLIGHT_WAKE_LEDGER"] = str(tmp / "wake-ledger")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
    env["GOALFLIGHT_TASK_STORE"] = str(tmp / "task-store")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
    env["GOALFLIGHT_CAPACITY_CONF"] = os.devnull
    env["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = str(seats)
    env["GOALFLIGHT_CAPACITY_WAIT_S"] = "0"
    env["GOALFLIGHT_WORKTREE_SEATS"] = str(seats)
    env["GOALFLIGHT_DISABLE_NUDGES"] = "1"
    # The Studio runner may export its own config; keep temporary dispatches
    # on their isolated spool instead of the shared remote-CI spool.
    env.pop("GOALFLIGHT_REMOTE_CI_CONFIG", None)
    env.pop("GOALFLIGHT_STEER_FILE", None)
    env.pop("GOALFLIGHT_WORKTREE_LOCK_FD", None)
    env.pop("GOALFLIGHT_OCCUPANCY_LOCK_FD", None)
    return env


def _launched_payload(stdout: str) -> dict:
    for prefix in ("DISPATCH-LAUNCHED ", "DISPATCH-START "):
        for line in stdout.splitlines():
            if line.startswith(prefix):
                return json.loads(line[len(prefix) :])
    return {}


def _dispatch_cmd(tmp: Path, repo: Path, dispatch_id: str, *worker: str) -> list[str]:
    return [
        sys.executable,
        str(DISPATCH),
        "--unregistered-forced",
        "--agent",
        "test-dispatch",
        "--dispatch-id",
        dispatch_id,
        "--launch-detached",
        "--poll-secs",
        "0.2",
        "--max-idle-secs",
        "20",
        "--tail",
        str(tmp / f"{dispatch_id}.tail"),
        "--status-json",
        str(tmp / f"{dispatch_id}.status.json"),
        "--",
        *worker,
    ]


def _start_flock_holder(
    tmp_path: Path,
    repo: Path,
    seat: Path,
    dispatch_id: str,
    *,
    occupancy: bool = False,
    record_ledger: bool = True,
) -> tuple[subprocess.Popen[str], Path, Path]:
    mode = "occupancy" if occupancy else "seat"
    ready = tmp_path / f"{dispatch_id}.ready"
    release = tmp_path / f"{dispatch_id}.release"
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    code = r"""
import fcntl, os, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import goalflight_compat, goalflight_ledger, goalflight_worktree_pool
scripts, repo, seat, dispatch_id, mode, lock_path, ready, release, record_ledger = sys.argv[1:]
repo, seat = Path(repo), Path(seat)
def publish_holder():
    pid = os.getpid()
    identity = goalflight_compat.process_start_identity(pid)
    goalflight_ledger.write_record({
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "state": "running",
        "project_root": str(repo),
        "worker_pid": pid,
        "worker_identity": identity,
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": goalflight_worktree_pool._git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
        "worktree_head": goalflight_worktree_pool._git(seat, "rev-parse", "HEAD"),
    })
if mode == "seat":
    with open(lock_path, "r+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        goalflight_worktree_pool._write_occupant(
            lock_file, seat_name=seat.name, dispatch_id=dispatch_id, controller_label=None
        )
        if record_ledger == "1":
            publish_holder()
        Path(ready).touch()
        while not Path(release).exists():
            time.sleep(0.01)
else:
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(seat, dispatch_id)
    try:
        if record_ledger == "1":
            publish_holder()
        Path(ready).touch()
        while not Path(release).exists():
            time.sleep(0.01)
    finally:
        lock.release()
"""
    proc = subprocess.Popen(
        [
            sys.executable,
            "-c",
            code,
            str(SCRIPTS),
            str(repo),
            str(seat),
            dispatch_id,
            mode,
            str(lock_path),
            str(ready),
            str(release),
            "1" if record_ledger else "0",
        ],
        cwd=str(repo),
        env=_env(tmp_path, seats=2),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if ready.exists():
            return proc, release, lock_path
        if proc.poll() is not None:
            _stdout, stderr = proc.communicate()
            raise AssertionError(f"flock holder exited early: {stderr}")
        time.sleep(0.01)
    release.touch()
    try:
        _stdout, stderr = proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        _stdout, stderr = proc.communicate()
    raise AssertionError(f"flock holder did not become ready: {stderr}")


def _start_allocation_flock_holder(
    tmp_path: Path, repo: Path
) -> tuple[subprocess.Popen[str], Path, Path]:
    ready = tmp_path / "allocation-lock.ready"
    release = tmp_path / "allocation-lock.release"
    lock_path = goalflight_worktree_pool._seat_lock_root(repo) / "allocation.lock"
    code = r"""
import fcntl, sys, time
from pathlib import Path
lock_path, ready, release = map(Path, sys.argv[1:])
with open(lock_path, "r+", encoding="utf-8") as lock_file:
    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    ready.touch()
    while not release.exists():
        time.sleep(0.01)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(lock_path), str(ready), str(release)],
        cwd=str(repo),
        env=_env(tmp_path, seats=2),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if ready.exists():
            return proc, release, lock_path
        if proc.poll() is not None:
            _stdout, stderr = proc.communicate()
            raise AssertionError(f"allocation flock holder exited early: {stderr}")
        time.sleep(0.01)
    release.touch()
    try:
        _stdout, stderr = proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        _stdout, stderr = proc.communicate()
    raise AssertionError(f"allocation flock holder did not become ready: {stderr}")


def _record_bind_probe_durations(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    durations: list[float] = []
    original = goalflight_dispatch._bind_dispatch_worktree

    def timed_bind(args):
        started = time.monotonic()
        try:
            return original(args)
        finally:
            durations.append(time.monotonic() - started)

    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", timed_bind)
    return durations


def _record_flock_operations(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    operations: list[int] = []
    original = goalflight_worktree_pool.fcntl.flock

    def recording_flock(fd: int, operation: int) -> None:
        if operation != goalflight_worktree_pool.fcntl.LOCK_UN:
            operations.append(operation)
            if not operation & goalflight_worktree_pool.fcntl.LOCK_NB:
                raise AssertionError(f"blocking flock operation: {operation!r}")
        return original(fd, operation)

    monkeypatch.setattr(goalflight_worktree_pool.fcntl, "flock", recording_flock)
    return operations


def _assert_nonblocking_flock_operations(operations: list[int]) -> None:
    assert operations, "expected at least one flock probe"
    assert all(operation & goalflight_worktree_pool.fcntl.LOCK_NB for operation in operations), (
        f"flock probes must be non-blocking: {operations!r}"
    )


def _assert_refusal_finishes_well_before_budget(elapsed: float, budget_s: float) -> None:
    # This allows loaded-box scheduling latency while catching waits near the lock budget.
    limit_s = min(budget_s * 0.25, 10.0)
    assert elapsed < limit_s, (
        f"refusal took {elapsed:.3f}s; expected under {limit_s:.3f}s "
        f"for a {budget_s:.3f}s wait budget"
    )


def test_admission_wall_bound_rejects_a_bind_that_waits_out_its_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "budget-holder")
    args = SimpleNamespace(
        project_root=str(repo),
        worktree="HEAD",
        dispatch_id="budget-waiter",
        cwd=None,
        skip_seat_reset=False,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=0.5,
    )
    try:
        started = time.monotonic()
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_dispatch._admit_dispatch_worktree(args)
        elapsed = time.monotonic() - started
        # The real admission path polls a held seat through its budget; the backstop must reject it.
        with pytest.raises(AssertionError, match="expected under"):
            _assert_refusal_finishes_well_before_budget(elapsed, args.capacity_wait_s)
    finally:
        holder.release()


def _record_path_probe_durations(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    durations: list[float] = []
    original = goalflight_worktree_pool.try_acquire_worktree_path_lock

    def timed_probe(*args, **kwargs):
        started = time.monotonic()
        try:
            return original(*args, **kwargs)
        finally:
            durations.append(time.monotonic() - started)

    monkeypatch.setattr(
        goalflight_worktree_pool, "try_acquire_worktree_path_lock", timed_probe
    )
    return durations


def _drive_dispatch_deadline(monkeypatch: pytest.MonkeyPatch) -> _AdvancingDeadlineClock:
    clock = _AdvancingDeadlineClock()
    monkeypatch.setattr(goalflight_dispatch, "time", clock)
    return clock


def _queue_retry_args(
    tmp_path: Path,
    repo: Path,
    seat: Path,
    holder_id: str,
    *,
    wait_s: float,
) -> tuple[SimpleNamespace, Path, bytes]:
    dispatch_id = "queue-retry"
    claim = tmp_path / "queue-retry.claimed"
    goalflight_dispatch._write_json_atomic(
        claim,
        {
            "dispatch_id": dispatch_id,
            "queue_launch_token": "queue-token",
            "worktree_path": str(seat),
            "worktree_seat": seat.name,
            "dispatch_argv": [
                "--agent",
                "test-dispatch",
                "--dispatch-id",
                dispatch_id,
                "--worktree",
                "HEAD",
                "--skip-seat-reset",
                "--cwd",
                str(seat),
            ],
        },
    )
    args = SimpleNamespace(
        agent="test-dispatch",
        worktree="HEAD",
        parent_dispatch_id=None,
        dispatch_id=dispatch_id,
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        from_queue=True,
        queue_claim_path=str(claim),
        queue_launch_token="queue-token",
        worktree_pin_holder=holder_id,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=wait_s,
    )
    return args, claim, claim.read_bytes()


def _set_pinned_test_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.delenv("GOALFLIGHT_WORKTREE_LOCK_FD", raising=False)
    monkeypatch.delenv("GOALFLIGHT_OCCUPANCY_LOCK_FD", raising=False)


def _assert_pinned_resume_refusal(
    args: SimpleNamespace,
    repo: Path,
    seat: Path,
    holder_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Keep the budget above one poll so a full-budget sleep cannot look like polling.
    args.capacity_wait_s = 0.12
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    lock_before = lock_path.read_bytes()
    branch_before = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    head_before = _git(seat, "rev-parse", "HEAD")
    clock = _drive_dispatch_deadline(monkeypatch)
    bind_probes = _record_bind_probe_durations(monkeypatch)
    flock_operations = _record_flock_operations(monkeypatch)
    with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
        goalflight_dispatch._admit_dispatch_worktree(args)
    assert len(bind_probes) > 2
    _assert_nonblocking_flock_operations(flock_operations)
    message = str(exc_info.value)
    assert f"worktree seat {seat.name}; wait for a seat: holder={holder_id}" in message
    assert "flock_liveness=held" in message
    assert message.count(holder_id) == 1
    assert len(clock.requested_sleeps) > 1
    assert max(clock.requested_sleeps) < args.capacity_wait_s
    assert sum(clock.requested_sleeps) == pytest.approx(args.capacity_wait_s)
    assert sum(clock.requested_sleeps) <= args.capacity_wait_s + 1e-9
    assert clock.elapsed == pytest.approx(args.capacity_wait_s)
    assert args.cwd == str(seat)
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == branch_before
    assert _git(seat, "rev-parse", "HEAD") == head_before
    assert lock_path.read_bytes() == lock_before
    assert _lock_dispatch_id(lock_path) == holder_id
    assert not (seat.parent / "s-2").exists()


def test_worktree_exhaustion_refuses_honestly_and_does_not_add(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "held-occupant")
    try:
        proc = subprocess.run(
            _dispatch_cmd(tmp_path, repo, "need-a-seat", sys.executable, "-c", "print('nope')"),
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 2, combined
        assert "1/1 worktrees busy in repo" in combined, combined
        assert "held-occupant" in combined, combined
        assert "s-1" in combined, combined
        assert "refusing to git worktree add" in combined, combined
        assert not (repo / "worktrees" / "s-2").exists()
    finally:
        holder.release()


def test_full_pool_branch_refusal_leaves_main_checkout_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "held-occupant")
    before = (
        _git(repo, "rev-parse", "HEAD"),
        _git(repo, "branch", "--show-current"),
        (repo / ".git" / "index").read_bytes(),
    )
    try:
        command = _dispatch_cmd(
            tmp_path,
            repo,
            "need-a-seat-at-main",
            sys.executable,
            "-c",
            "print('nope')",
        )
        separator = command.index("--")
        command[separator:separator] = ["--worktree", "main"]
        proc = subprocess.run(
            command,
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 2, combined
        assert "worktrees busy in repo" in combined, combined
        assert (
            _git(repo, "rev-parse", "HEAD"),
            _git(repo, "branch", "--show-current"),
            (repo / ".git" / "index").read_bytes(),
        ) == before
    finally:
        holder.release()


def test_main_worktree_mutation_guard_refuses_reset(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    before = _git(repo, "rev-parse", "HEAD")
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="repository main worktree",
    ):
        goalflight_worktree_pool._git(repo, "reset", "--hard")
    assert _git(repo, "rev-parse", "HEAD") == before


def test_release_refuses_missing_unresolved_or_main_seat(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    before = (
        _git(repo, "rev-parse", "HEAD"),
        _git(repo, "branch", "--show-current"),
        (repo / ".git" / "index").read_bytes(),
    )
    goalflight_dispatch._release_withdrawn_worktree(
        {"project_root": str(repo), "worker_cwd": None, "worktree_path": None},
        "completed-seatless",
    )
    for path, expected in (
        (None, "no worktree seat path was recorded"),
        (str(repo), "resolves to project root"),
        (str(tmp_path / "missing-seat"), "unresolved"),
    ):
        released, reason = goalflight_worktree_pool.release_worktree_for_dispatch(
            repo, path, "completed-seatless"
        )
        assert not released
        assert expected in reason
    assert (
        _git(repo, "rev-parse", "HEAD"),
        _git(repo, "branch", "--show-current"),
        (repo / ".git" / "index").read_bytes(),
    ) == before


def test_resume_refuses_missing_or_relative_recorded_seat(tmp_path: Path, monkeypatch) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError, match="no worker cwd evidence"
    ):
        goalflight_dispatch._resume_worker_cwd({"worker_cwd": "."})
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="missing or unresolved",
    ):
        goalflight_dispatch._resume_worker_cwd(
            {"worker_cwd": str(tmp_path / "missing-seat")}
        )


def test_unknown_free_lock_counts_against_pool_capacity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "unknown-holder")
    seat = holder.path
    holder.release()
    goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name).write_text(
        "\n", encoding="utf-8"
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as exc_info:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "new-dispatch")

    message = str(exc_info.value)
    assert "1/1 worktrees busy" in message
    assert "s-1=unknown-dispatch" in message
    assert "none recorded" not in message


def test_existing_checkout_without_lock_counts_against_pool_capacity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "missing-lock")
    seat = holder.path
    holder.release()
    goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name).unlink()

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as exc_info:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "new-dispatch")

    message = str(exc_info.value)
    assert "1/1 worktrees busy" in message
    assert f"{seat.name}=unknown-dispatch" in message
    assert "none recorded" not in message


def test_legacy_label_checkout_without_lock_counts_against_pool_capacity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    legacy = repo / "worktrees" / "old-label" / "s-1"
    legacy.parent.mkdir(parents=True)
    _git(repo, "worktree", "add", "--detach", str(legacy), "HEAD")

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as exc_info:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "new-dispatch")

    message = str(exc_info.value)
    assert "1/1 worktrees busy" in message
    assert "s-1=unknown-dispatch" in message
    assert "none recorded" not in message


def test_occupancy_refuses_before_existing_seat_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "old-holder")
    seat = holder.path
    holder.release()
    record_finished_holder(holder.dispatch_id, lock_holder="native")
    _rewrite_test_seat_lock_identity_dead(
        repo, seat.name
    )
    branch_before = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    seen_branches: list[str] = []

    def refuse(args) -> None:
        seen_branches.append(_git(seat, "rev-parse", "--abbrev-ref", "HEAD"))
        raise goalflight_dispatch.DispatchUsageError("occupancy refused")

    monkeypatch.setattr(
        goalflight_dispatch, "_prepare_attempt_worktree_occupancy", refuse
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=None,
        dispatch_id="new-dispatch",
        cwd=str(seat),
        skip_seat_reset=False,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        dispatch_warnings=[],
    )

    with pytest.raises(goalflight_dispatch.DispatchUsageError, match="occupancy refused"):
        goalflight_dispatch._admit_dispatch_worktree(args)

    assert seen_branches == [branch_before]
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == branch_before


def test_unpinned_dispatch_retries_after_rejected_occupancy_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = tmp_path / "s-1", tmp_path / "s-2"
    args = SimpleNamespace(cwd=None)
    prepared: list[str] = []
    probed: list[Path] = []
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda current: prepared.append(current.cwd) or None,
    )
    occupancy_check = goalflight_dispatch._worktree_occupancy_before_reset(args)

    def probe(candidate: Path) -> None:
        occupancy_check(candidate)
        probed.append(candidate)
        if len(probed) == 1:
            # The pool calls _validate_holder after before_reset succeeds.
            raise goalflight_worktree_pool.WorktreeSeatUnavailable(
                "first probed seat rejected", seat_name=candidate.name
            )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="first probed seat rejected",
    ):
        probe(first)

    retry_candidate = Path(args.cwd) if args.cwd else second
    probe(retry_candidate)
    assert probed == [first, second]
    assert prepared == [str(first), str(second)]
    assert args.cwd is None


def test_unpinned_admission_retry_drops_first_candidate_preclaim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    first_seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "retry-seed-1")
    second_seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "retry-seed-2")
    first, second = first_seed.path, second_seed.path
    first_seed.release()
    second_seed.release()
    _write_terminal_seat_record("retry-seed-1", repo, first)
    _write_terminal_seat_record("retry-seed-2", repo, second)

    args = SimpleNamespace(
        agent="test-dispatch",
        project_root=str(repo),
        cwd=None,
        worktree="HEAD",
        worktree_root=None,
        dispatch_id="retry-after-preclaim",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        from_queue=False,
        capacity_wait_s=5.0,
        dispatch_warnings=[],
        _worktree_seat=None,
    )
    bind_dispatch_worktree = goalflight_dispatch._bind_dispatch_worktree
    bind_attempts = 0
    blocker = None

    def fail_after_first_candidate(current):
        nonlocal bind_attempts, blocker
        bind_attempts += 1
        if bind_attempts == 1:
            goalflight_dispatch._worktree_occupancy_before_reset(current)(first)
            blocker = _start_flock_holder(
                tmp_path,
                repo,
                first,
                "retry-first-seat-holder",
                record_ledger=True,
            )
            raise goalflight_worktree_pool.WorktreeSeatUnavailable(
                "first candidate preparation failed", seat_name=first.name
            )
        return bind_dispatch_worktree(current)

    monkeypatch.setattr(
        goalflight_dispatch, "_bind_dispatch_worktree", fail_after_first_candidate
    )
    lease = None
    try:
        lease = goalflight_dispatch._admit_dispatch_worktree(args)
        assert bind_attempts == 2
        assert lease.path == second
        assert args._worktree_occupancy_lock.path == second
    finally:
        if lease is not None:
            lease.release()
        if blocker is not None:
            holder, release, _lock_path = blocker
            release.touch()
            holder_out, holder_err = holder.communicate(timeout=10)
            assert holder.returncode == 0, (holder.returncode, holder_out, holder_err)
        goalflight_dispatch._release_worktree_occupancy_lock(args)


def test_pinned_dispatch_keeps_its_cwd_during_occupancy_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pinned = tmp_path / "s-1"
    args = SimpleNamespace(cwd=str(pinned))
    prepared: list[str] = []
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda current: prepared.append(current.cwd) or None,
    )

    goalflight_dispatch._worktree_occupancy_before_reset(args)(pinned)
    assert prepared == [str(pinned)]
    assert args.cwd == str(pinned)


def test_occupancy_is_rechecked_when_resume_falls_back_to_another_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = tmp_path / "s-1"
    second = tmp_path / "s-2"
    args = SimpleNamespace(
        cwd=str(first),
        dispatch_id="resume-child",
        _worktree_occupancy_checked=False,
        _worktree_occupancy_checked_path=str(first.resolve()),
        _worktree_occupancy_warning=None,
        _worktree_occupancy_lock=None,
    )
    seen: list[str] = []
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda current: seen.append(current.cwd) or None,
    )
    monkeypatch.setattr(goalflight_dispatch, "_worker_cwd", lambda current: Path(current.cwd))

    def bind(current):
        goalflight_dispatch._worktree_occupancy_before_reset(current)(first)
        current.cwd = str(second)
        return object()

    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", bind)

    goalflight_dispatch._admit_dispatch_worktree(args)

    assert seen == [str(first), str(second)]


def test_seat_survives_for_worker_lifetime_then_frees_on_death(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "worker-ready"
    worker = "\n".join(
        [
            "import os, signal, sys",
            "from pathlib import Path",
            "fd = int(os.environ['GOALFLIGHT_WORKTREE_LOCK_FD'])",
            "os.fstat(fd)",
            "occ = int(os.environ['GOALFLIGHT_OCCUPANCY_LOCK_FD'])",
            "os.fstat(occ)",
            "Path(sys.argv[1]).write_text(str(os.getpid()), encoding='utf-8')",
            "signal.pause()",
        ]
    )
    proc = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "inherit-seat",
            sys.executable,
            "-c",
            worker,
            str(marker),
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    launched = _launched_payload(proc.stdout)
    assert launched.get("worktree_seat") == "s-1", launched
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    worker_pid = int(marker.read_text(encoding="utf-8"))
    worker_identity = goalflight_worktree_pool.goalflight_compat.process_start_identity(worker_pid)
    assert worker_identity and worker_identity.get("start_token")
    try:
        try:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "blocked-while-live")
        except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
            assert "inherit-seat" in str(exc) or "s-1" in str(exc)
        else:
            raise AssertionError("live worker did not hold the kernel seat")
        os.kill(worker_pid, signal.SIGKILL)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                os.kill(worker_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        # Killing the process releases the lock; a terminal dispatch verdict
        # is separately required before the pool may reuse its work.
        record_finished_holder("inherit-seat", worker_identity, state="worker_dead")
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-worker-death"
        )
        try:
            assert replacement.path.name == "s-1"
        finally:
            replacement.release()
    finally:
        try:
            os.kill(worker_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def test_writer_with_inherited_lock_fd_does_not_spawn_in_project_root(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "inherited-root-worker-cwd"
    inherited_fd_path = tmp_path / "unrelated-open-fd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    with inherited_fd_path.open("w", encoding="utf-8") as inherited_fd:
        env[goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV] = str(
            inherited_fd.fileno()
        )
        command = _dispatch_cmd(
            tmp_path,
            repo,
            "inherited-root-writer",
            sys.executable,
            "-c",
            worker,
        )
        command[command.index("--") : command.index("--")] = [
            "--worktree",
            "HEAD",
        ]
        proc = subprocess.run(
            command,
            cwd=str(repo),
            env=env,
            pass_fds=(inherited_fd.fileno(),),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )

    combined = proc.stdout + proc.stderr
    assert proc.returncode == 64, combined
    assert "project root" in combined.lower(), combined
    assert "WorktreeSeatUnavailable" not in combined
    assert "DISPATCH-REFUSED " in proc.stdout
    assert not marker.exists()


def test_writer_with_inherited_lock_fd_keeps_its_managed_seat(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "seat-parent")
    marker = tmp_path / "inherited-seat-worker-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    try:
        lock_path = goalflight_worktree_pool._candidate_lock_path(
            repo,
            parent.path,
            managed_root=goalflight_worktree_pool.repository_worktree_root(repo),
        )
        registry_path = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        registry = json.loads(registry_path.read_text(encoding="utf-8"))
        registry["locks"].pop(goalflight_worktree_pool._lock_registry_key(lock_path))
        registry_path.write_text(json.dumps(registry) + "\n", encoding="utf-8")
        env[goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV] = str(parent.fileno())
        command = _dispatch_cmd(
            tmp_path,
            repo,
            "inherited-seat-writer",
            sys.executable,
            "-c",
            worker,
        )
        command[command.index("--") : command.index("--")] = [
            "--worktree",
            "HEAD",
        ]
        proc = subprocess.run(
            command,
            cwd=str(parent.path),
            env=env,
            pass_fds=(parent.fileno(),),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 0, combined
        deadline = time.time() + 10
        while time.time() < deadline and not marker.exists():
            time.sleep(0.05)
        assert marker.exists(), combined
        assert Path(marker.read_text(encoding="utf-8")).resolve() == parent.path.resolve()
    finally:
        parent.release()


def test_inherited_lock_fd_must_match_effective_ring_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "fd-seat-first")
    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "fd-seat-second")
    second_path = second.path
    args = SimpleNamespace(
        agent="test-dispatch",
        shape="bash",
        worker=["python"],
        worktree="HEAD",
        project_root=str(repo),
        cwd=str(second_path),
        read_only=False,
        in_place=False,
        dispatch_id="fd-seat-mismatch",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )
    try:
        assert first.path != second.path
        second.release()
        _write_terminal_seat_record("fd-seat-second", repo, second_path)
        monkeypatch.setenv(
            goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
            str(first.fileno()),
        )
        rebound = goalflight_dispatch._bind_dispatch_worktree(args)
        assert rebound is not None
        try:
            assert rebound.path == second_path
            assert rebound.seat_name == second_path.name
        finally:
            rebound.release()
    finally:
        second.release()
        first.release()


def test_read_only_mismatched_inherited_fd_gets_target_shared_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    first_writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "seed-read-only-inherited-first", base=base
    )
    second_writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "seed-read-only-inherited-second", base=base
    )
    seat = second_writer.path
    finish_seat_holder(second_writer)
    args = SimpleNamespace(
        agent="claude-acp",
        shape="acp",
        worker=[],
        worktree="off",
        project_root=str(repo),
        cwd=str(seat),
        read_only=True,
        in_place=False,
        dispatch_id="read-only-inherited-lock",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )

    def refuse_writer_acquire(*_args, **_kwargs):
        raise AssertionError("read-only admission attempted writer seat acquisition")

    monkeypatch.setattr(
        goalflight_worktree_pool, "acquire_worktree_seat", refuse_writer_acquire
    )
    monkeypatch.setenv(
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
        str(first_writer.fileno()),
    )
    try:
        assert goalflight_dispatch._effective_read_only(args)
        assert goalflight_dispatch._occupancy_exempt_read_only(args)
        assert goalflight_worktree_pool.classify_dispatch_cwd(
            seat,
            project_root=repo,
            controller_label=None,
        ) == "ring-seat"
        assert goalflight_dispatch._bind_dispatch_worktree(args) is None
        dispatch_hold = args._worktree_read_only_hold
        assert dispatch_hold is None
        assert Path(args.cwd).resolve() != seat.resolve()
        assert Path(args.cwd).parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        writer_path_lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, "writer-path-during-review"
        )
        writer_path_lock.release()
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(args)
        first_writer.release()


def test_read_only_resume_mismatched_fd_uses_parent_recorded_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    parent_base = _git(repo, "rev-parse", "HEAD")
    (repo / "new-head.txt").write_text("later head\n", encoding="utf-8")
    _git(repo, "add", "new-head.txt")
    _git(repo, "commit", "-m", "later head")
    current_base = _git(repo, "rev-parse", "HEAD")

    mismatch_writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "seed-read-only-resume-mismatch", base=current_base
    )
    target_writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "seed-read-only-resume-target", base=parent_base
    )
    seat = target_writer.path
    finish_seat_holder(target_writer)
    goalflight_ledger.write_record(
        {
            "dispatch_id": "read-only-resume-parent",
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
            "worktree_head": parent_base,
        }
    )
    args = SimpleNamespace(
        agent="claude-acp",
        shape="acp",
        worker=[],
        worktree="HEAD",
        project_root=str(repo),
        cwd=str(seat),
        read_only=True,
        in_place=False,
        dispatch_id="read-only-resume-child",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=True,
        parent_dispatch_id="read-only-resume-parent",
        from_queue=False,
        _worktree_seat=None,
    )

    monkeypatch.setenv(
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
        str(mismatch_writer.fileno()),
    )
    try:
        assert _git(seat, "rev-parse", "HEAD") == parent_base
        assert current_base != parent_base
        assert goalflight_dispatch._bind_dispatch_worktree(args) is None
        hold = args._worktree_read_only_hold
        assert hold is None
        assert Path(args.cwd).resolve() != seat.resolve()
        assert Path(args.cwd).parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        assert _git(seat, "rev-parse", "HEAD") == parent_base
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(args)
        mismatch_writer.release()


def test_unreadable_inherited_lock_state_refuses_cannot_verify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    args = SimpleNamespace(
        worktree="off",
        project_root=str(repo),
        cwd=None,
        read_only=False,
        in_place=False,
        dispatch_id="unreadable-lock-fd",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )
    monkeypatch.setenv(
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
        "2147483647",
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="cannot verify the inherited worktree lock fd",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)


def test_unreadable_inherited_lock_registry_refuses_cannot_verify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "bad-registry-seat")
    registry_path = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    registry_path.write_text("invalid json\n", encoding="utf-8")
    args = SimpleNamespace(
        worktree="HEAD",
        project_root=str(repo),
        cwd=str(holder.path),
        read_only=False,
        in_place=False,
        dispatch_id="unreadable-lock-registry",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )
    monkeypatch.setenv(
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
        str(holder.fileno()),
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused,
            match="cannot verify that the inherited worktree lock fd owns",
        ):
            goalflight_dispatch._bind_dispatch_worktree(args)
    finally:
        holder.release()


def test_resume_reacquires_exact_seat_and_blocks_fresh_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, seat)
    head_before = _git(seat, "rev-parse", "HEAD")
    dirty_file = seat / "resume-dirty.txt"
    dirty_file.write_text("keep this checkout\n", encoding="utf-8")

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    assert resumed is not None
    try:
        assert resumed.path == seat
        assert args.cwd == str(seat)
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == "keep this checkout\n"
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="resume-child",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(repo, "fresh-dispatch")
        assert not (seat.parent / "s-2").exists()
    finally:
        resumed.release()


def test_prelaunch_resume_releases_its_seat_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, seat)
    keep = seat / "original-worker.txt"
    keep.write_text("original checkout\n", encoding="utf-8")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        repo,
        seat.name,
        controller_label=goalflight_worktree_pool.default_controller_ring_label(
            None, project_root=repo
        ),
    )

    refused = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "resume-refused",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    refused.release_unlaunched()

    assert _lock_dispatch_id(lock_path) == "resume-parent"
    assert keep.read_text(encoding="utf-8") == "original checkout\n"
    resumed = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "resume-after-refusal",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    try:
        assert resumed.path == seat
        assert keep.read_text(encoding="utf-8") == "original checkout\n"
    finally:
        resumed.release()


def test_resume_refuses_legacy_prelaunch_child_with_worker_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, seat)
    head_before = _git(seat, "rev-parse", "HEAD")
    refused = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "legacy-refused-child",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    refused.release()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "legacy-refused-child",
            "parent_dispatch_id": "resume-parent",
            "state": "failed",
            "terminal_state": "failed",
            "prelaunch_failure": True,
            "worktree_reclaimed_dispatch_id": "resume-parent",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
            "worktree_branch": "worktree/resume-parent",
        }
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatReclaimed):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "resume-after-legacy-refusal",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id="resume-parent",
        )
    assert _git(seat, "rev-parse", "HEAD") == head_before
    assert _lock_dispatch_id(
        goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    ) == "legacy-refused-child"


@pytest.mark.parametrize("lock_holder", (None, "wrapper"))
@pytest.mark.parametrize("engine_in_seat", (False, True))
def test_resume_legacy_holder_uses_cwd_census(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
    engine_in_seat: bool,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, seat)
    if lock_holder is not None:
        record = goalflight_ledger.read_record("resume-parent")
        assert record is not None
        record["lock_holder"] = lock_holder
        goalflight_ledger.write_record(record)
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    census_calls = []
    native_census_calls = []

    def census(**_kwargs):
        census_calls.append(True)
        return [(424242, str(seat))] if engine_in_seat else []

    def native_census(**_kwargs):
        native_census_calls.append(True)
        return [(424242, str(seat))] if engine_in_seat else []

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", native_census)
    if engine_in_seat:
        monkeypatch.setattr(goalflight_worktree_pool, "_cwd_pid_liveness", lambda _pid: True)
        monkeypatch.setattr(
            goalflight_worktree_pool.os,
            "getpgid",
            lambda _pid: os.getpgrp(),
        )

    if engine_in_seat:
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "resume-child",
                occupy_path=seat,
                reset=False,
                expected_prior_dispatch_id="resume-parent",
            )
    else:
        resumed = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "resume-child",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id="resume-parent",
        )
        try:
            assert resumed.path == seat
        finally:
            resumed.release()
    assert census_calls == [True]
    assert native_census_calls == ([] if engine_in_seat else [True])


@pytest.mark.parametrize("lock_holder", (None, "wrapper"))
@pytest.mark.parametrize("engine_in_seat", (False, True))
def test_recycled_dispatch_resume_uses_cwd_census(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
    engine_in_seat: bool,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    finish_seat_holder(parent)
    _write_terminal_seat_record("resume-parent", repo, seat)

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    finish_seat_holder(reclaimer)
    holder_fields = {
        "worktree_reclaimed_dispatch_id": "resume-parent",
        "worktree_keep_ref": reclaimer.keep_ref,
        "worktree_quarantine_ref": (
            f"refs/heads/{reclaimer.quarantine_branch}"
            if reclaimer.quarantine_branch
            else None
        ),
    }
    if lock_holder is not None:
        holder_fields["lock_holder"] = lock_holder
    _write_seat_holder_record(
        "reclaimer", repo, reclaimer, state="complete", **holder_fields
    )

    census_calls = []

    def census(**_kwargs):
        census_calls.append(True)
        return [(424242, str(seat))] if engine_in_seat else []

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    if engine_in_seat:
        monkeypatch.setattr(
            goalflight_worktree_pool.os,
            "getpgid",
            lambda _pid: os.getpgrp(),
        )
        monkeypatch.setattr(
            goalflight_worktree_pool, "_cwd_pid_liveness", lambda _pid: True
        )

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    if engine_in_seat:
        branch_before = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
        head_before = _git(seat, "rev-parse", "HEAD")
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatReclaimed) as exc_info:
            goalflight_dispatch._bind_dispatch_worktree(args)
        relocation_error = exc_info.value.__cause__
        assert isinstance(
            relocation_error, goalflight_worktree_pool.WorktreeSeatUnavailable
        )
        assert any(
            seat_name == seat.name and "worker_cwd_live" in reason
            for seat_name, reason in relocation_error.skipped_slots
        )
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == branch_before
        assert _git(seat, "rev-parse", "HEAD") == head_before
    else:
        resumed = goalflight_dispatch._bind_dispatch_worktree(args)
        try:
            assert resumed.path == seat
            assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
                "worktree/resume-parent"
            )
        finally:
            resumed.release()
    assert census_calls


@pytest.mark.parametrize("shape", ["bash", "acp"])
def test_read_only_bind_uses_shared_checkout_for_bash_and_acp(
    tmp_path: Path, shape: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    (repo / "review-base.txt").write_text("review base\n", encoding="utf-8")
    _git(repo, "add", "review-base.txt")
    _git(repo, "commit", "-m", "review base")
    base = _git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "writer-review-base", base=base
    )
    seat = writer.path
    finish_seat_holder(writer)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda _path, **_kwargs: None,
    )
    args = SimpleNamespace(
        agent="codex-acp" if shape == "acp" else "grok-code",
        shape=shape,
        read_only=True,
        worker=[],
        project_root=str(repo),
        cwd=None,
        worktree="shared-read-only",
        worktree_base=base,
        worktree_root=None,
        dispatch_id=f"review-{shape}",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        from_queue=False,
        _worktree_seat=None,
    )

    assert goalflight_dispatch._bind_dispatch_worktree(args) is None
    hold = args._worktree_read_only_hold
    try:
        assert hold is None
        assert Path(args.cwd).resolve() != seat.resolve()
        assert Path(args.cwd).parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        assert (repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR).exists()
        assert "locked initializing" not in _git(repo, "worktree", "list", "--porcelain")
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(args)


def test_read_only_launch_quarantines_stale_initializing_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Model a definite no-holder result without depending on a live process scan.
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: None)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda _path, **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_holds_lock_inode",
        lambda _identity, **_kwargs: False,
    )
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, admin_dir, lock_path = _interrupt_read_only_worktree_add(repo, base)

    assert (admin_dir / "index.lock").is_file()
    assert not lock_path.exists()
    assert goalflight_worktree_pool._read_only_worktree_initializing_lock(
        repo, checkout, deadline=time.monotonic() + 5
    ) is True

    repaired, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "retry-interrupted-read-only-add", base=base
    )

    assert repaired == checkout
    assert selected == base
    assert hold is None
    assert _git(repaired, "rev-parse", "HEAD") == base
    assert not (Path(_git(repaired, "rev-parse", "--absolute-git-dir")) / "index.lock").exists()
    assert goalflight_worktree_pool._read_only_worktree_initializing_lock(
        repo, repaired, deadline=time.monotonic() + 5
    ) is False

    quarantine = repo / "worktrees" / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert quarantined[0].name.startswith(f"{base[:16]}-")
    assert (quarantined[0] / ".git").is_file()
    assert (admin_dir / "index.lock").exists() is False

    repaired_lock_path = goalflight_worktree_pool.worktree_path_lock_path(repaired)
    lock = goalflight_worktree_pool._try_acquire_worktree_path_lock(
        repaired, "retry-after-read-only-repair", shared=True
    )
    try:
        assert repaired_lock_path.is_file()
        registered = goalflight_worktree_pool._registered_lock_identity(
            repaired_lock_path,
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        )
        assert goalflight_worktree_pool._lock_fd_matches_identity(
            lock.fileno(), registered
        )
    finally:
        lock.release()


def test_read_only_launch_quarantines_hollow_unregistered_checkout_before_git_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    path = root / base[:16]
    (path / "data").mkdir(parents=True)
    (path / "data" / "payload.bin").write_bytes(b"partial")
    (path / "validation-data").mkdir()
    _write_terminal_read_only_path_record(repo, path)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    real_git = goalflight_worktree_pool._git
    hollow_cwds: list[tuple[str, ...]] = []

    def track_hollow_cwd(cwd: Path, *args: str, **kwargs):
        if Path(cwd).resolve() == path.resolve() and not (path / ".git").exists():
            hollow_cwds.append(args)
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", track_hollow_cwd)

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert rebuilt == path
    assert selected == base
    assert hollow_cwds == []
    quarantine = root.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert quarantined[0].name.startswith(f"{base[:16]}-")
    assert (quarantined[0] / "data" / "payload.bin").read_bytes() == b"partial"
    assert (quarantined[0] / "validation-data").is_dir()
    assert (path / ".git").is_file()
    assert _git(path, "status", "--porcelain") == ""


def test_read_only_launch_quarantines_prunable_checkout_and_rebuilds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, admin_dir, _lock_path = _interrupt_read_only_worktree_add(repo, base)
    (admin_dir / "locked").unlink()
    (admin_dir / "index.lock").unlink()
    (checkout / ".git").unlink()
    listing = _git(repo, "worktree", "list", "--porcelain")
    assert "prunable" in listing
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert rebuilt == checkout
    assert selected == base
    assert (checkout / ".git").is_file()
    assert _git(checkout, "status", "--porcelain") == ""
    quarantine = checkout.parent.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert not (quarantined[0] / ".git").exists()
    assert "prunable" not in _git(repo, "worktree", "list", "--porcelain")


@pytest.mark.skipif(sys.platform != "darwin", reason="native cwd census uses Darwin libproc")
def test_native_process_cwd_snapshot_reads_current_process() -> None:
    snapshot = goalflight_worktree_pool._native_process_cwd_snapshot(
        timeout_s=5, deadline=time.monotonic() + 5
    )

    assert snapshot is not None
    assert any(pid == os.getpid() for pid, _cwd in snapshot)


def test_seat_cwd_snapshot_uses_libproc_without_lsof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    seat = tmp_path / "seat"
    seat.mkdir()
    snapshot = [(os.getpid(), str(seat / "nested"))]
    calls: list[dict] = []

    def native_snapshot(**kwargs):
        calls.append(kwargs)
        return snapshot

    def forbidden_lsof(*_args, **_kwargs):
        pytest.fail("seat cwd checks must not invoke subprocess lsof")

    monkeypatch.setattr(pool, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(pool, "_native_process_cwd_snapshot", native_snapshot)
    monkeypatch.setattr(pool.goalflight_subprocess, "run_with_deadline", forbidden_lsof)

    deadline = time.monotonic() + 5
    assert pool._read_only_repair_cwd_snapshot(
        timeout_s=4, deadline=deadline, worktree_path=seat
    ) == snapshot
    assert pool._process_cwd_under_seat(snapshot, seat) is True
    assert calls == [{"timeout_s": 4, "deadline": deadline}]


def test_failed_darwin_seat_snapshot_is_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    seat = tmp_path / "seat"
    seat.mkdir()
    calls = []

    def unavailable_snapshot(**_kwargs):
        calls.append(True)
        return None

    monkeypatch.setattr(pool, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(pool, "_native_process_cwd_snapshot", unavailable_snapshot)

    assert pool._read_only_repair_cwd_snapshot(
        timeout_s=4, deadline=time.monotonic() + 5, worktree_path=seat
    ) is None
    assert calls == [True]


def test_read_only_launch_quarantines_precreated_hollow_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    target = (
        repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        / base[:16]
    )
    original_mkdir = os.mkdir
    injected = False

    def create_before_allocator_mkdir(path, *args, **kwargs):
        nonlocal injected
        if Path(path) == target and not injected:
            original_mkdir(path)
            injected = True
        return original_mkdir(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool.os, "mkdir", create_before_allocator_mkdir)
    _write_terminal_read_only_path_record(repo, target)
    verified_as_existing = []
    real_verify = goalflight_worktree_pool._verify_existing_seat

    def track_existing(project_root, path, **kwargs):
        verified_as_existing.append(Path(path))
        return real_verify(project_root, path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_verify_existing_seat", track_existing)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    original_git = goalflight_worktree_pool._git
    add_calls = []
    hollow_cwds = []

    def track_add(project_root, *args, **kwargs):
        if "worktree" in args and "add" in args:
            add_calls.append(args)
        if Path(project_root).resolve() == target.resolve() and not (target / ".git").exists():
            hollow_cwds.append(args)
        return original_git(project_root, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", track_add)

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert injected
    assert rebuilt == target
    assert selected == base
    assert verified_as_existing == [target]
    assert len(add_calls) == 1
    assert hollow_cwds == []
    quarantine = target.parent.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert list(quarantined[0].iterdir()) == []
    assert (target / ".git").is_file()


def test_registered_lock_device_renumbering_migrates_legacy_entry(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    current = lock_path.stat()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    registry_path.write_text(
        json.dumps(
            {
                "locks": {
                    key: {
                        "st_dev": current.st_dev + 1,
                        "st_ino": current.st_ino,
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    identity = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    record = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
    assert identity is not None
    assert identity.st_ino == current.st_ino
    assert record["st_dev"] == current.st_dev
    assert record["st_ino"] == current.st_ino
    assert record["identity_token"] == identity.identity_token

    fd = goalflight_worktree_pool._open_registered_lock(
        lock_path,
        goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
        registry_root=registry_root,
    )
    os.close(fd)


def test_registered_lock_migration_honours_caller_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    current = lock_path.stat()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    registry_path.write_text(
        json.dumps(
            {
                "locks": {
                    key: {
                        "st_dev": current.st_dev + 1,
                        "st_ino": current.st_ino,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    deadline = time.monotonic() + 5
    received_deadlines: list[float | None] = []

    def reject_expired_wait(
        _fd: int, *, deadline: float | None, description: str
    ) -> None:
        received_deadlines.append(deadline)
        raise OSError(errno.ETIMEDOUT, f"{description} wait expired")

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_flock_exclusive_until",
        reject_expired_wait,
    )
    with pytest.raises(OSError) as exc_info:
        goalflight_worktree_pool._open_registered_lock(
            lock_path,
            goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=registry_root,
            registration_deadline=deadline,
        )

    assert exc_info.value.errno == errno.ETIMEDOUT
    assert received_deadlines == [deadline]


def test_inherited_read_only_reservation_keeps_token_device_hint_advisory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)

    with goalflight_worktree_pool._read_only_allocation_lock(repo) as held_lock:
        payload = json.loads(registry_path.read_text(encoding="utf-8"))
        payload["locks"][key]["st_dev"] += 1
        registry_path.write_text(json.dumps(payload), encoding="utf-8")
        inherited_fd = os.dup(held_lock.fileno())
        monkeypatch.setenv(
            goalflight_worktree_pool.READ_ONLY_ALLOCATION_LOCK_FD_ENV,
            str(inherited_fd),
        )
        monkeypatch.setenv(
            goalflight_dispatch.READ_ONLY_ALLOCATION_LOCK_PATH_ENV,
            str(lock_path),
        )

        inherited = goalflight_dispatch._inherited_read_only_resume_reservation()

        assert inherited is not None
        assert inherited.fileno() == inherited_fd
        unchanged = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][
            key
        ]
        assert unchanged["st_dev"] == lock_path.stat().st_dev + 1
        inherited.close()


def test_inherited_read_only_reservation_adopts_without_registry_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)

    with goalflight_worktree_pool._read_only_allocation_lock(repo) as held_lock:
        payload = json.loads(registry_path.read_text(encoding="utf-8"))
        del payload["locks"][key]
        registry_path.write_text(json.dumps(payload), encoding="utf-8")
        inherited_fd = os.dup(held_lock.fileno())
        monkeypatch.setenv(
            goalflight_worktree_pool.READ_ONLY_ALLOCATION_LOCK_FD_ENV,
            str(inherited_fd),
        )
        monkeypatch.setenv(
            goalflight_dispatch.READ_ONLY_ALLOCATION_LOCK_PATH_ENV,
            str(lock_path),
        )

        inherited = goalflight_dispatch._inherited_read_only_resume_reservation()

        assert inherited is not None
        assert inherited.fileno() == inherited_fd
        inherited.close()


def test_registered_lock_swap_with_different_inode_still_refuses(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    old_inode = lock_path.stat().st_ino
    replacement = lock_path.with_name(lock_path.name + ".replacement")
    replacement.touch()
    assert replacement.stat().st_ino != old_inode
    replacement.replace(lock_path)

    with pytest.raises(OSError, match="registered lock identity changed while opening"):
        goalflight_worktree_pool._open_registered_lock(
            lock_path,
            goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=registry_root,
        )


def _set_test_lock_identity_xattr(lock_path: Path, value: bytes) -> None:
    fd = os.open(lock_path, os.O_RDWR)
    try:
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
        token = ctypes.create_string_buffer(value)
        if setxattr(
            fd,
            goalflight_worktree_pool._LOCK_IDENTITY_XATTR.encode("ascii"),
            token,
            len(value),
            0,
            0,
        ) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    finally:
        os.close(fd)


def _remove_test_lock_identity_xattr(lock_path: Path) -> None:
    fd = os.open(lock_path, os.O_RDWR)
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        removexattr = libc.fremovexattr
        removexattr.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
        removexattr.restype = ctypes.c_int
        if removexattr(
            fd, goalflight_worktree_pool._LOCK_IDENTITY_XATTR.encode("ascii"), 0
        ) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    finally:
        os.close(fd)


@pytest.mark.parametrize("token_change", ["changed", "stripped"])
def test_registered_lock_same_inode_with_changed_token_refuses(
    tmp_path: Path, token_change: str
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    original_inode = lock_path.stat().st_ino
    alias = lock_path.with_name(lock_path.name + ".same-inode")
    backup = lock_path.with_name(lock_path.name + ".backup")
    os.link(lock_path, alias)
    lock_path.replace(backup)

    if token_change == "changed":
        _set_test_lock_identity_xattr(alias, b"0" * 64)
    else:
        _remove_test_lock_identity_xattr(alias)
    alias.replace(lock_path)

    assert lock_path.stat().st_ino == original_inode
    with pytest.raises(OSError, match="registered lock identity changed while opening"):
        goalflight_worktree_pool._open_registered_lock(
            lock_path,
            goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        )


def test_repo_clean_accepts_untouched_legacy_record_after_device_renumbering(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "legacy-renumbered-occupancy"
    )
    lock.release()
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    payload = json.loads(registry_path.read_text(encoding="utf-8"))
    record = payload["locks"][key]
    record.pop("identity_token")
    record["st_dev"] = lock_path.stat().st_dev + 1
    registry_path.write_text(json.dumps(payload), encoding="utf-8")

    report = goalflight_worktree_pool._repo_clean_report(repo)
    assert report.clean, report.items
    unchanged = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
    assert unchanged == record


def test_legacy_registered_occupancy_removal_accepts_device_renumbering(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "legacy-renumbered-removal"
    )
    lock.release()
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    payload = json.loads(registry_path.read_text(encoding="utf-8"))
    record = payload["locks"][key]
    record.pop("identity_token")
    record["st_dev"] = lock_path.stat().st_dev + 1
    registry_path.write_text(json.dumps(payload), encoding="utf-8")

    held_fd = goalflight_worktree_pool._release_registered_occupancy_for_removal(
        lock_path, registry_root=registry_root
    )

    assert held_fd is not None
    os.close(held_fd)
    assert key not in goalflight_worktree_pool._read_lock_registry(registry_root)[
        "locks"
    ]


def test_registered_lock_with_copied_token_on_new_inode_refuses(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    registered_inode = lock_path.stat().st_ino
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    token = goalflight_worktree_pool._read_lock_registry(
        goalflight_worktree_pool._git_common_dir(repo)
    )["locks"][key]["identity_token"].encode("ascii")
    replacement = lock_path.with_name(lock_path.name + ".replacement")
    replacement.touch()
    assert replacement.stat().st_ino != registered_inode
    _set_test_lock_identity_xattr(replacement, token)
    replacement.replace(lock_path)

    with pytest.raises(OSError, match="registered lock identity changed while opening"):
        goalflight_worktree_pool._open_registered_lock(
            lock_path,
            goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        )


def test_legacy_lock_same_device_alias_at_another_path_remains_registered(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    managed_root = goalflight_worktree_pool.repository_worktree_root(repo)
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, managed_root / "s-1", managed_root=managed_root
    )
    alias_path = goalflight_worktree_pool._candidate_lock_path(
        repo, managed_root / "current" / "s-1", managed_root=managed_root
    )
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    alias_path.parent.mkdir(parents=True, exist_ok=True)
    os.link(lock_path, alias_path)
    current = lock_path.stat()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    registry_path.write_text(
        json.dumps({"locks": {key: {"st_dev": current.st_dev, "st_ino": current.st_ino}}}),
        encoding="utf-8",
    )

    identity = goalflight_worktree_pool._registered_lock_identity(
        alias_path, registry_root=registry_root
    )
    assert identity is not None
    assert identity.st_ino == current.st_ino
    record = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
    assert "identity_token" not in record


def test_legacy_lock_cross_path_changed_device_collision_is_refused(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    managed_root = goalflight_worktree_pool.repository_worktree_root(repo)
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, managed_root / "s-1", managed_root=managed_root
    )
    alias_path = goalflight_worktree_pool._candidate_lock_path(
        repo, managed_root / "current" / "s-1", managed_root=managed_root
    )
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    alias_path.parent.mkdir(parents=True, exist_ok=True)
    os.link(lock_path, alias_path)
    current = lock_path.stat()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    registry_path.write_text(
        json.dumps(
            {
                "locks": {
                    key: {
                        "st_dev": current.st_dev + 1,
                        "st_ino": current.st_ino,
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    assert goalflight_worktree_pool._registered_lock_identity(
        alias_path, registry_root=registry_root
    ) is None
    record = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
    assert "identity_token" not in record


def test_lock_identity_xattr_unsupported_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)

    if sys.platform == "darwin":
        class FakeXattrCall:
            argtypes = None
            restype = None

            def __init__(self, result: int, error: int) -> None:
                self.result = result
                self.error = error

            def __call__(self, *_args):
                ctypes.set_errno(self.error)
                return self.result

        class FakeLibc:
            fgetxattr = FakeXattrCall(
                -1, getattr(errno, "ENOATTR", errno.ENODATA)
            )
            fsetxattr = FakeXattrCall(-1, errno.EOPNOTSUPP)

        monkeypatch.setattr(
            goalflight_worktree_pool.ctypes,
            "CDLL",
            lambda *_args, **_kwargs: FakeLibc(),
        )
    else:
        def unsupported(*_args, **_kwargs):
            raise OSError(errno.EOPNOTSUPP, "xattrs unsupported")

        monkeypatch.setattr(goalflight_worktree_pool.os, "setxattr", unsupported)

    fd = os.open(lock_path, os.O_RDWR)
    try:
        with pytest.raises(OSError):
            goalflight_worktree_pool._record_lock_identity(
                lock_path, fd, registry_root=registry_root
            )
    finally:
        os.close(fd)
    registry = goalflight_worktree_pool._read_lock_registry(registry_root)
    assert goalflight_worktree_pool._lock_registry_key(lock_path) not in registry["locks"]


def test_concurrent_legacy_lock_migrators_share_one_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    current = lock_path.stat()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    registry_path.write_text(
        json.dumps(
            {"locks": {key: {"st_dev": current.st_dev + 1, "st_ino": current.st_ino}}}
        ),
        encoding="utf-8",
    )
    migration_barrier = threading.Barrier(2)
    migrate = goalflight_worktree_pool._migrate_registered_lock_identity

    def synchronized_migrate(*args, **kwargs):
        migration_barrier.wait(timeout=10)
        return migrate(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_migrate_registered_lock_identity",
        synchronized_migrate,
    )
    results: list[object] = []
    errors: list[BaseException] = []

    def read_identity() -> None:
        try:
            results.append(
                goalflight_worktree_pool._registered_lock_identity(
                    lock_path, registry_root=registry_root
                )
            )
        except BaseException as exc:
            errors.append(exc)

    workers = [threading.Thread(target=read_identity) for _ in range(2)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=15)

    assert not any(worker.is_alive() for worker in workers)
    assert not errors
    assert len(results) == 2
    assert results[0] == results[1]
    record = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
    assert record["identity_token"] == results[0].identity_token


def _stat_with_device(info: os.stat_result, device: int) -> os.stat_result:
    values = list(info)
    values[2] = device
    return os.stat_result(values)


def test_adopt_refuses_live_fd_on_different_device_with_same_inode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)

    with goalflight_worktree_pool._read_only_allocation_lock(repo) as held_lock:
        fd = held_lock.fileno()
        original_fstat = os.fstat

        def other_device(candidate_fd: int) -> os.stat_result:
            info = original_fstat(candidate_fd)
            if candidate_fd == fd:
                return _stat_with_device(info, info.st_dev + 1)
            return info

        monkeypatch.setattr(os, "fstat", other_device)
        with pytest.raises(OSError, match="lock path changed while adopting"):
            goalflight_worktree_pool._adopt_exclusive_lock(
                lock_path, fd, registry_root=registry_root
            )


def test_removal_refuses_live_fd_on_different_device_with_same_inode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "removal-device-mismatch"
    )
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    fd = occupancy.fileno()
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    original_fstat = os.fstat

    def other_device(candidate_fd: int) -> os.stat_result:
        info = original_fstat(candidate_fd)
        if candidate_fd == fd:
            return _stat_with_device(info, info.st_dev + 1)
        return info

    monkeypatch.setattr(os, "fstat", other_device)
    try:
        with pytest.raises(OSError, match="occupancy lock identity changed before removal"):
            goalflight_worktree_pool._release_registered_occupancy_for_removal(
                lock_path, registry_root=registry_root, held_fd=fd
            )
    finally:
        occupancy.release()


def test_missing_registered_lock_keeps_stale_registration_error(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    identity = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    lock_path.unlink()

    still_registered = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    assert identity is not None
    assert still_registered == identity
    with pytest.raises(
        OSError, match="stale_registration: registered lock is missing"
    ) as exc:
        goalflight_worktree_pool._open_registered_lock(
            lock_path,
            goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=registry_root,
        )
    assert exc.value.errno == errno.EBUSY


def test_read_only_launch_refuses_repair_when_process_census_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _admin_dir, _lock_path = _interrupt_read_only_worktree_add(repo, base)
    marker = checkout / "partial-population"
    marker.write_text("incomplete", encoding="utf-8")
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: None
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match=(
            "process census unavailable in this environment; repair needs "
            "an unsandboxed caller or an operator"
        ),
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert marker.read_text(encoding="utf-8") == "incomplete"
    assert "locked initializing" in _git(repo, "worktree", "list", "--porcelain")


def test_live_process_in_interrupted_read_only_checkout_blocks_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, admin_dir, lock_path = _interrupt_read_only_worktree_add(
        repo, base, remove_lock=False
    )
    child_code = (
        "import fcntl, os, sys; "
        "lock = open(sys.argv[1], 'r+'); "
        "fcntl.flock(lock, fcntl.LOCK_EX); "
        "os.chdir(sys.argv[2]); "
        "print('ready', flush=True); "
        "sys.stdin.readline()"
    )
    outside_cwd = tmp_path / "outside-checkout"
    outside_cwd.mkdir()
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(lock_path), str(outside_cwd)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        lock_path.unlink()
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_process_cwd_snapshot",
            lambda **_kwargs: [],
        )
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_seat_cwd_snapshot",
            lambda _path, **_kwargs: [],
        )
        assert (admin_dir / "index.lock").is_file()
        assert not lock_path.exists(), combined

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="refusing to repair initializing read-only worktree",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)

        assert checkout.is_dir()
        assert (admin_dir / "index.lock").is_file()
        assert goalflight_worktree_pool._read_only_worktree_initializing_lock(
            repo, checkout, deadline=time.monotonic() + 5
        ) is True
    finally:
        if child.stdin is not None:
            child.stdin.write("done\n")
            child.stdin.flush()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.terminate()
            child.wait(timeout=5)


def test_missing_registered_read_only_lock_fails_closed_with_live_old_inode(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _ = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    seed = goalflight_worktree_pool._try_acquire_worktree_path_lock(
        checkout, "seed-missing-read-only-lock", shared=True
    )
    seed.release()
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(checkout)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    old_identity = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    assert old_identity is not None
    child_code = (
        "import fcntl, os, sys; "
        "lock = open(sys.argv[1], 'r+'); "
        "fcntl.flock(lock, fcntl.LOCK_EX); "
        "print('ready', flush=True); "
        "sys.stdin.readline()"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(lock_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        lock_path.unlink()

        with pytest.raises(OSError, match="old lock inode holder scan is held"):
            goalflight_worktree_pool._recover_missing_registered_lock(
                lock_path, registry_root=registry_root
            )
        with pytest.raises(goalflight_worktree_pool.WorktreePathLockUnknown):
            goalflight_worktree_pool._try_acquire_worktree_path_lock(
                checkout, "reader-after-missing-lock", shared=True
            )

        assert not lock_path.exists()
        still_registered = goalflight_worktree_pool._registered_lock_identity(
            lock_path, registry_root=registry_root
        )
        assert still_registered is not None
        assert (still_registered.st_dev, still_registered.st_ino) == (
            old_identity.st_dev,
            old_identity.st_ino,
        )
    finally:
        if child.stdin is not None:
            child.stdin.write("done\n")
            child.stdin.flush()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.terminate()
            child.wait(timeout=5)


def test_missing_registered_lock_recovers_when_no_process_holds_old_inode(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _ = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    seed = goalflight_worktree_pool._try_acquire_worktree_path_lock(
        checkout, "seed-missing-read-only-lock", shared=True
    )
    seed.release()
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(checkout)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    old_identity = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    assert old_identity is not None
    lock_path.unlink()

    recovered_fd = goalflight_worktree_pool._recover_missing_registered_lock(
        lock_path, registry_root=registry_root
    )
    try:
        assert lock_path.is_file()
        new_identity = goalflight_worktree_pool._registered_lock_identity(
            lock_path, registry_root=registry_root
        )
        assert new_identity is not None
        assert (new_identity.st_dev, new_identity.st_ino) != (
            old_identity.st_dev,
            old_identity.st_ino,
        )
        assert goalflight_worktree_pool._lock_fd_matches_identity(
            recovered_fd, new_identity
        )
    finally:
        os.close(recovered_fd)


def test_recovery_registers_fresh_token_when_replacement_reuses_inode_number(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    registry_path = goalflight_worktree_pool._lock_registry_path(registry_root)
    key = goalflight_worktree_pool._lock_registry_key(lock_path)
    old_identity = goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=registry_root
    )
    assert old_identity is not None
    lock_path.unlink()
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_holds_lock_inode",
        lambda _identity, **_kwargs: False,
    )

    real_open = goalflight_worktree_pool._open_lock_path_safely
    real_fstat = os.fstat
    recovered_fd: int | None = None

    def report_reused_inode(fd: int) -> os.stat_result:
        info = real_fstat(fd)
        if fd == recovered_fd:
            values = list(info)
            values[1] = old_identity.st_ino
            return os.stat_result(values)
        return info

    def capture_recovery_fd(*args, **kwargs) -> int:
        nonlocal recovered_fd
        fd = real_open(*args, **kwargs)
        if kwargs.get("create_only"):
            recovered_fd = fd
            monkeypatch.setattr(os, "fstat", report_reused_inode)
        return fd

    monkeypatch.setattr(
        goalflight_worktree_pool, "_open_lock_path_safely", capture_recovery_fd
    )
    recovered_fd = goalflight_worktree_pool._recover_missing_registered_lock(
        lock_path, registry_root=registry_root
    )
    try:
        record = json.loads(registry_path.read_text(encoding="utf-8"))["locks"][key]
        assert record["st_ino"] == old_identity.st_ino
        assert record["identity_token"] == goalflight_worktree_pool._read_lock_identity_token(
            recovered_fd
        )
        assert record["identity_token"] != old_identity.identity_token
    finally:
        os.close(recovered_fd)


def test_missing_registered_lock_recovery_refuses_unknown_fd_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _ = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    seed = goalflight_worktree_pool._try_acquire_worktree_path_lock(
        checkout, "seed-missing-read-only-lock", shared=True
    )
    seed.release()
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(checkout)
    registry_root = goalflight_worktree_pool._git_common_dir(repo)
    lock_path.unlink()
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_holds_lock_inode",
        lambda _identity, **_kwargs: None,
    )

    with pytest.raises(OSError, match="old lock inode holder scan is unknown"):
        goalflight_worktree_pool._recover_missing_registered_lock(
            lock_path, registry_root=registry_root
        )

    assert not lock_path.exists()


@pytest.mark.skipif(sys.platform != "darwin", reason="native lock scan uses libproc")
def test_recovery_lock_scan_ignores_same_inode_on_another_device(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_worktree_pool._read_only_allocation_lock(repo):
        pass
    old_identity = lock_path.stat()
    other_device = old_identity.st_dev + 1
    lock_path.unlink()
    pid = os.getpid()

    class NativeFunction:
        def __init__(self, function):
            self.function = function
            self.argtypes = None
            self.restype = None

        def __call__(self, *args):
            return self.function(*args)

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

    def list_pids(_type, _typeinfo, buffer, _size):
        ctypes.cast(buffer, ctypes.POINTER(ctypes.c_int))[0] = pid
        return ctypes.sizeof(ctypes.c_int)

    def process_info(_pid, flavor, _arg, buffer, size):
        words = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_uint32))
        if flavor == 3:  # PROC_PIDTBSDINFO
            words[1] = 0
            words[3] = pid
            words[5] = os.getuid()
            words[25] = 1
            return size
        if flavor == 1:  # PROC_PIDLISTFDS
            words[0] = 10
            words[1] = 1
            return ctypes.sizeof(ctypes.c_int32) * 2
        raise AssertionError(f"unexpected proc_pidinfo flavor {flavor}")

    def vnode_info(_pid, _fd, _flavor, buffer, size):
        vnode = ctypes.cast(
            buffer, ctypes.POINTER(VnodeFdInfoWithPath)
        ).contents
        vnode.vnode.info.stat.dev = other_device
        vnode.vnode.info.stat.ino = old_identity.st_ino
        return size

    class FakeLibproc:
        proc_listpids = NativeFunction(list_pids)
        proc_pidinfo = NativeFunction(process_info)
        proc_pidfdinfo = NativeFunction(vnode_info)
        proc_pidpath = NativeFunction(lambda *_args: 0)

    real_cdll = ctypes.CDLL

    def load_library(path, *args, **kwargs):
        if path == "/usr/lib/libproc.dylib":
            return FakeLibproc()
        return real_cdll(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool.ctypes, "CDLL", load_library)
    recovered_fd = goalflight_worktree_pool._recover_missing_registered_lock(
        lock_path,
        registry_root=goalflight_worktree_pool._git_common_dir(repo),
    )
    try:
        assert lock_path.is_file()
    finally:
        os.close(recovered_fd)


@pytest.mark.parametrize(
    ("executable_path", "expected"),
    [
        ("/usr/bin/python3", None),
        ("/usr/libexec/progressd", False),
    ],
)
@pytest.mark.skipif(sys.platform != "darwin", reason="native lock scan uses libproc")
def test_native_lock_scan_refuses_eprem_for_interpreter_process(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    executable_path: str,
    expected: bool | None,
) -> None:
    class NativeFunction:
        def __init__(self, function):
            self.function = function
            self.argtypes = None
            self.restype = None

        def __call__(self, *args):
            return self.function(*args)

    pid = os.getpid()

    def list_pids(_type, _typeinfo, buffer, _size):
        ctypes.cast(buffer, ctypes.POINTER(ctypes.c_int))[0] = pid
        return ctypes.sizeof(ctypes.c_int)

    def process_info(_pid, flavor, _arg, buffer, size):
        if flavor == 3:  # PROC_PIDTBSDINFO
            words = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_uint32))
            words[1] = 0  # status
            words[3] = pid
            words[5] = os.getuid()
            words[25] = 1  # nfiles
            return size
        if flavor == 1:  # PROC_PIDLISTFDS
            words = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_int32))
            words[0] = 10
            words[1] = 1  # PROX_FDTYPE_VNODE
            return ctypes.sizeof(ctypes.c_int32) * 2
        raise AssertionError(f"unexpected proc_pidinfo flavor {flavor}")

    def vnode_info(*_args):
        ctypes.set_errno(errno.EPERM)
        return 0

    def process_path(_pid, buffer, _size):
        path = os.fsencode(executable_path) + b"\0"
        ctypes.memmove(buffer, path, len(path))
        return len(path) - 1

    class FakeLibproc:
        proc_listpids = NativeFunction(list_pids)
        proc_pidinfo = NativeFunction(process_info)
        proc_pidfdinfo = NativeFunction(vnode_info)
        proc_pidpath = NativeFunction(process_path)

    monkeypatch.setattr(
        goalflight_worktree_pool.ctypes,
        "CDLL",
        lambda *_args, **_kwargs: FakeLibproc(),
    )
    caplog.set_level("WARNING")

    assert goalflight_worktree_pool._native_process_holds_lock_inode(
        Path(__file__).stat(), lock_path=Path(__file__)
    ) is expected
    if expected is None:
        assert "occupancy inode scan exempted SIP process" not in caplog.text
    else:
        assert f"pid={pid} path={executable_path}" in caplog.text


@pytest.mark.parametrize("shape", ["bash", "acp"])
def test_read_only_shared_checkout_leaves_authors_seat_available(
    tmp_path: Path, shape: str
) -> None:
    repo = _make_repo(tmp_path)
    (repo / "review-base.txt").write_text("review base\n", encoding="utf-8")
    _git(repo, "add", "review-base.txt")
    _git(repo, "commit", "-m", "review base")
    base = _git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "writer-path-hold", base=base
    )
    seat = writer.path
    writer.release()
    _write_terminal_seat_record("writer-path-hold", repo, seat)

    def read_only_args(dispatch_id: str) -> SimpleNamespace:
        return SimpleNamespace(
            agent="codex-acp" if shape == "acp" else "grok-code",
            shape=shape,
            read_only=True,
            worker=[],
            project_root=str(repo),
            cwd=None,
            worktree="shared-read-only",
            worktree_base=base,
            worktree_root=None,
            dispatch_id=dispatch_id,
            controller_label=None,
            skip_seat_reset=False,
            in_place=False,
            from_queue=False,
            _worktree_seat=None,
        )

    first = read_only_args("review-path-one")
    assert goalflight_dispatch._bind_dispatch_worktree(first) is None
    first_hold = first._worktree_read_only_hold
    assert first_hold is None
    assert Path(first.cwd).resolve() != seat.resolve()
    assert Path(first.cwd).parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
    try:
        resume = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "author-resume-during-review",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id="writer-path-hold",
        )
        resume.release()

        second = read_only_args("review-path-two")
        assert goalflight_dispatch._bind_dispatch_worktree(second) is None
        second_hold = second._worktree_read_only_hold
        assert second_hold is None
        try:
            assert Path(second.cwd).resolve() == Path(first.cwd).resolve()
        finally:
            goalflight_dispatch._release_read_only_worktree_hold(second)
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(first)

    writer_path_lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        seat, "writer-after-reviews"
    )
    writer_path_lock.release()


def _read_only_admission_args(
    repo: Path,
    dispatch_id: str,
    *,
    in_place: bool = False,
    agent: str = "codex",
    shape: str = "bash",
) -> SimpleNamespace:
    return SimpleNamespace(
        agent=agent,
        shape=shape,
        read_only=True,
        worker=[],
        project_root=str(repo),
        cwd=None,
        worktree=None,
        worktree_base=None,
        worktree_root=None,
        dispatch_id=dispatch_id,
        controller_label=None,
        skip_seat_reset=False,
        in_place=in_place,
        from_queue=False,
        _worktree_seat=None,
    )


def _record_read_only_waiting_row(
    repo: Path, args: SimpleNamespace
) -> None:
    goalflight_ledger.write_record(
        {
            "dispatch_id": args.dispatch_id,
            "state": "waiting_capacity",
            "terminal_state": "unknown",
            "agent": args.agent,
            "engine": "codex",
            "shape": args.shape,
            "project_root": str(repo),
            "read_only": True,
            "os_sandbox": {
                "requested_profile": "read-only",
                "enforced_profile": "read-only",
            },
        }
    )


def _observe_claim_update_under_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[dict[str, bool], list[dict]]:
    lock_held = {"value": False}
    original_lock = goalflight_worktree_pool._read_only_allocation_lock
    original_stamp = goalflight_ledger._stamp_nonterminal_fields
    updates: list[dict] = []

    @contextlib.contextmanager
    def observed_lock(*lock_args, **lock_kwargs):
        with original_lock(*lock_args, **lock_kwargs) as lock_file:
            lock_held["value"] = True
            try:
                yield lock_file
            finally:
                lock_held["value"] = False

    def observed_stamp(record: dict, fields: dict) -> None:
        assert lock_held["value"], "checkout fields must be stamped under allocator lock"
        original_stamp(record, fields)
        assert record.get("worktree_path") == fields.get("worktree_path")
        updates.append(dict(fields))

    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_allocation_lock", observed_lock
    )
    monkeypatch.setattr(goalflight_ledger, "_stamp_nonterminal_fields", observed_stamp)
    return lock_held, updates


@pytest.mark.parametrize("in_place", [False, True], ids=["normal", "in-place"])
def test_read_only_dispatch_records_claim_under_allocation_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, in_place: bool
) -> None:
    repo = _make_repo(tmp_path)
    args = _read_only_admission_args(
        repo, f"readonly-claim-{in_place}", in_place=in_place
    )
    _record_read_only_waiting_row(repo, args)
    lock_held, updates = _observe_claim_update_under_lock(monkeypatch)

    assert goalflight_dispatch._admit_dispatch_worktree(args) is None

    row = goalflight_ledger.read_record(args.dispatch_id)
    assert row is not None
    assert row["worktree_path"] == args.cwd
    assert row["worktree_id"] == Path(args.cwd).name
    assert len(updates) == 1
    assert lock_held["value"] is False


def test_read_only_acp_dispatch_records_claim_under_allocation_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import goalflight_acp_run

    monkeypatch.setattr(
        goalflight_acp_run,
        "acp_permission_read_only_supported",
        lambda _agent: True,
    )
    repo = _make_repo(tmp_path)
    args = _read_only_admission_args(
        repo, "readonly-acp-claim", agent="codex-acp", shape="acp"
    )
    args.prompt_id = None
    args.prompt = None
    args.task_ids = []
    args.account = None
    args.request_envelope = None
    args.session_id = "readonly-acp-session"
    args.queue_launch_token = None
    goalflight_acp_run._record_acp_ledger_state(
        args,
        dispatch_id=args.dispatch_id,
        project_root=repo,
        controller_pid=None,
        controller_session_id=None,
        controller_label=None,
        status_path=tmp_path / "readonly-acp.status.json",
        payload={
            "os_sandbox": {
                "requested_profile": "read-only",
                "enforced_profile": "read-only",
            }
        },
        effective_account=None,
        lease_id=None,
        worker_pid=None,
        state="waiting_capacity",
    )
    lock_held, updates = _observe_claim_update_under_lock(monkeypatch)

    assert goalflight_dispatch._admit_dispatch_worktree(args) is None

    row = goalflight_ledger.read_record(args.dispatch_id)
    assert row is not None
    assert row["worktree_path"] == args.cwd
    assert len(updates) == 1
    assert lock_held["value"] is False


def test_read_only_dispatch_aborts_if_claim_write_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    args = _read_only_admission_args(repo, "readonly-claim-refused")
    _record_read_only_waiting_row(repo, args)
    lock_held = {"value": False}
    original_lock = goalflight_worktree_pool._read_only_allocation_lock
    claim_write_attempts: list[dict] = []

    @contextlib.contextmanager
    def observed_lock(*lock_args, **lock_kwargs):
        with original_lock(*lock_args, **lock_kwargs) as lock_file:
            lock_held["value"] = True
            try:
                yield lock_file
            finally:
                lock_held["value"] = False

    def refuse_claim_write(_record: dict, fields: dict) -> None:
        assert lock_held["value"], "claim refusal must occur before allocator unlock"
        claim_write_attempts.append(dict(fields))
        raise OSError("ledger write refused")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_allocation_lock", observed_lock
    )
    monkeypatch.setattr(
        goalflight_ledger, "_stamp_nonterminal_fields", refuse_claim_write
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeCwdRefused):
        goalflight_dispatch._admit_dispatch_worktree(args)

    assert claim_write_attempts
    assert args.cwd is None
    assert getattr(args, "_worktree_path", None) is None
    assert lock_held["value"] is False


def test_read_only_worker_environment_drops_inherited_writer_seat_fd() -> None:
    env = {
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV: "123",
        "GIT_OPTIONAL_LOCKS": "1",
    }
    args = SimpleNamespace(read_only=True, os_sandbox=None, agent="grok-code")

    goalflight_dispatch._apply_read_only_env(env, args)

    assert goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV not in env
    assert env["GIT_OPTIONAL_LOCKS"] == "0"


def test_non_in_place_acp_read_only_resume_admits_detached_checkout(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _ = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    args = SimpleNamespace(
        agent="claude-acp",
        shape="acp",
        read_only=True,
        worker=[],
        project_root=str(repo),
        cwd=str(checkout),
        worktree="shared-read-only",
        worktree_base=base,
        worktree_root=None,
        parent_dispatch_id="readonly-acp-parent",
        dispatch_id="readonly-acp-child",
        _worktree_base_commit=base,
        controller_label=None,
        skip_seat_reset=True,
        in_place=False,
        from_queue=False,
        _worktree_seat=None,
    )

    assert goalflight_dispatch._requested_worktree_base(args) == base
    assert goalflight_dispatch._bind_dispatch_worktree(args) is None
    assert Path(args.cwd).resolve() == checkout.resolve()
    assert len(goalflight_worktree_pool._read_only_registered_worktrees(repo)) == 1


@pytest.mark.parametrize("request_kind", ["cwd", "at"])
def test_read_only_dispatch_uses_requested_commit_not_origin_main(
    tmp_path: Path, request_kind: str
) -> None:
    repo = _make_repo(tmp_path)
    origin_base = _git(repo, "rev-parse", "HEAD")
    subject = tmp_path / "review-subject"
    _git(repo, "worktree", "add", "--detach", str(subject), origin_base)
    (subject / "subject.txt").write_text("review subject\n", encoding="utf-8")
    _git(subject, "add", "subject.txt")
    _git(subject, "commit", "-m", "review subject")
    subject_head = _git(subject, "rev-parse", "HEAD")
    _git(repo, "update-ref", "refs/remotes/origin/main", origin_base)
    if request_kind == "at":
        _git(repo, "update-ref", "refs/keep/review-subject", subject_head)

    args = SimpleNamespace(
        agent="grok-code",
        shape="bash",
        read_only=True,
        worker=[],
        project_root=str(repo),
        cwd=str(subject) if request_kind == "cwd" else None,
        worktree=(
            "shared-read-only"
            if request_kind == "cwd"
            else "refs/keep/review-subject"
        ),
        worktree_base=None,
        worktree_root=None,
        dispatch_id=f"review-request-{request_kind}",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        from_queue=False,
        _worktree_seat=None,
    )

    try:
        assert goalflight_dispatch._bind_dispatch_worktree(args) is None
        assert _git(Path(args.cwd), "rev-parse", "HEAD") == subject_head
        assert args._worktree_base_commit == subject_head
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(args)


def test_read_only_resume_falls_back_when_recorded_pool_seat_cannot_be_held(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "readonly-resume-writer", base=base
    )
    seat = writer.path
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-resume-parent",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
            "worktree_head": base,
        }
    )
    try:
        args = SimpleNamespace(
            agent="claude-acp",
            shape="acp",
            read_only=True,
            worker=[],
            project_root=str(repo),
            cwd=str(seat),
            worktree="shared-read-only",
            worktree_base=base,
            worktree_root=None,
            parent_dispatch_id="readonly-resume-parent",
            dispatch_id="readonly-resume-child",
            controller_label=None,
            skip_seat_reset=True,
            in_place=False,
            from_queue=False,
            _worktree_seat=None,
        )

        assert goalflight_dispatch._bind_dispatch_worktree(args) is None
        assert Path(args.cwd).parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        assert Path(args.cwd).resolve() != seat.resolve()
        assert args._worktree_read_only_hold is None
    finally:
        writer.release()


def test_read_only_resume_recreates_reclaimed_shared_checkout(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    old_path, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    tail = tmp_path / "readonly-parent.tail"
    tail.write_text("!COMPLETE: readonly-parent — review report\n", encoding="utf-8")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "readonly-parent",
            "state": "complete",
            "terminal_state": "complete",
            "project_root": str(repo),
            "worker_cwd": str(old_path),
            "worktree_path": str(old_path),
            "worktree_base": base,
            "worktree_head": base,
            "os_sandbox": {"requested_profile": "read-only"},
            "stdout_path": str(tail),
        }
    )
    _git(repo, "worktree", "remove", "--force", str(old_path))
    assert not old_path.exists()
    args = SimpleNamespace(
        agent="codex",
        shape="bash",
        worker=[],
        read_only=True,
        project_root=str(repo),
        cwd=str(old_path),
        worktree="shared-read-only",
        parent_dispatch_id="readonly-parent",
        dispatch_id="readonly-child",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=True,
        in_place=False,
        from_queue=False,
        _worktree_seat=None,
        _worktree_capacity_lease_active=False,
    )

    try:
        goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
        assert args._read_only_resume_reservation is None
        assert goalflight_dispatch._bind_dispatch_worktree(args) is None
        fresh = Path(args.cwd)
        assert fresh.is_dir()
        assert goalflight_worktree_pool.read_only_worktree_path_verdict(
            fresh, project_root=repo
        )[0] == goalflight_worktree_pool.YES
        assert _git(fresh, "rev-parse", "HEAD") == base
    finally:
        goalflight_dispatch._release_read_only_worktree_hold(args)
        goalflight_dispatch._release_read_only_resume_reservation(args)


@pytest.mark.parametrize("checkout_kind", ["shared", "pooled"])
def test_cmd_resume_reaches_fresh_checkout_after_read_only_reclaim(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    checkout_kind: str,
) -> None:
    _set_pinned_test_env(monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(tmp_path / "dispatch"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )
    parent_id = "readonly-cli-parent"
    child_id = "readonly-cli-child"
    base = _git(repo, "rev-parse", "HEAD")
    if checkout_kind == "shared":
        old_path, _selected = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base
        )
    else:
        lease = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id, base=base)
        old_path = lease.path
        lease.release()
        _git(repo, "commit", "--allow-empty", "-qm", "advance integration tip")
    tail = tmp_path / f"{parent_id}.tail"
    tail.write_text(f"!COMPLETE: {parent_id} — review report\n", encoding="utf-8")
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "codex",
        "engine": "codex",
        "shape": "bash",
        "state": "complete",
        "terminal_state": "complete",
        "worker_pid": 2147483647,
        "worker_identity": {
            "pid": 2147483647,
            "start_token": "exited-test-worker",
        },
        "project_root": str(repo),
        "worker_cwd": str(old_path),
        "worktree_path": str(old_path),
        "worktree_base": base,
        "worktree_head": base,
        "attempt_id": "readonly-parent-attempt",
        "terminal_marker": {
            "kind": "COMPLETE",
            "dispatch_id": parent_id,
            "attempt_id": "readonly-parent-attempt",
        },
        "resume_mode": "resume",
        "os_sandbox": {
            "requested_profile": "read-only",
            "enforced_profile": "read-only",
        },
        "stdout_path": str(tail),
    }
    if checkout_kind == "pooled":
        record["worktree_branch"] = _git(old_path, "rev-parse", "--abbrev-ref", "HEAD")
    goalflight_ledger.write_record(record)
    if checkout_kind == "shared":
        _git(repo, "worktree", "remove", "--force", str(old_path))
    else:
        _rewrite_test_seat_lock_identity_dead(
            repo, old_path.name
        )
        ledger_dir = goalflight_ledger.runs_dir(create=False)
        report = goalflight_worktree_gc.terminal_dry_run(repo, ledger_dir=ledger_dir)
        entry = next(
            item for item in report["entries"]
            if os.path.realpath(item["path"]) == os.path.realpath(old_path)
        )
        assert entry["decision"] == "remove", entry
        current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
        goalflight_worktree_gc.apply_removals(
            repo,
            report["entries"],
            into="main",
            ledger_dir=ledger_dir,
            main_path=goalflight_worktree_gc.main_worktree_path(repo),
            current_checkout=current_checkout,
            current_error=current_error,
        )
        assert entry["outcome"] == "removed", entry
    assert not old_path.exists()
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue the read-only review.\n", encoding="utf-8")

    source = {
        "record": record,
        "engine": "codex",
        "agent": "codex",
        "shape": "bash",
        "session_id": "00000000-0000-4000-8000-000000000033",
        "codex_home": str(tmp_path / "codex-home"),
        "codex_home_owner_dispatch_id": parent_id,
    }
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(goalflight_dispatch, "_resume_policy_argv", lambda *_args: [])
    monkeypatch.setattr(goalflight_dispatch, "_launch_policy_args", lambda *_args: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_launch_model_policy", lambda *_args: None)
    monkeypatch.setattr(goalflight_dispatch, "_validate_resume_source", lambda *_args, **_kwargs: source)
    monkeypatch.setattr(goalflight_dispatch, "_default_dispatch_id", lambda *_args: child_id)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_refuse_existing_dispatch_id_for_resume",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_resume_launch_argv",
        lambda *_args, **_kwargs: ["--cwd", str(old_path)],
    )

    def prepare(source_arg, *, candidate_argv, dispatch_id):
        assert goalflight_dispatch._resume_worker_cwd(source_arg["record"]) == old_path
        goalflight_dispatch._validate_resume_worktree_source(
            parent_id, source_arg["record"], old_path
        )
        args = SimpleNamespace(
            agent="codex",
            shape="bash",
            worker=[],
            read_only=True,
            project_root=str(repo),
            cwd=str(old_path),
            worktree="shared-read-only",
            parent_dispatch_id=parent_id,
            dispatch_id=dispatch_id,
            controller_label=None,
            worktree_root=None,
            skip_seat_reset=True,
            in_place=False,
            from_queue=False,
            _worktree_seat=None,
            _worktree_capacity_lease_active=True,
            _original_argv=list(candidate_argv),
        )
        return {"dispatch_id": dispatch_id, "args": args}

    monkeypatch.setattr(goalflight_dispatch, "_preflight_resume_dispatch", prepare)

    def launch(_argv, *, resume_plan):
        args = resume_plan["args"]
        try:
            goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
            assert args._read_only_resume_reservation is None
            assert goalflight_dispatch._bind_dispatch_worktree(args) is None
            fresh = Path(args.cwd)
            assert fresh.is_dir()
            assert goalflight_worktree_pool.read_only_worktree_path_verdict(
                fresh, project_root=repo
            )[0] == goalflight_worktree_pool.YES
            assert _git(fresh, "rev-parse", "HEAD") == base
        finally:
            goalflight_dispatch._release_read_only_worktree_hold(args)
            goalflight_dispatch._release_read_only_resume_reservation(args)
        return 0

    monkeypatch.setattr(goalflight_dispatch, "main", launch)
    assert goalflight_dispatch._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0


def test_read_only_resume_refuses_missing_recorded_review_base(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "readonly-missing-base-writer", base=base
    )
    seat = writer.path
    writer.release()
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-missing-base-parent",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
        }
    )
    args = SimpleNamespace(
        agent="claude-acp",
        shape="acp",
        read_only=True,
        worker=[],
        project_root=str(repo),
        cwd=str(seat),
        worktree="shared-read-only",
        worktree_base=None,
        worktree_root=None,
        parent_dispatch_id="readonly-missing-base-parent",
        dispatch_id="readonly-missing-base-child",
        controller_label=None,
        skip_seat_reset=True,
        in_place=False,
        from_queue=False,
        _worktree_seat=None,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="without a resolvable review base",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)
    assert not (repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR).exists()


def test_public_shared_read_only_mode_is_rejected_for_writers(tmp_path: Path) -> None:
    parser = goalflight_dispatch._build_launch_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["--worktree", "shared-read-only"])

    args = SimpleNamespace(
        worktree="shared-read-only",
        read_only=False,
        project_root=str(tmp_path),
    )
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="internal mode and requires --read-only",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)


def _add_read_only_reap_checkout(repo: Path, name: str) -> Path:
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    _git(repo, "worktree", "add", "--detach", str(path), "HEAD")
    return path


def _read_only_reap_verdict(
    repo: Path, path: Path, ledger_index, *, deadline: float
) -> dict[str, str]:
    scoped_index = goalflight_worktree_pool._read_only_reap_ledger_index_for_path(
        ledger_index, path=path, project_root=repo, deadline=deadline
    )
    return goalflight_worktree_pool.read_only_worktree_usage(
        path,
        project_root=repo,
        ledger_index=scoped_index,
        identity_deadline=deadline,
        process_cwd_census=lambda: [],
        check_open_files=False,
    )


@pytest.mark.parametrize("status_field", ["worktree_path", "worker_cwd"])
def test_read_only_reaper_recovers_path_from_matching_status_json(
    tmp_path: Path, status_field: str,
) -> None:
    repo = _make_repo(tmp_path)
    owned = _add_read_only_reap_checkout(repo, "status-owned")
    unowned = _add_read_only_reap_checkout(repo, "status-unowned")
    dispatch_id = "status-pathless-review"
    attempt_id = "status-pathless-attempt"
    record = {
        "dispatch_id": dispatch_id,
        "attempt_id": attempt_id,
        "state": "running",
        "project_root": str(repo),
    }
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    status = {
        "dispatch_id": dispatch_id,
        "attempt_id": attempt_id,
        "project_root": str(repo),
        status_field: str(owned),
    }
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(status), encoding="utf-8"
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex([record], [], deadline=deadline)
    recovered = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert recovered.records[0]["worktree_path"] == str(owned)
    assert _read_only_reap_verdict(repo, owned, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.NO
    assert _read_only_reap_verdict(repo, unowned, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.YES


def test_read_only_reaper_recovers_reused_checkout_from_live_worker_pid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    reused = _add_read_only_reap_checkout(repo, "reused-before-attempt")
    other = _add_read_only_reap_checkout(repo, "other-checkout")
    worker_pid = 42421
    record = {
        "dispatch_id": "reused-checkout-review",
        "attempt_id": "current-attempt",
        "state": "running",
        "project_root": str(repo),
        "worker_pid": worker_pid,
        "worker_identity": {
            "pid": worker_pid,
            "start_token": "worker-generation",
        },
        "started_at": "2099-01-01T00:00:00+00:00",
    }
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: (pid, token) == (worker_pid, "worker-generation"),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(worker_pid, str(reused))],
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex([record], [], deadline=deadline)
    recovered = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert recovered.records[0]["worktree_path"] == str(reused)
    assert _read_only_reap_verdict(repo, reused, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.NO
    assert _read_only_reap_verdict(repo, other, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.YES


@pytest.mark.parametrize("identity_match", [False, None])
def test_read_only_reaper_rejects_recycled_worker_pid_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    identity_match: bool | None,
) -> None:
    repo = _make_repo(tmp_path)
    stale = _add_read_only_reap_checkout(repo, "recycled-pid-checkout")
    worker_pid = 42425
    record = {
        "dispatch_id": "recycled-pid-review",
        "attempt_id": "recycled-pid-attempt",
        "state": "running",
        "project_root": str(repo),
        "worker_pid": worker_pid,
        "worker_identity": {
            "pid": worker_pid,
            "start_token": "old-generation",
        },
    }
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: (pid, token) == (worker_pid, "old-generation")
        and identity_match,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(worker_pid, str(stale))],
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex(
        [record], [], deadline=deadline
    )

    unresolved = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert unresolved.records[0]["_read_only_reap_fallback"] is True
    assert _read_only_reap_verdict(repo, stale, unresolved, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.UNKNOWN


def test_read_only_reaper_maps_status_subdirectory_cwd_to_checkout_root(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    owned = _add_read_only_reap_checkout(repo, "status-nested-owned")
    nested = owned / "src" / "module"
    nested.mkdir(parents=True)
    other = _add_read_only_reap_checkout(repo, "status-nested-other")
    dispatch_id = "status-nested-pathless-review"
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(
            {
                "dispatch_id": dispatch_id,
                "attempt_id": "status-nested-attempt",
                "project_root": str(repo),
                "worker_cwd": str(nested),
            }
        ),
        encoding="utf-8",
    )
    ledger_index = goalflight_worktree_gc.LedgerIndex(
        [
            {
                "dispatch_id": dispatch_id,
                "attempt_id": "status-nested-attempt",
                "state": "running",
                "project_root": str(repo),
            }
        ],
        [],
        deadline=time.monotonic() + 10,
    )
    deadline = time.monotonic() + 10

    recovered = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert recovered.records[0]["worktree_path"] == str(owned)
    assert _read_only_reap_verdict(repo, owned, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.NO
    assert _read_only_reap_verdict(repo, other, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.YES


def test_read_only_reaper_ignores_status_from_another_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    stale = _add_read_only_reap_checkout(repo, "stale-attempt-checkout")
    live = _add_read_only_reap_checkout(repo, "current-attempt-checkout")
    dispatch_id = "stale-attempt-pathless-review"
    worker_pid = 42422
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(
            {
                "dispatch_id": dispatch_id,
                "attempt_id": "previous-attempt",
                "project_root": str(repo),
                "worktree_path": str(stale),
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(worker_pid, str(live))],
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex(
        [
            {
                "dispatch_id": dispatch_id,
                "attempt_id": "current-attempt",
                "state": "running",
                "project_root": str(repo),
                "worker_pid": worker_pid,
                "worker_identity": {
                    "pid": worker_pid,
                    "start_token": "worker-generation",
                },
            }
        ],
        [],
        deadline=deadline,
    )
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: (pid, token) == (worker_pid, "worker-generation"),
    )

    recovered = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert recovered.records[0]["worktree_path"] == str(live)
    assert _read_only_reap_verdict(repo, live, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.NO
    assert _read_only_reap_verdict(repo, stale, recovered, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.YES


@pytest.mark.parametrize(
    ("record_attempt", "status_attempt"),
    [(None, None), ("", ""), ("current-attempt", None), (None, "status-attempt")],
)
def test_read_only_reaper_does_not_match_missing_attempt_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    record_attempt: str | None,
    status_attempt: str | None,
) -> None:
    repo = _make_repo(tmp_path)
    stale = _add_read_only_reap_checkout(repo, "empty-attempt-status")
    dispatch_id = "empty-attempt-pathless-review"
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    status = {
        "dispatch_id": dispatch_id,
        "project_root": str(repo),
        "worktree_path": str(stale),
    }
    if status_attempt is not None:
        status["attempt_id"] = status_attempt
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(status), encoding="utf-8"
    )
    record = {
        "dispatch_id": dispatch_id,
        "state": "running",
        "project_root": str(repo),
    }
    if record_attempt is not None:
        record["attempt_id"] = record_attempt
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex(
        [record], [], deadline=deadline
    )

    unresolved = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert unresolved.records[0]["_read_only_reap_fallback"] is True
    assert _read_only_reap_verdict(repo, stale, unresolved, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.UNKNOWN


def test_read_only_reaper_keeps_all_checkouts_when_status_and_pid_are_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = _make_repo(tmp_path)
    first = _add_read_only_reap_checkout(repo, "unresolved-first")
    second = _add_read_only_reap_checkout(repo, "unresolved-second")
    dispatch_id = "unreadable-status-pathless-review"
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / f"{dispatch_id}.status.json").mkdir()
    worker_pid = 42423
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex(
        [
            {
                "dispatch_id": dispatch_id,
                "state": "running",
                "project_root": str(repo),
                "worker_pid": worker_pid,
            }
        ],
        [],
        deadline=deadline,
    )

    unresolved = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert unresolved.records[0]["_read_only_reap_fallback"] is True
    assert "retaining every read-only checkout for this pass" in capsys.readouterr().err
    assert _read_only_reap_verdict(repo, first, unresolved, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.UNKNOWN
    assert _read_only_reap_verdict(repo, second, unresolved, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.UNKNOWN


def test_read_only_reaper_ignores_terminal_pathless_rows(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    checkout = _add_read_only_reap_checkout(repo, "terminal-pathless")
    dispatch_id = "terminal-pathless-review"
    status_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    status_dir.mkdir(parents=True, exist_ok=True)
    (status_dir / f"{dispatch_id}.status.json").write_text(
        json.dumps(
            {
                "dispatch_id": dispatch_id,
                "project_root": str(repo),
                "worktree_path": str(checkout),
            }
        ),
        encoding="utf-8",
    )
    record = {
        "dispatch_id": dispatch_id,
        "state": "complete",
        "terminal_state": "complete",
        "project_root": str(repo),
    }
    deadline = time.monotonic() + 10
    ledger_index = goalflight_worktree_gc.LedgerIndex([record], [], deadline=deadline)
    enriched = goalflight_worktree_pool._read_only_reap_ledger_index(
        ledger_index, project_root=repo, deadline=deadline
    )

    assert "worktree_path" not in enriched.records[0]
    assert _read_only_reap_verdict(repo, checkout, enriched, deadline=deadline)[
        "verdict"
    ] == goalflight_worktree_pool.YES


def test_dispatch_admission_reaps_read_only_checkouts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    calls: list[Path] = []
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "reap_read_only_worktrees",
        lambda project_root: calls.append(project_root),
    )
    args = SimpleNamespace(
        agent="codex",
        shape="bash",
        read_only=False,
        worker=[],
        project_root=str(repo),
        cwd=None,
        worktree="off",
        in_place=False,
        dispatch_id="writer-admission",
        _worktree_seat=None,
    )

    assert goalflight_dispatch._bind_dispatch_worktree(args) is None
    assert calls == [repo.resolve()]


@pytest.mark.parametrize("agent", ["codex", "cursor"])
def test_admit_backstop_refuses_project_root_after_bind_returns_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, agent: str
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    args = SimpleNamespace(
        agent=agent,
        project_root=str(repo),
        cwd=None,
        worktree="HEAD",
        read_only=False,
        in_place=False,
        dispatch_id="root-backstop",
        capacity_wait_s=0,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        dispatch_warnings=[],
    )
    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", lambda _args: None)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused, match="project root"
    ):
        goalflight_dispatch._admit_dispatch_worktree(args)

    assert args._worktree_seat_refused is True
    assert args._worktree_admission_refused is True
    assert not (repo / "worktrees").exists()


def test_bind_project_root_cwd_without_in_place_refuses_writer(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    args = SimpleNamespace(
        worktree="HEAD",
        project_root=str(repo),
        cwd=str(repo),
        read_only=False,
        in_place=False,
        dispatch_id="root-cwd-without-in-place",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused, match="project root"
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)


def test_bind_inherited_lock_fd_outside_managed_seat_refuses_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    args = SimpleNamespace(
        worktree="HEAD",
        project_root=str(repo),
        cwd=None,
        read_only=False,
        in_place=False,
        dispatch_id="inherited-root-bind",
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
    )
    inherited_fd_path = tmp_path / "unrelated-open-fd"
    with inherited_fd_path.open("w", encoding="utf-8") as inherited_fd:
        monkeypatch.setenv(
            goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
            str(inherited_fd.fileno()),
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused, match="project root"
        ):
            goalflight_dispatch._bind_dispatch_worktree(args)


def test_admit_refuses_writer_subdirectory_inside_checkout_with_worktree_off(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    source_dir = repo / "src"
    source_dir.mkdir()
    alias = tmp_path / "src-alias"
    alias.symlink_to(source_dir, target_is_directory=True)
    args = SimpleNamespace(
        agent="codex-acp",
        shape="acp",
        worker=[],
        project_root=str(repo),
        cwd=str(alias),
        worktree="off",
        read_only=False,
        in_place=False,
        dispatch_id="acp-checkout-subdir",
        capacity_wait_s=0,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        dispatch_warnings=[],
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="inside the project checkout",
    ):
        goalflight_dispatch._admit_dispatch_worktree(args)


def test_admit_restores_capacity_lease_flag_when_bind_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = SimpleNamespace(
        capacity_wait_s=0,
        _worktree_capacity_lease_active=False,
    )

    def refuse(_args):
        raise goalflight_worktree_pool.WorktreeCwdRefused("test refusal")

    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", refuse)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="test refusal",
    ):
        goalflight_dispatch._admit_dispatch_worktree(args)

    assert args._worktree_capacity_lease_active is False
    assert not hasattr(args, "_worktree_capacity_deadline")


def test_direct_acp_runner_emits_permanent_worktree_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import io
    import goalflight_acp_run

    repo = _make_repo(tmp_path)
    source_dir = repo / "src"
    source_dir.mkdir()

    async def refuse_from_admission(cfg):
        try:
            goalflight_dispatch._admit_dispatch_worktree(cfg)
        except goalflight_worktree_pool.WorktreeCwdRefused as exc:
            return {
                "dispatch_id": cfg.dispatch_id,
                "state": "failed_worktree",
                "error": str(exc),
            }
        raise AssertionError("worktree-off writer inside checkout was admitted")

    def run_immediately(coro):
        try:
            coro.send(None)
        except StopIteration as result:
            return result.value
        raise AssertionError("refusal path unexpectedly awaited ACP work")

    monkeypatch.setattr(goalflight_acp_run, "run_acp_dispatch", refuse_from_admission)
    monkeypatch.setattr(asyncio, "run", run_immediately)
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        result = goalflight_acp_run.main(
            [
                "--agent",
                "codex",
                "--cwd",
                str(source_dir),
                "--dispatch-id",
                "direct-acp-subdir-refused",
                "--prompt-text",
                "test",
                "--json",
            ]
        )

    stdout = output.getvalue()
    assert result == 64, stdout
    refusal = next(
        line for line in stdout.splitlines() if line.startswith("DISPATCH-REFUSED ")
    )
    assert '"permanent": true' in refusal, refusal
    assert "inside the project checkout" in refusal, refusal


@pytest.mark.parametrize(
    ("failure_kind", "expected_permanent", "expected_returncode"),
    [("timeout", False, 1), ("other", True, 64)],
)
def test_read_only_exclude_failure_classification_and_retry(
    tmp_path: Path,
    failure_kind: str,
    expected_permanent: bool,
    expected_returncode: int,
) -> None:
    repo = _make_repo(tmp_path)
    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    env = _env(tmp_path, seats=1)
    worker_marker = (
        Path(env["GOALFLIGHT_STATE_DIR"])
        / "remote-ci" / "spool" / "requests" / "readonly-exclude-worker-ran"
    )
    codex = fake_bin / "codex"
    codex.write_text(
        "#!/bin/sh\n"
        f"printf ran > {str(worker_marker)!r}\n",
        encoding="utf-8",
    )
    codex.chmod(0o755)
    counter = tmp_path / "exclude-timeouts"
    real_git = shutil.which("git")
    assert real_git is not None
    wrapper = fake_bin / "git"
    wrapper.write_text(
        "#!/bin/sh\n"
        "if [ \"$1\" = rev-parse ] && [ \"$2\" = --git-path ] && [ \"$3\" = info/exclude ]; then\n"
        "  printf 'timeout\\n' >> \"$GOALFLIGHT_TEST_TIMEOUT_COUNTER\"\n"
        "  count=$(wc -l < \"$GOALFLIGHT_TEST_TIMEOUT_COUNTER\")\n"
        "  if [ \"$count\" -le \"$GOALFLIGHT_TEST_FAIL_COUNT\" ]; then\n"
        "    if [ \"$GOALFLIGHT_TEST_FAILURE_KIND\" = timeout ]; then\n"
        "      printf 'git command timed out\\n' >&2\n"
        "      exit 124\n"
        "    fi\n"
        "    printf 'fatal: injected exclude failure\\n' >&2\n"
        "    exit 128\n"
        "  fi\n"
        "fi\n"
        "exec \"$GOALFLIGHT_TEST_REAL_GIT\" \"$@\"\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    env["PATH"] = f"{fake_bin}{os.pathsep}{env['PATH']}"
    env["GOALFLIGHT_TEST_REAL_GIT"] = real_git
    env["GOALFLIGHT_TEST_TIMEOUT_COUNTER"] = str(counter)
    env["GOALFLIGHT_TEST_FAILURE_KIND"] = failure_kind
    env["GOALFLIGHT_TEST_FAIL_COUNT"] = "2" if not expected_permanent else "1"
    dispatch_id = "readonly-exclude-failure"
    command = _dispatch_cmd(tmp_path, repo, dispatch_id)
    command[command.index("--agent") + 1] = "codex"
    command[command.index("--dispatch-id"):command.index("--dispatch-id") + 2] += ["--prompt", "test"]
    command = command[: command.index("--") + 1]
    env["PATH"] = f"{fake_bin}{os.pathsep}{env['PATH']}"
    command.insert(command.index("--"), "--read-only")
    command.remove("--launch-detached")
    command.insert(command.index("--"), "--foreground")

    proc = subprocess.run(
        command,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )

    combined = proc.stdout + proc.stderr
    assert proc.returncode == expected_returncode, combined
    refusal = next(
        (line for line in proc.stdout.splitlines() if line.startswith("DISPATCH-REFUSED ")),
        None,
    )
    assert refusal is not None, combined
    assert (
        json.loads(refusal.removeprefix("DISPATCH-REFUSED "))["permanent"]
        is expected_permanent
    )
    exclude_calls = counter.read_text(encoding="utf-8").splitlines()
    if expected_permanent:
        assert exclude_calls == ["timeout"]
    else:
        assert len(exclude_calls) == 2, exclude_calls

    if not expected_permanent:
        import goalflight_journal

        attempt = goalflight_journal.open_or_create_journal(repo).attempt_for_dispatch(
            dispatch_id
        )
        assert attempt is None or attempt.lifecycle_state != goalflight_journal.ATTEMPT_TERMINAL

        successful = subprocess.run(
            command,
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )
        assert '"dispatch_id": "readonly-exclude-failure"' in successful.stdout
        assert "DISPATCH-START " in successful.stdout
        assert worker_marker.is_file(), (successful.stdout, successful.stderr)


def test_acp_in_place_nested_cwd_is_rejected_with_inherited_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    nested = repo / "nested"
    nested.mkdir()
    args = SimpleNamespace(
        agent="codex-acp",
        shape="acp",
        read_only=False,
        worker=[],
        project_root=str(repo),
        cwd=str(nested),
        worktree="off",
        worktree_root=None,
        dispatch_id="acp-nested-in-place",
        controller_label=None,
        skip_seat_reset=False,
        in_place=True,
        from_queue=False,
        capacity_wait_s=0,
        dispatch_warnings=[],
        _worktree_seat=None,
    )

    inherited_path = tmp_path / "inherited-lock-fd"
    with inherited_path.open("w+", encoding="utf-8") as inherited_fd:
        monkeypatch.setenv(
            goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
            str(inherited_fd.fileno()),
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused,
            match="--in-place",
        ):
            goalflight_dispatch._admit_dispatch_worktree(args)


def test_read_only_resume_pins_checkout_without_worker_cwd_before_waiting(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-parent",
            "state": "blocked",
            "worker_cwd": str(checkout),
            "worktree_path": str(checkout),
            "worktree_base": base,
        }
    )
    old_ns = 1_000_000_000
    os.utime(checkout, ns=(old_ns, old_ns))
    args = SimpleNamespace(
        parent_dispatch_id="readonly-parent",
        dispatch_id="readonly-child",
        agent="codex",
        shape="bash",
        read_only=True,
        cwd=str(checkout),
    )

    goalflight_dispatch._prepare_read_only_resume_binding(args, repo)

    assert args._worktree_path == str(checkout)
    assert args._worktree_id == checkout.name
    assert args._worktree_base_commit == base
    assert checkout.stat().st_mtime_ns > old_ns
    assert goalflight_dispatch._ledger_worker_cwd(args, "waiting_capacity") is None


def test_read_only_resume_rejects_dirty_fallback_before_binding(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-parent",
            "state": "blocked",
            "worker_cwd": str(checkout),
            "worktree_path": str(checkout),
            "worktree_base": base,
        }
    )
    dirty_file = checkout / "resume-dirty.txt"
    dirty_file.write_text("keep me\n", encoding="utf-8")
    args = SimpleNamespace(
        parent_dispatch_id="readonly-parent",
        dispatch_id="readonly-child",
        agent="codex",
        shape="bash",
        read_only=True,
        cwd=str(checkout),
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="read-only resume checkout .* is not clean",
    ):
        goalflight_dispatch._prepare_read_only_resume_binding(args, repo)

    assert dirty_file.read_text(encoding="utf-8") == "keep me\n"
    assert not hasattr(args, "_worktree_path")


def test_read_only_resume_rejects_missing_recorded_base(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-legacy-parent",
            "state": "blocked",
            "worker_cwd": str(checkout),
            "worktree_path": str(checkout),
        }
    )
    args = SimpleNamespace(
        parent_dispatch_id="readonly-legacy-parent",
        dispatch_id="readonly-child",
        agent="codex",
        shape="bash",
        read_only=True,
        cwd=str(checkout),
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="without a resolvable review base",
    ):
        goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
    assert not hasattr(args, "_worktree_path")


def test_read_only_resume_touches_checkout_under_allocation_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    goalflight_ledger.write_record(
        {
            "dispatch_id": "readonly-parent",
            "state": "blocked",
            "worker_cwd": str(checkout),
            "worktree_path": str(checkout),
            "worktree_base": base,
        }
    )
    held: list[bool] = []
    real_lock = goalflight_worktree_pool._read_only_allocation_lock

    @contextlib.contextmanager
    def observed_lock(project_root: Path, **kwargs):
        with real_lock(project_root, **kwargs):
            held.append(True)
            try:
                yield
            finally:
                held.pop()

    real_utime = goalflight_dispatch.os.utime

    def checked_utime(*args, **kwargs):
        assert held, "resume protection must hold the allocation lock while touching"
        return real_utime(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_allocation_lock", observed_lock
    )
    monkeypatch.setattr(goalflight_dispatch.os, "utime", checked_utime)
    args = SimpleNamespace(
        parent_dispatch_id="readonly-parent",
        dispatch_id="readonly-child",
        agent="codex",
        shape="bash",
        read_only=True,
        cwd=str(checkout),
    )

    goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
    assert args._worktree_path == str(checkout)


def test_read_only_resume_rejects_dirty_checkout_after_preparation(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    checkout, _selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "readonly-dirty-parent",
        "state": "blocked",
        "terminal_state": "blocked",
        "project_root": str(repo),
        "worker_cwd": str(checkout),
        "worktree_path": str(checkout),
        "worktree_base": base,
    }
    goalflight_ledger.write_record(record)
    args = SimpleNamespace(
        parent_dispatch_id="readonly-dirty-parent",
        dispatch_id="readonly-dirty-child",
        agent="codex",
        shape="bash",
        read_only=True,
        cwd=str(checkout),
    )

    goalflight_dispatch._prepare_read_only_resume_binding(args, repo)
    (checkout / "late-untracked.txt").write_text("changed after preparation\n")

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="read-only resume checkout .* is not clean",
    ):
        goalflight_dispatch._revalidate_read_only_resume_worktree(
            args,
            resume_plan={"source": {"record": record}},
        )


def test_occupancy_refusal_releases_bound_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    args = SimpleNamespace(
        agent="test-dispatch",
        project_root=str(repo),
        cwd=None,
        worktree="HEAD",
        worktree_root=None,
        dispatch_id="occupancy-refused",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        from_queue=False,
        capacity_wait_s=0,
        dispatch_warnings=[],
        _worktree_seat=None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_incumbent_reason",
        lambda _args: ("live incumbent", None, "starting"),
    )

    with pytest.raises(goalflight_dispatch.DispatchUsageError, match="live incumbent"):
        goalflight_dispatch._admit_dispatch_worktree(args)
    assert args._worktree_seat is None

    record_finished_holder("occupancy-refused")
    _rewrite_test_seat_lock_identity_dead(repo, "s-1")
    replacement = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "after-occupancy-refusal"
    )
    replacement.release()
@pytest.mark.parametrize("legacy", [False, True], ids=["recorded", "legacy"])
@pytest.mark.parametrize("read_only", [False, True], ids=["writable", "read-only"])
def test_resume_refuses_exact_seat_on_foreign_branch_before_skip_reset_launch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    legacy: bool,
    read_only: bool,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(tmp_path / "dispatch"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent"
    child_id = "resume-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    recorded_head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", "worktree/foreign", recorded_head)
    _git(seat, "checkout", "worktree/foreign")
    parent.release()
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "grok-code",
        "engine": "grok",
        "shape": "bash",
        "state": "blocked",
        "terminal_state": "blocked",
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": f"worktree/{parent_id}",
        "worktree_head": recorded_head,
        "engine_session_id": "00000000-0000-4000-8000-000000000033",
        "dispatch_argv": [
            "--agent",
            "grok-code",
            "--shape",
            "bash",
            "--cwd",
            str(seat),
        ],
    }
    if read_only:
        record["dispatch_argv"].append("--read-only")
    if legacy:
        record.pop("worktree_branch")
        record.pop("worktree_head")
    goalflight_ledger.write_record(record)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue the worker.\n", encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(goalflight_dispatch, "grok_selected_account", lambda _args: None)
    launched: list[list[str]] = []
    monkeypatch.setattr(
        goalflight_dispatch,
        "main",
        lambda argv=None, **_kwargs: launched.append(list(argv or [])) or 0,
    )

    assert goalflight_dispatch._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64
    error = capsys.readouterr().err
    assert "actual branch worktree/foreign" in error
    assert f"expected branch worktree/{parent_id}" in error
    if not legacy:
        assert recorded_head in error
    assert launched == []


def test_read_only_resume_revalidates_after_capacity_wait_before_launch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "codex-state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journal"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "readonly-capacity-parent"
    child_id = "readonly-capacity-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    recorded_head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", "worktree/readonly-foreign", recorded_head)
    parent.release()
    account = "readonly-capacity-seat"
    session_id = "00000000-0000-4000-8000-000000000033"
    _write_grok_resume_source(account, seat, session_id)
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "grok-code",
        "engine": "grok",
        "shape": "bash",
        "account": account,
        "effective_account": account,
        "state": "blocked",
        "terminal_state": "blocked",
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": f"worktree/{parent_id}",
        "worktree_head": recorded_head,
        "engine_session_id": session_id,
        "dispatch_argv": [
            "--agent",
            "grok-code",
            "--shape",
            "bash",
            "--cwd",
            str(seat),
            "--read-only",
        ],
    }
    goalflight_ledger.write_record(record)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue the worker.\n", encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    queue_dir = tmp_path / "state" / "dispatch-queue"
    queue_dir.mkdir(parents=True)
    claim = queue_dir / f"{child_id}.json.claimed-1"
    queue_token = "readonly-capacity-queue-token"
    claim.write_text(
        json.dumps(
            {
                "schema": goalflight_dispatch.DISPATCH_QUEUE_SCHEMA,
                "dispatch_id": child_id,
                "dispatch_argv": [
                    "--agent",
                    "grok-code",
                    "--shape",
                    "bash",
                    "--cwd",
                    str(seat),
                    "--read-only",
                ],
                "queue_launch_token": queue_token,
                "created_at": goalflight_ledger.utc_now(),
                "project_root": str(repo),
                "request": {"cwd": str(seat), "tail": str(tmp_path / "tail")},
            }
        ),
        encoding="utf-8",
    )

    def acquire_capacity(*_args, **_kwargs):
        _git(seat, "checkout", "worktree/readonly-foreign")
        return "lease-readonly-capacity"

    monkeypatch.setattr(goalflight_dispatch, "_account_engine", lambda _agent: None)
    monkeypatch.setattr(goalflight_dispatch, "_validate_before_side_effects", lambda *_a, **_k: {})
    monkeypatch.setattr(goalflight_dispatch, "_validate_os_sandbox_boundary", lambda _args: None)
    monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda _args: {})
    monkeypatch.setattr(goalflight_dispatch, "_wrap_grok_read_only_os_sandbox", lambda argv, _args: argv)
    monkeypatch.setattr(goalflight_dispatch, "_acquire_capacity", acquire_capacity)
    monkeypatch.setattr(
        goalflight_dispatch.goalflight_capacity,
        "mark_lease_spawning",
        lambda _lease_id: True,
    )
    monkeypatch.setattr(
        goalflight_dispatch.goalflight_capacity,
        "mark_lease_spawn_failed",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(goalflight_dispatch, "_stamp_controller_session", lambda *_a, **_k: {})
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_controller_registration",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr(goalflight_dispatch, "_reap_quota_stuck_before_bash_launch", lambda: None)
    def nonpersisting_record_ledger(*_args, **_kwargs):
        return None

    setattr(
        nonpersisting_record_ledger,
        "_goalflight_nonpersisting_seam",
        True,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_record_ledger",
        nonpersisting_record_ledger,
    )
    monkeypatch.setattr(goalflight_dispatch, "_finish_ledger", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_release_capacity", lambda *_a, **_k: None)
    monkeypatch.setattr(
        goalflight_dispatch.goalflight_cursor,
        "cleanup_dispatch_data",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_attempt_claiming_worker_argv",
        lambda _root, _dispatch_id, argv: (argv, False),
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_materialize_steer_prompt",
        lambda path, *_a, **_k: Path(path),
    )
    real_main = goalflight_dispatch.main

    def main_with_queue_claim(argv=None, **kwargs):
        resume_plan = kwargs["resume_plan"]
        resume_plan["args"].from_queue = True
        resume_plan["args"].queue_claim_path = str(claim)
        resume_plan["args"].queue_launch_token = queue_token
        return real_main(argv, **kwargs)

    monkeypatch.setattr(goalflight_dispatch, "main", main_with_queue_claim)
    spawned: list[object] = []
    monkeypatch.setattr(
        goalflight_dispatch,
        "_spawn_daemonized_process",
        lambda *_a, **_k: spawned.append(True) or 42001,
    )

    assert goalflight_dispatch._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64
    error = capsys.readouterr().err
    assert "actual branch worktree/readonly-foreign" in error
    assert f"expected branch worktree/{parent_id}" in error
    assert spawned == []
    restored_entry = json.loads(claim.read_text(encoding="utf-8"))
    assert not restored_entry.get("queue_worker_spawn_intent")
    for key in (
        "queue_launch_started",
        "queue_launch_started_at",
        "queue_launcher_pid",
        "queue_launcher_identity",
    ):
        restored_entry.pop(key, None)
    claim.write_text(json.dumps(restored_entry), encoding="utf-8")
    restored, _decision = goalflight_dispatch._bounded_restore_claim(
        claim, restored_entry, queue_dir
    )
    assert restored is True
    assert (queue_dir / f"{child_id}.json").exists()
    assert not claim.exists()


def test_resume_validates_unmanaged_git_checkout_identity_and_head(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    checkout = tmp_path / "readonly-checkout"
    _git(repo, "worktree", "add", "--detach", str(checkout), "HEAD")
    head = _git(repo, "rev-parse", "HEAD")
    record = {"project_root": str(repo), "worktree_base": head}

    goalflight_dispatch._validate_resume_worktree_source(
        "unmanaged-resume", record, checkout
    )
    _git(checkout, "checkout", "-b", "foreign")
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match=r"actual branch foreign.*expected branch HEAD",
    ):
        goalflight_dispatch._validate_resume_worktree_source(
            "unmanaged-resume", record, checkout
        )


def test_resume_in_place_accepts_recorded_linked_worktree_without_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    linked = tmp_path / "linked"
    _git(repo, "worktree", "add", "--detach", str(linked), "HEAD")
    monkeypatch.chdir(repo)

    args = SimpleNamespace(
        worktree=None,
        parent_dispatch_id="in-place-parent",
        dispatch_id="in-place-child",
        cwd=str(linked),
        skip_seat_reset=True,
        in_place=True,
        controller_label=None,
        _worktree_seat=None,
    )

    assert goalflight_dispatch._bind_dispatch_worktree(args) is None
    assert args._worktree_seat is None
    assert Path(args.cwd).resolve() == linked.resolve()
    assert not (repo / "worktrees").exists()

    args.skip_seat_reset = False
    with pytest.raises(goalflight_worktree_pool.WorktreeCwdRefused):
        goalflight_dispatch._bind_dispatch_worktree(args)

    other_root = tmp_path / "other"
    other_root.mkdir()
    other_repo = _make_repo(other_root)
    args.cwd = str(other_repo)
    args.skip_seat_reset = True
    monkeypatch.setattr(goalflight_dispatch, "_project_root", lambda _args: repo)
    with pytest.raises(goalflight_worktree_pool.WorktreeCwdRefused):
        goalflight_dispatch._bind_dispatch_worktree(args)


def test_resume_refuses_a_recorded_seat_reclaimed_by_another_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    finish_seat_holder(parent)
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-parent",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": "worktree/resume-parent",
            "worktree_head": _git(repo, "rev-parse", "worktree/resume-parent"),
        }
    )
    try:
        args.capacity_wait_s = 0.05
        # A pinned seat waits through the positive budget before refusing.
        clock = _drive_dispatch_deadline(monkeypatch)
        bind_probes = _record_bind_probe_durations(monkeypatch)
        with pytest.raises(
            goalflight_dispatch.DispatchUsageError,
            match=r"worktree seat s-1; wait for a seat: holder=reclaimer;.*holder_liveness=unknown",
        ):
            goalflight_dispatch._admit_dispatch_worktree(args)
        assert len(bind_probes) == 2
        assert len(clock.requested_sleeps) == 1
        assert sum(clock.requested_sleeps) == pytest.approx(args.capacity_wait_s)
        assert sum(clock.requested_sleeps) <= args.capacity_wait_s
        assert clock.elapsed == pytest.approx(args.capacity_wait_s)
    finally:
        reclaimer.release()

    _write_seat_holder_record(
        "reclaimer",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id="resume-parent",
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path == seat
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            "worktree/resume-parent"
        )
        assert _git(seat, "rev-parse", "HEAD") == _git(
            repo, "rev-parse", "worktree/resume-parent"
        )
    finally:
        resumed.release()


def test_resume_reattaches_terminal_same_tip_and_preserves_seat_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, seat)

    first_resume = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "resume-one",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    first_resume.release()
    _write_terminal_seat_record(
        "resume-one", repo, seat, parent_dispatch_id="resume-parent"
    )
    (repo / ".git" / "info" / "exclude").write_text(
        "ignored-output/\n", encoding="utf-8"
    )
    ignored_file = seat / "ignored-output" / "result.txt"
    ignored_file.parent.mkdir()
    ignored_file.write_text("keep ignored\n", encoding="utf-8")
    dirty_file = seat / "non-parent-terminal-dirty.txt"
    dirty_file.write_text("leave the unrelated terminal checkout intact\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-two",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=0.2,
    )
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path == seat
        assert _lock_dispatch_id(lock_path) == args.dispatch_id
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == (
            "leave the unrelated terminal checkout intact\n"
        )
        assert ignored_file.read_text(encoding="utf-8") == "keep ignored\n"
    finally:
        resumed.release()


def test_resume_uses_recovery_pin_without_terminal_holder_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    finish_seat_holder(parent)
    _write_terminal_seat_record("resume-parent", repo, seat)
    unresolved = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "missing-row",
        occupy_path=seat,
        expected_prior_dispatch_id="resume-parent",
    )
    unresolved.release()

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=600,
    )
    clock = _drive_dispatch_deadline(monkeypatch)
    bind_probes = _record_bind_probe_durations(monkeypatch)
    resumed = goalflight_dispatch._admit_dispatch_worktree(args)
    try:
        assert resumed is not None
        assert _git(resumed.path, "rev-parse", "HEAD") == _git(
            repo, "rev-parse", "worktree/resume-parent"
        )
    finally:
        if resumed is not None:
            resumed.release()
    assert clock.requested_sleeps == []
    assert sum(clock.requested_sleeps) <= args.capacity_wait_s
    assert len(bind_probes) == 1


def test_resume_parent_validation_rejects_unreadable_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unreadable(_parent: str):
        return {"state": "unreadable"}

    monkeypatch.setattr(goalflight_ledger, "read_record", unreadable)
    assert not goalflight_dispatch._resume_parent_is_terminal_and_exited(
        "resume-parent"
    )


def test_resume_unresolvable_lineage_holder_never_reuses_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "unresolvable-holder",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
        }
    )
    assert not goalflight_dispatch._resume_parent_is_terminal_and_exited(
        "unresolvable-holder"
    )


def test_resume_never_steals_live_holder_in_same_lineage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    seat = parent.path
    finish_seat_holder(parent)
    _write_terminal_seat_record("resume-parent", repo, seat)
    live = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "resume-one",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    identity = goalflight_worktree_pool.goalflight_compat.process_start_identity(
        os.getpid()
    )
    assert identity and identity.get("start_token")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-one",
            "parent_dispatch_id": "resume-parent",
            "state": "running",
            "project_root": str(repo),
            "worker_pid": os.getpid(),
            "worker_identity": identity,
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
            "worktree_id": seat.name,
            "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
            "worktree_head": _git(seat, "rev-parse", "HEAD"),
        }
    )

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-two",
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=0.05,
    )
    # The pinned-seat retry sleeps min(0.05, remaining) at goalflight_dispatch.py:4181,
    # so one 50 ms budget gives one retry before the final refusal probe.
    clock = _drive_dispatch_deadline(monkeypatch)
    bind_probes = _record_bind_probe_durations(monkeypatch)
    flock_operations = _record_flock_operations(monkeypatch)
    try:
        with pytest.raises(
            goalflight_dispatch.DispatchUsageError,
            match=r"worktree seat s-1; wait for a seat: holder=resume-one;.*holder_liveness=live",
        ):
            goalflight_dispatch._admit_dispatch_worktree(args)
        assert len(bind_probes) == 2
        _assert_nonblocking_flock_operations(flock_operations)
        assert len(clock.requested_sleeps) == 1
        assert sum(clock.requested_sleeps) == pytest.approx(args.capacity_wait_s)
        assert sum(clock.requested_sleeps) <= args.capacity_wait_s
        assert clock.elapsed == pytest.approx(args.capacity_wait_s)
    finally:
        live.release()


@pytest.mark.parametrize("use_resume_context", [False, True])
def test_resume_ignores_broken_codex_lineage_with_different_valid_session(
    tmp_path: Path,
    use_resume_context: bool,
) -> None:
    source_parent = tmp_path / "source"
    source_parent.mkdir()
    repo = _make_repo(source_parent)
    session_id = "00000000-0000-4000-8000-000000000025"
    source = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "resume-source",
        "agent": "codex",
        "engine": "codex",
        "state": "complete",
        "terminal_state": "complete",
        "project_root": str(repo),
        "codex_session_id": session_id,
    }
    unrelated = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "unrelated-live-candidate",
        "parent_dispatch_id": "example-resume-1",
        "agent": "codex",
        "engine": "codex",
        "state": "running",
        "project_root": str(repo),
        "codex_session_id": "00000000-0000-4000-8000-000000000024",
    }
    goalflight_ledger.write_record(source)
    goalflight_ledger.write_record(unrelated)

    def assert_resume_is_not_poisoned() -> None:
        records = goalflight_ledger.read_records()
        resume_context = (
            goalflight_dispatch._resume_validation_context(records)
            if use_resume_context else None
        )
        goalflight_dispatch._assert_no_nonterminal_codex_resume_child(
            dispatch_id="resume-source",
            session_id=session_id,
            resume_context=resume_context,
        )

    assert_resume_is_not_poisoned()


@pytest.mark.parametrize("candidate_session_id", [None, "not-a-session"])
@pytest.mark.parametrize("use_resume_context", [False, True])
def test_resume_fails_closed_for_broken_lineage_without_valid_session(
    tmp_path: Path,
    candidate_session_id: str | None,
    use_resume_context: bool,
) -> None:
    source_parent = tmp_path / "source"
    source_parent.mkdir()
    repo = _make_repo(source_parent)
    session_id = "00000000-0000-4000-8000-000000000025"
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-source",
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "project_root": str(repo),
            "codex_session_id": session_id,
        }
    )
    candidate = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "unknown-session-candidate",
        "parent_dispatch_id": "missing-ancestor",
        "agent": "codex",
        "engine": "codex",
        "state": "running",
        "project_root": str(repo),
    }
    if candidate_session_id is not None:
        candidate["codex_session_id"] = candidate_session_id
    goalflight_ledger.write_record(candidate)
    records = goalflight_ledger.read_records()
    resume_context = (
        goalflight_dispatch._resume_validation_context(records)
        if use_resume_context else None
    )

    with pytest.raises(
        (goalflight_worktree_pool.WorktreeCwdRefused,
         goalflight_dispatch.DispatchUsageError),
        match="missing or unreadable lineage ancestor",
    ):
        goalflight_dispatch._assert_no_nonterminal_codex_resume_child(
            dispatch_id="resume-source",
            session_id=session_id,
            resume_context=resume_context,
        )


@pytest.mark.parametrize("use_resume_context", [False, True])
def test_resume_still_blocks_broken_codex_candidate_with_same_session(
    tmp_path: Path,
    use_resume_context: bool,
) -> None:
    source_parent = tmp_path / "source"
    source_parent.mkdir()
    repo = _make_repo(source_parent)
    other_parent = tmp_path / "other"
    other_parent.mkdir()
    other_repo = _make_repo(other_parent)
    session_id = "00000000-0000-4000-8000-000000000025"
    source = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "resume-source",
        "agent": "codex",
        "engine": "codex",
        "state": "complete",
        "terminal_state": "complete",
        "project_root": str(repo),
        "codex_session_id": session_id,
    }
    candidate = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": "same-session-candidate",
        "parent_dispatch_id": "missing-ancestor",
        "agent": "codex",
        "engine": "codex",
        "state": "running",
        "project_root": str(other_repo),
        "codex_session_id": session_id,
    }
    goalflight_ledger.write_record(source)
    goalflight_ledger.write_record(candidate)
    records = goalflight_ledger.read_records()
    resume_context = (
        goalflight_dispatch._resume_validation_context(records)
        if use_resume_context else None
    )

    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="already has non-terminal resume child same-session-candidate",
    ):
        goalflight_dispatch._assert_no_nonterminal_codex_resume_child(
            dispatch_id="resume-source",
            session_id=session_id,
            resume_context=resume_context,
        )


def test_worktree_wait_announces_retry_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cwd = tmp_path / "s-1"
    cwd.mkdir()
    args = SimpleNamespace(
        cwd=str(cwd),
        parent_dispatch_id="expected-parent",
        worktree_pin_holder=None,
        capacity_wait_s=1,
        tail=str(tmp_path / "dispatch.tail"),
        dispatch_warnings=[],
        _worktree_occupancy_checked_path=str(cwd.resolve()),
        _worktree_occupancy_warning=None,
        _worktree_seat=None,
        in_place=True,
    )
    attempts = 0

    def bind(_args):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise goalflight_worktree_pool.WorktreeSeatUnavailable(
                "worktree s-1 is held: s-1=current-holder"
            )
        return None

    monkeypatch.setattr(goalflight_dispatch, "_bind_dispatch_worktree", bind)
    monkeypatch.setattr(goalflight_dispatch.time, "sleep", lambda _seconds: None)

    try:
        assert goalflight_dispatch._admit_dispatch_worktree(args) is None
        notice = capsys.readouterr().err
        assert "waiting for worktree seat s-1" in notice
        assert "current_holder=current-holder" in notice
        assert "expected_holder=expected-parent" in notice
        assert "deadline=" in notice
        assert "waiting for worktree seat s-1" in (
            tmp_path / "dispatch.tail"
        ).read_text(encoding="utf-8")
    finally:
        goalflight_dispatch._release_worktree_occupancy_lock(args)


def test_capacity_lease_signal_guard_releases_on_operator_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    installed: dict[int, object] = {}
    signal_calls: list[tuple[int, object]] = []
    released: list[tuple[str, str, str]] = []

    def fake_signal(signum: int, handler: object) -> object:
        signal_calls.append((signum, handler))
        installed.setdefault(signum, handler)
        return signal.SIG_DFL

    monkeypatch.setattr(goalflight_dispatch.signal, "signal", fake_signal)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_release_capacity",
        lambda lease_id, state, reason: released.append((lease_id, state, reason)),
    )

    restore = goalflight_dispatch._install_capacity_lease_signal_guard("lease-1")
    assert restore is not None
    for signum in (signal.SIGTERM, signal.SIGINT):
        with pytest.raises(SystemExit) as exc_info:
            installed[signum](signum, None)
        assert exc_info.value.code == 128 + signum

    assert released == [
        ("lease-1", "failed", "signal-SIGTERM"),
        ("lease-1", "failed", "signal-SIGINT"),
    ]
    restore()
    assert len(signal_calls) == 4


def test_resume_unknown_lock_refuses_before_replacement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(tmp_path / "dispatch"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-unknown-parent"
    child_id = "resume-unknown-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(repo, "rev-parse", "worktree/resume-unknown-parent")
    parent.release()
    goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name).write_text(
        "\n", encoding="utf-8"
    )
    session_id = "00000000-0000-4000-8000-000000000034"
    _write_grok_resume_source("old-seat", seat, session_id)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "agent": "grok-code",
            "engine": "grok",
            "shape": "bash",
            "account": "old-seat",
            "effective_account": "old-seat",
            "engine_session_id": session_id,
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": "worktree/resume-unknown-parent",
            "worktree_head": head,
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--shape",
                "bash",
                "--cwd",
                str(seat),
                "--worktree",
                "HEAD",
                "--account",
                "old-seat",
            ],
        }
    )
    prompt = tmp_path / "resume-unknown.md"
    prompt.write_text("Continue without resetting the seat.\n", encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda _args: {})
    monkeypatch.setattr(goalflight_dispatch, "_acquire_capacity", lambda *_a, **_k: "lease-unknown")
    monkeypatch.setattr(goalflight_dispatch, "_release_capacity", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_stamp_controller_session", lambda *_a, **_k: {})
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_controller_registration",
        lambda *_a, **_k: None,
    )
    monkeypatch.setattr(goalflight_dispatch, "_reap_quota_stuck_before_bash_launch", lambda: None)
    monkeypatch.setattr(goalflight_dispatch, "_mark_queue_claim_launch_started", lambda _args: None)

    rc = goalflight_dispatch._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--account",
            "old-seat",
            "--unregistered-forced",
        ]
    )

    assert rc == 2
    assert "unknown ownership" in capsys.readouterr().err
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        "worktree/resume-unknown-parent"
    )
    assert (seat / "tracked.txt").read_text(encoding="utf-8") == "base\n"


def test_resume_reseats_a_recycled_worktree_on_the_parent_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    committed_head = _commit_in(old_seat, "worker committed before stopping")
    assert committed_head != recorded_head
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, old_seat)
    _rewrite_test_seat_lock_identity_dead(repo, old_seat.name)
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "resume-parent-other"
    )
    parent.release()
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    try:
        _assert_pinned_resume_refusal(
            args, repo, old_seat, "resume-parent-other", monkeypatch
        )
        assert _git(old_seat, "rev-parse", "HEAD") != committed_head
    finally:
        reclaimer.release()


def test_resume_recycled_branch_divergence_is_refused_before_new_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, old_seat)
    blob = subprocess.run(
        ["git", "hash-object", "-w", "--stdin"],
        cwd=str(repo),
        input="diverged\n",
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    ).stdout.strip()
    tree = subprocess.run(
        ["git", "mktree"],
        cwd=str(repo),
        input=f"100644 blob {blob}\tdiverged.txt\n",
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    ).stdout.strip()
    diverged = _git(repo, "commit-tree", tree)
    _git(
        repo,
        "update-ref",
        "refs/heads/worktree/resume-parent",
        diverged,
        recorded_head,
    )
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "reclaimer",
        occupy_path=old_seat,
        reset=False,
        expected_prior_dispatch_id="resume-parent",
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused,
            match=r"branch worktree/resume-parent diverged",
        ):
            goalflight_dispatch._admit_dispatch_worktree(args)
        assert not (old_seat.parent / "s-2").exists()
    finally:
        reclaimer.release()


def test_resume_recycled_branch_accepts_root_resume_lineage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    root = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-root")
    old_seat = root.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-root")
    root.release()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-root",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
        }
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-child",
            "parent_dispatch_id": "resume-root",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(old_seat),
            "worktree_id": old_seat.name,
            "worktree_path": str(old_seat),
            "worktree_branch": "worktree/resume-root",
            "worktree_head": recorded_head,
        }
    )
    _rewrite_test_seat_lock_identity_dead(repo, old_seat.name)
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-child",
        dispatch_id="resume-grandchild",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    try:
        _assert_pinned_resume_refusal(args, repo, old_seat, "reclaimer", monkeypatch)
    finally:
        reclaimer.release()


@pytest.mark.parametrize(
    "case, expected",
    [
        ("cycle", "lineage cycle"),
        ("missing", "missing or unreadable lineage ancestor"),
        ("missing-project-root", "missing a project root"),
    ],
)
def test_resume_rejects_inconsistent_lineage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    expected: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)

    def record(dispatch_id: str, *, parent: str | None = None, root: Path = repo, branch: str | None = None) -> dict:
        value = {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(root),
        }
        if parent:
            value["parent_dispatch_id"] = parent
        if branch:
            value["worktree_branch"] = branch
        return value

    if case == "cycle":
        goalflight_ledger.write_record(record("lineage-child", parent="lineage-root"))
        goalflight_ledger.write_record(record("lineage-root", parent="lineage-child"))
    elif case == "missing":
        goalflight_ledger.write_record(record("lineage-child", parent="missing"))
    elif case == "missing-project-root":
        goalflight_ledger.write_record(record("lineage-child", parent="lineage-root"))
        root_record = record("lineage-root")
        root_record.pop("project_root")
        goalflight_ledger.write_record(root_record)
    else:
        goalflight_ledger.write_record(
            record("lineage-child", parent="lineage-root")
        )
        goalflight_ledger.write_record(
            record("lineage-root", branch="worktree/not-the-root")
        )

    with pytest.raises(goalflight_worktree_pool.WorktreeCwdRefused, match=expected):
        goalflight_dispatch._resume_lineage_dispatch_ids("lineage-child")


@pytest.mark.parametrize(
    "case, expected",
    [
        ("different-project-root", "different project root"),
        ("wrong-root-branch", "does not belong to root dispatch lineage-root"),
    ],
)
def test_resume_command_rejects_inconsistent_lineage_before_side_effects(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    case: str,
    expected: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(tmp_path / "dispatch"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "lineage-parent"
    root_id = "lineage-root"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(repo, "rev-parse", f"worktree/{parent_id}")
    parent.release()
    if case == "different-project-root":
        other_root = tmp_path / "other"
        other_root.mkdir()
        root_project = _make_repo(other_root)
        root_branch = f"worktree/{root_id}"
    else:
        root_project = repo
        root_branch = "worktree/not-the-root"
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": root_id,
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(root_project),
            "worktree_branch": root_branch,
        }
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "parent_dispatch_id": root_id,
            "agent": "grok-code",
            "engine": "grok",
            "shape": "bash",
            "account": "default",
            "engine_session_id": "00000000-0000-4000-8000-000000000034",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_branch": f"worktree/{root_id}",
            "worktree_head": head,
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--shape",
                "bash",
                "--cwd",
                str(seat),
                "--worktree",
                "HEAD",
            ],
        }
    )
    prompt = tmp_path / "lineage-resume.md"
    prompt.write_text("Continue the existing worker.\n", encoding="utf-8")
    child_id = f"{case}-resume-child"
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(goalflight_dispatch, "_validate_before_side_effects", lambda *_args: {})
    monkeypatch.setattr(goalflight_dispatch, "grok_selected_account", lambda _args: None)

    assert goalflight_dispatch._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64
    assert expected in capsys.readouterr().err
    assert not goalflight_ledger.record_path(child_id).exists()
    assert not (
        goalflight_dispatch._dispatch_base_dir() / ".dispatch-ids" / f"{child_id}.json"
    ).exists()


@pytest.mark.parametrize("reclaimed_for", ["resume-parent", "other-parent"])
def test_resume_recycled_dirty_state_uses_reclaim_owner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reclaimed_for: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    (old_seat / "tracked.txt").write_text("parent tracked work\n", encoding="utf-8")
    (old_seat / "unfinished.txt").write_text("preserve this\n", encoding="utf-8")
    parent.release()
    record_finished_holder("resume-parent")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    assert reclaimer.quarantine_branch
    stash = _seat_payload_stash(old_seat, "resume-parent")
    assert (stash / "payload" / "unfinished.txt").read_text(encoding="utf-8") == (
        "preserve this\n"
    )
    if reclaimed_for == "other-parent":
        _git(repo, "update-ref", "-d", f"refs/heads/{reclaimer.quarantine_branch}")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-parent",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(old_seat),
            "worktree_path": str(old_seat),
            "worktree_branch": "worktree/resume-parent",
            "worktree_head": recorded_head,
        }
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "reclaimer",
            "agent": "codex",
            "engine": "codex",
            "state": "starting",
            "terminal_state": "unknown",
            "project_root": str(repo),
            "worker_cwd": str(old_seat),
            "worktree_path": str(old_seat),
            "worktree_quarantine_ref": reclaimer.quarantine_branch,
            "worktree_reclaimed_dispatch_id": reclaimed_for,
        }
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    try:
        if reclaimed_for == "other-parent":
            with pytest.raises(goalflight_dispatch.DispatchUsageError):
                goalflight_dispatch._admit_dispatch_worktree(args)
            parent_record = goalflight_ledger.read_record("resume-parent")
            assert parent_record is not None
            assert not parent_record.get("worktree_quarantine_ref")
            assert not (old_seat.parent / "s-2").exists()
        else:
            _assert_pinned_resume_refusal(
                args, repo, old_seat, "reclaimer", monkeypatch
            )
        assert (old_seat / "unfinished.txt").exists() is False
    finally:
        reclaimer.release()


def test_resume_restores_recycled_dirty_tree_in_place_without_moving_refs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    original_head = _git(seat, "rev-parse", "HEAD")
    tracked_bytes = b"dirty\x00tracked\r\n"
    untracked_bytes = b"new\x00untracked\xff\n"
    (seat / "tracked.txt").write_bytes(tracked_bytes)
    untracked = seat / "new-directory" / "untracked.bin"
    untracked.parent.mkdir()
    untracked.write_bytes(untracked_bytes)
    original_status = _git(
        seat, "status", "--porcelain=v1", "-z", "--untracked-files=all"
    )
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00+00:00",
    )

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    assert reclaimer.path == seat
    assert reclaimer.keep_ref
    assert reclaimer.quarantine_branch
    assert reclaimer.reclaimed_dispatch_id == parent_id
    quarantine_ref = f"refs/heads/{reclaimer.quarantine_branch}"
    keep_oid = _git(repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}")
    quarantine_oid = _git(repo, "rev-parse", "--verify", f"{quarantine_ref}^{{commit}}")
    _write_seat_holder_record(
        "reclaimer",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path == seat
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{parent_id}"
        )
        assert _git(seat, "rev-parse", "HEAD") == original_head
        assert (seat / "tracked.txt").read_bytes() == tracked_bytes
        assert untracked.read_bytes() == untracked_bytes
        assert _git(seat, "status", "--porcelain=v1", "-z", "--untracked-files=all") == (
            original_status
        )
        assert _git(repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}") == keep_oid
        assert _git(repo, "rev-parse", "--verify", f"{quarantine_ref}^{{commit}}") == quarantine_oid
        assert not (seat.parent / "s-2").exists()
    finally:
        resumed.release()


def test_resume_uses_child_row_refs_and_ignores_lineage_snapshots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    root_id = "resume-root"
    parent_id = "resume-child"
    root = goalflight_worktree_pool.acquire_worktree_seat(repo, root_id)
    seat = root.path
    original_head = _git(seat, "rev-parse", "HEAD")
    root.release()
    _write_seat_holder_record(
        root_id,
        repo,
        root,
        state="complete",
        ended_at="2026-01-01T00:00:00+00:00",
    )

    stale_keep_ref = f"refs/goalflight/keep/{root_id}/head"
    stale_quarantine_ref = (
        f"refs/heads/goalflight/quarantine/s-1-{root_id}-"
        "20000101T000000000000Z"
    )
    (seat / "stale-snapshot.txt").write_text("old snapshot\n", encoding="utf-8")
    _git(seat, "add", "stale-snapshot.txt")
    stale_tree = _git(seat, "write-tree")
    stale_commit = _git(
        repo, "commit-tree", stale_tree, "-p", original_head, "-m", "stale snapshot"
    )
    _git(repo, "update-ref", stale_keep_ref, original_head)
    _git(repo, "update-ref", stale_quarantine_ref, stale_commit)
    _git(seat, "reset", "--hard", original_head)

    child = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        parent_id,
        base=original_head,
        branch=f"worktree/{root_id}",
        reset=False,
        occupy_path=seat,
        expected_prior_dispatch_id=root_id,
    )
    tracked_bytes = b"latest tracked\x00bytes\r\n"
    untracked_bytes = b"latest\x00untracked\xff\n"
    (seat / "tracked.txt").write_bytes(tracked_bytes)
    untracked = seat / "latest-directory" / "latest.bin"
    untracked.parent.mkdir()
    untracked.write_bytes(untracked_bytes)
    child.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        child,
        state="blocked",
        ended_at="2026-01-02T00:00:00+00:00",
        parent_dispatch_id=root_id,
    )

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    assert reclaimer.path == seat
    assert reclaimer.keep_ref
    assert reclaimer.quarantine_branch
    assert reclaimer.reclaimed_dispatch_id == parent_id
    current_quarantine_ref = f"refs/heads/{reclaimer.quarantine_branch}"
    current_keep_oid = _git(
        repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}"
    )
    current_quarantine_oid = _git(
        repo, "rev-parse", "--verify", f"{current_quarantine_ref}^{{commit}}"
    )
    stale_keep_oid = _git(repo, "rev-parse", "--verify", f"{stale_keep_ref}^{{commit}}")
    stale_quarantine_oid = _git(
        repo, "rev-parse", "--verify", f"{stale_quarantine_ref}^{{commit}}"
    )
    _write_seat_holder_record(
        "reclaimer",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()

    assert goalflight_dispatch._resume_recovery_refs_for_parent(
        repo, parent_id
    ) == [reclaimer.keep_ref, current_quarantine_ref]
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        "worktree/reclaimer"
    )
    assert _git(repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}") == current_keep_oid
    assert _git(repo, "rev-parse", "--verify", f"{current_quarantine_ref}^{{commit}}") == current_quarantine_oid
    assert _git(repo, "rev-parse", "--verify", f"{stale_keep_ref}^{{commit}}") == stale_keep_oid
    assert _git(repo, "rev-parse", "--verify", f"{stale_quarantine_ref}^{{commit}}") == stale_quarantine_oid


def test_resume_refuses_live_recycled_seat_and_names_recovery_refs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    original_head = _git(seat, "rev-parse", "HEAD")
    (seat / "tracked.txt").write_text("tracked parent work\n", encoding="utf-8")
    (seat / "unfinished.txt").write_text("keep in quarantine\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00+00:00",
    )

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    assert reclaimer.path == seat
    assert reclaimer.quarantine_branch
    stash = _seat_payload_stash(seat, parent_id)
    assert (stash / "payload" / "unfinished.txt").read_text(encoding="utf-8") == (
        "keep in quarantine\n"
    )
    quarantine_ref = f"refs/heads/{reclaimer.quarantine_branch}"
    keep_oid = _git(repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}")
    quarantine_oid = _git(repo, "rev-parse", "--verify", f"{quarantine_ref}^{{commit}}")
    _write_seat_holder_record(
        "reclaimer",
        repo,
        reclaimer,
        state="running",
        live=True,
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    lock_before = lock_path.read_bytes()
    current_branch = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    current_head = _git(seat, "rev-parse", "HEAD")
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=0.01,
    )

    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        message = str(exc_info.value)
        assert "holder=reclaimer" in message
        assert "flock_liveness=held" in message
        assert reclaimer.keep_ref in message
        assert quarantine_ref in message
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == current_branch
        assert _git(seat, "rev-parse", "HEAD") == current_head
        assert current_head != original_head or current_branch != f"worktree/{parent_id}"
        assert lock_path.read_bytes() == lock_before
        assert _git(repo, "rev-parse", "--verify", f"{reclaimer.keep_ref}^{{commit}}") == keep_oid
        assert _git(repo, "rev-parse", "--verify", f"{quarantine_ref}^{{commit}}") == quarantine_oid
        assert not (seat.parent / "s-2").exists()
    finally:
        reclaimer.release()


def test_resume_recycled_seat_restores_all_checkout_payload_by_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    (repo / ".git" / "info" / "exclude").write_text(
        "ignored-output/\n.venv/\n", encoding="utf-8"
    )
    parent_id = "resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    payloads = {
        "hardlink-a": b"linked payload\x00",
        "hardlink-b": b"linked payload\x00",
        ".venv/pyvenv.cfg": b"venv payload\n",
        "ignored-output/report.txt": b"ignored report\n",
        "unfinished.txt": b"untracked payload\n",
    }
    for relative, content in payloads.items():
        target = seat / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    seat_notes = seat / ".goal-flight" / "seat" / "local-note.txt"
    seat_notes.parent.mkdir(parents=True)
    seat_notes.write_text("preserve existing seat metadata\n", encoding="utf-8")
    (seat / "hardlink-b").unlink()
    os.link(seat / "hardlink-a", seat / "hardlink-b")
    (seat / "empty-nested" / "child").mkdir(parents=True)

    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "reclaimer",
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    reclaimer_payload = seat / "reclaimer-only.txt"
    reclaimer_payload.write_text("belongs to reclaimer\n", encoding="utf-8")
    reclaimer.release()
    _write_terminal_seat_record("reclaimer", repo, seat, parent_dispatch_id=parent_id)

    args = _resume_args(parent_id, "resume-child", repo, seat)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    resumed = goalflight_dispatch._resume_recycled_worktree_in_place(
        args,
        project_root=repo,
        parent_dispatch_id=parent_id,
        recovery_refs=[],
    )
    try:
        assert resumed.path == seat
        for relative, content in payloads.items():
            assert (seat / relative).read_bytes() == content
        assert (seat / "empty-nested" / "child").is_dir()
        assert (seat / "hardlink-a").stat().st_ino == (
            seat / "hardlink-b"
        ).stat().st_ino
        assert seat_notes.read_text(encoding="utf-8") == (
            "preserve existing seat metadata\n"
        )
        assert not reclaimer_payload.exists()
        reclaimer_stashes = list(
            goalflight_worktree_pool._seat_payload_stash_parent(seat).glob(
                "s-1-reclaimer-*"
            )
        )
        assert len(reclaimer_stashes) == 1
        assert (
            reclaimer_stashes[0] / "payload" / "reclaimer-only.txt"
        ).read_text(encoding="utf-8") == "belongs to reclaimer\n"
        assert not list(
            goalflight_worktree_pool._seat_payload_stash_parent(seat).glob(
                "s-1-resume-parent-*"
            )
        )
    finally:
        resumed.release()


def test_resume_payload_restore_accepts_ancestor_and_refuses_ambiguous_stashes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    ancestor_id = "lineage-ancestor"
    ancestor = goalflight_worktree_pool.acquire_worktree_seat(repo, ancestor_id)
    seat = ancestor.path
    (seat / "ancestor-work.txt").write_text("restore ancestor\n", encoding="utf-8")
    ancestor.release()
    _write_terminal_seat_record(ancestor_id, repo, seat)

    parent_id = "lineage-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        parent_id,
        occupy_path=seat,
        expected_prior_dispatch_id=ancestor_id,
    )
    stash = _seat_payload_stash(seat, ancestor_id)
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    duplicate = stash_parent / f"{seat.name}-{ancestor_id}-20261210T000000.000001Z"
    duplicate_payload = duplicate / "payload"
    duplicate_payload.mkdir(parents=True)
    (duplicate / "manifest.json").write_text(
        json.dumps({"owner": ancestor_id, "paths": ["duplicate.txt"]}) + "\n",
        encoding="utf-8",
    )
    lock_file = parent._lock_file
    assert lock_file is not None
    owners = ["resume-child", parent_id, ancestor_id]

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatPayloadMoveRefused,
            match="multiple seat payload stashes",
        ):
            goalflight_worktree_pool._restore_seat_payload_for_owner(
                repo,
                seat,
                owners=owners,
                lock_file=lock_file,
                dispatch_id="resume-child",
                controller_label=None,
            )
        assert (stash / "payload" / "ancestor-work.txt").read_text(
            encoding="utf-8"
        ) == "restore ancestor\n"
        assert not (seat / "ancestor-work.txt").exists()

        shutil.rmtree(duplicate)
        restored = goalflight_worktree_pool._restore_seat_payload_for_owner(
            repo,
            seat,
            owners=owners,
            lock_file=lock_file,
            dispatch_id="resume-child",
            controller_label=None,
        )
        assert restored == stash
        assert (seat / "ancestor-work.txt").read_text(encoding="utf-8") == (
            "restore ancestor\n"
        )
        assert not stash.exists()
        assert goalflight_worktree_pool._lock_metadata(lock_file).get(
            "reconciliation_required"
        ) is not True
    finally:
        parent.release()


def test_fresh_reset_stashes_complete_previous_occupant_payload(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    (repo / ".git" / "info" / "exclude").write_text(
        "ignored-output/\n.venv/\n", encoding="utf-8"
    )
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, "fresh-prior")
    seat = prior.path
    payloads = {
        "hardlink-a": b"linked payload\x00",
        "hardlink-b": b"linked payload\x00",
        ".venv/pyvenv.cfg": b"venv payload\n",
        "ignored-output/report.txt": b"ignored report\n",
        "unfinished.txt": b"recover this\n",
    }
    for relative, content in payloads.items():
        target = seat / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    seat_notes = seat / ".goal-flight" / "seat" / "local-note.txt"
    seat_notes.parent.mkdir(parents=True)
    seat_notes.write_text("preserve existing seat metadata\n", encoding="utf-8")
    (seat / "hardlink-b").unlink()
    os.link(seat / "hardlink-a", seat / "hardlink-b")
    empty_dir = seat / "empty-nested" / "child"
    empty_dir.mkdir(parents=True)
    prior.release()
    _write_terminal_seat_record("fresh-prior", repo, seat)

    args = SimpleNamespace(
        skip_seat_reset=False,
        parent_dispatch_id=None,
        dispatch_id="fresh-child",
        project_root=str(repo),
        cwd=str(seat),
        in_place=False,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )
    before_reset = goalflight_dispatch._worktree_occupancy_before_reset(args)
    with caplog.at_level("WARNING"):
        fresh = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "fresh-child",
            occupy_path=seat,
            expected_prior_dispatch_id="fresh-prior",
            before_reset=before_reset,
        )
    try:
        stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
        stashes = list(stash_parent.glob("s-1-fresh-prior-*"))
        assert len(stashes) == 1
        stash = stashes[0]
        assert str(stash) in caplog.text
        for relative, content in payloads.items():
            assert (stash / "payload" / relative).read_bytes() == content
            assert not (seat / relative).exists()
        assert (stash / "payload" / "empty-nested" / "child").is_dir()
        assert (stash / "payload" / "hardlink-a").stat().st_ino == (
            stash / "payload" / "hardlink-b"
        ).stat().st_ino
        assert (stash / "payload" / ".goal-flight" / "seat" / "local-note.txt").read_text(
            encoding="utf-8"
        ) == (
            "preserve existing seat metadata\n"
        )
        assert not seat_notes.exists()
    finally:
        fresh.release()


def test_fresh_reset_refuses_when_payload_rename_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, "failed-stash-prior")
    seat = prior.path
    payloads = {
        "a-unfinished.txt": "keep this first path\n",
        "b-unfinished.txt": "keep this second path\n",
    }
    for relative, content in payloads.items():
        (seat / relative).write_text(content, encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    prior.release()
    _write_terminal_seat_record("failed-stash-prior", repo, seat)

    args = SimpleNamespace(
        skip_seat_reset=False,
        parent_dispatch_id=None,
        dispatch_id="failed-stash-child",
        project_root=str(repo),
        cwd=str(seat),
        in_place=False,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )
    original_rename = os.rename
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    original_git = goalflight_worktree_pool._git
    forced_checkouts: list[tuple] = []

    def record_git(cwd, *args, **kwargs):
        if args and args[0] == "checkout" and "--force" in args:
            forced_checkouts.append(args)
        return original_git(cwd, *args, **kwargs)

    def fail_stash_rename(source, destination, *args, **kwargs):
        if (
            Path(destination).is_relative_to(stash_parent)
            and Path(destination).name == "b-unfinished.txt"
        ):
            raise OSError("simulated rename failure")
        return original_rename(source, destination, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", record_git)
    monkeypatch.setattr(goalflight_worktree_pool.os, "rename", fail_stash_rename)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="seat payload could not be stashed",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "failed-stash-child",
            occupy_path=seat,
            expected_prior_dispatch_id="failed-stash-prior",
            before_reset=goalflight_dispatch._worktree_occupancy_before_reset(args),
        )

    assert _git(seat, "rev-parse", "HEAD") == head_before
    for relative, content in payloads.items():
        assert (seat / relative).read_text(encoding="utf-8") == content
    assert forced_checkouts == []
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    failure_record = json.loads(lock_path.read_text(encoding="utf-8"))
    assert failure_record["reconciliation_required"] is True
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="requires reconciliation",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "retry-after-failed-stash",
            occupy_path=seat,
            expected_prior_dispatch_id="failed-stash-child",
        )


def test_fresh_reset_refuses_late_untracked_target_collision_and_flags_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    prior_id = "late-overwrite-prior"
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, prior_id)
    seat = prior.path
    _git(seat, "rm", "tracked.txt")
    _git(seat, "commit", "-m", "remove target tracked path")
    prior_head = _git(seat, "rev-parse", "HEAD")
    prior.release()
    _write_terminal_seat_record(prior_id, repo, seat)

    args = SimpleNamespace(
        skip_seat_reset=False,
        parent_dispatch_id=None,
        dispatch_id="late-overwrite-child",
        project_root=str(repo),
        cwd=str(seat),
        in_place=False,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (False, None, None),
    )
    inventory = goalflight_worktree_pool._seat_reset_payload_paths
    late_path = seat / "tracked.txt"

    def add_late_target_path(path: Path) -> list[str]:
        paths = inventory(path)
        late_path.write_text("late untracked data\n", encoding="utf-8")
        return paths

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_reset_payload_paths",
        add_late_target_path,
    )
    original_git = goalflight_worktree_pool._git
    forced_checkouts: list[tuple] = []

    def record_git(cwd, *git_args, **kwargs):
        if "checkout" in git_args and ("--force" in git_args or "-f" in git_args):
            forced_checkouts.append(git_args)
        return original_git(cwd, *git_args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", record_git)
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatPayloadMoveRefused):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "late-overwrite-child",
            occupy_path=seat,
            expected_prior_dispatch_id=prior_id,
            before_reset=goalflight_dispatch._worktree_occupancy_before_reset(args),
        )

    assert _git(seat, "rev-parse", "HEAD") == prior_head
    assert late_path.read_text(encoding="utf-8") == "late untracked data\n"
    assert forced_checkouts == []
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    failure_record = json.loads(lock_path.read_text(encoding="utf-8"))
    assert failure_record["reconciliation_required"] is True
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="requires reconciliation",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "retry-after-overwrite-refusal",
            occupy_path=seat,
            expected_prior_dispatch_id="late-overwrite-child",
        )


def test_crash_during_payload_stash_move_leaves_seat_flagged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    prior_id = "crash-stash-prior"
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, prior_id)
    seat = prior.path
    payloads = {
        "a-first.txt": "first path\n",
        "b-second.txt": "second path\n",
    }
    for relative, content in payloads.items():
        (seat / relative).write_text(content, encoding="utf-8")
    prior.release()
    _write_terminal_seat_record(prior_id, repo, seat)

    args = SimpleNamespace(
        skip_seat_reset=False,
        parent_dispatch_id=None,
        dispatch_id="crash-stash-child",
        project_root=str(repo),
        cwd=str(seat),
        in_place=False,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    original_rename = os.rename

    def stop_between_moves(source, destination, *rename_args, **kwargs):
        target = Path(destination)
        if target.is_relative_to(stash_parent) and target.name == "b-second.txt":
            raise SystemExit("simulated process crash between payload moves")
        return original_rename(source, destination, *rename_args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool.os, "rename", stop_between_moves)
    with pytest.raises(SystemExit, match="simulated process crash"):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "crash-stash-child",
            occupy_path=seat,
            expected_prior_dispatch_id=prior_id,
            before_reset=goalflight_dispatch._worktree_occupancy_before_reset(args),
        )

    stashes = list(stash_parent.glob(f"{seat.name}-{prior_id}-*"))
    assert len(stashes) == 1
    assert (stashes[0] / "payload" / "a-first.txt").read_text(
        encoding="utf-8"
    ) == payloads["a-first.txt"]
    assert not (seat / "a-first.txt").exists()
    assert (seat / "b-second.txt").read_text(encoding="utf-8") == payloads[
        "b-second.txt"
    ]
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    failure_record = json.loads(lock_path.read_text(encoding="utf-8"))
    assert failure_record["reconciliation_required"] is True


def test_fresh_reset_keeps_file_created_after_stash_inventory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, "late-file-prior")
    seat = prior.path
    (seat / "initial.txt").write_text("stash this\n", encoding="utf-8")
    prior.release()
    _write_terminal_seat_record("late-file-prior", repo, seat)

    args = SimpleNamespace(
        skip_seat_reset=False,
        parent_dispatch_id=None,
        dispatch_id="late-file-child",
        project_root=str(repo),
        cwd=str(seat),
        in_place=False,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_prepare_attempt_worktree_occupancy",
        lambda _args: None,
    )
    inventory = goalflight_worktree_pool._seat_reset_payload_paths
    late_path = seat / "created-after-inventory.txt"

    def add_late_file(path: Path) -> list[str]:
        paths = inventory(path)
        late_path.write_text("must survive\n", encoding="utf-8")
        return paths

    monkeypatch.setattr(
        goalflight_worktree_pool, "_seat_reset_payload_paths", add_late_file
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatResetRefused):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "late-file-child",
            occupy_path=seat,
            expected_prior_dispatch_id="late-file-prior",
            before_reset=goalflight_dispatch._worktree_occupancy_before_reset(args),
        )

    assert late_path.read_text(encoding="utf-8") == "must survive\n"
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    stashes = list(stash_parent.glob("s-1-late-file-prior-*"))
    assert len(stashes) == 1
    assert (stashes[0] / "payload" / "initial.txt").read_text(encoding="utf-8") == (
        "stash this\n"
    )


def test_resume_rebuilds_from_own_recorded_recovery_refs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    (old_seat / "tracked.txt").write_text("parent tracked recovery\n", encoding="utf-8")
    (old_seat / "unfinished.txt").write_text("preserve this\n", encoding="utf-8")
    parent.release()
    _write_terminal_seat_record("resume-parent", repo, old_seat)

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "reclaimer",
        occupy_path=old_seat,
        expected_prior_dispatch_id="resume-parent",
    )
    reclaimer_keep_ref = reclaimer.keep_ref
    reclaimer_quarantine_ref = f"refs/heads/{reclaimer.quarantine_branch}"
    stash = _seat_payload_stash(old_seat, "resume-parent")
    assert (stash / "payload" / "unfinished.txt").read_text(encoding="utf-8") == (
        "preserve this\n"
    )
    reclaimer.release()
    parent_record = goalflight_ledger.read_record("resume-parent")
    assert parent_record is not None
    parent_record["worktree_keep_ref"] = reclaimer_keep_ref
    parent_record["worktree_quarantine_ref"] = reclaimer_quarantine_ref
    goalflight_ledger.write_record(parent_record)
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
        capacity_wait_s=0.2,
    )

    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path.is_dir()
        assert _git(resumed.path, "rev-parse", "HEAD") == recorded_head
        assert (resumed.path / "tracked.txt").read_text(encoding="utf-8") == (
            "parent tracked recovery\n"
        )
        assert (resumed.path / "unfinished.txt").read_text(encoding="utf-8") == (
            "preserve this\n"
        )
        assert _git(repo, "rev-parse", "--verify", f"{reclaimer_keep_ref}^{{commit}}")
        assert _git(repo, "rev-parse", "--verify", f"{reclaimer_quarantine_ref}^{{commit}}")
    finally:
        resumed.release()


def test_resume_rebuilds_clean_missing_worktree_from_dispatch_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean missing checkout can be rebuilt from its recorded branch."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    parent.release()
    # Remove the checkout while retaining the git admin dir that points at it.
    shutil.rmtree(old_seat)
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-parent",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(old_seat),
            "worktree_id": old_seat.name,
            "worktree_path": str(old_seat),
            "worktree_branch": "worktree/resume-parent",
            "worktree_head": recorded_head,
        }
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path.is_dir()
        assert _git(resumed.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            "worktree/resume-parent"
        )
        assert _git(resumed.path, "rev-parse", "HEAD") == recorded_head
        worktrees = _git(repo, "worktree", "list", "--porcelain")
        assert f"worktree {old_seat}\n" not in worktrees
        assert worktrees.count(f"worktree {resumed.path}\n") == 1
        assert _git(repo, "branch", "--list", "worktree/resume-child") == ""
    finally:
        resumed.release()


def test_resume_refuses_to_fork_when_dispatch_branch_has_present_worktree(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "present-branch-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(repo, "rev-parse", f"refs/heads/worktree/{parent_id}")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")
    args = _resume_args(parent_id, "present-branch-child", repo, seat)

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="still registered.*refusing to fork",
    ):
        goalflight_dispatch._resume_recycled_worktree_in_place(
            args,
            project_root=repo,
            parent_dispatch_id=parent_id,
            recovery_refs=[],
        )
    assert seat.is_dir()
    assert _git(seat, "rev-parse", "HEAD") == head
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{parent_id}"
    )


def test_resume_treats_unknown_missing_seat_lock_as_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "unknown-lock-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")
    shutil.rmtree(seat)
    assert goalflight_worktree_pool._worktree_checking_out_branch(
        repo, f"worktree/{parent_id}"
    ) == seat
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_probe_worktree_seat_flock",
        lambda *_args, **_kwargs: (None, None),
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="unknown lock; refusing to prune its registration",
    ) as caught:
        goalflight_dispatch._resume_recycled_worktree_in_place(
            _resume_args(parent_id, "unknown-lock-child", repo, seat),
            project_root=repo,
            parent_dispatch_id=parent_id,
            recovery_refs=[],
        )

    assert caught.value.flock_held is True
    assert caught.value.reason == "identity_unknown"
    assert goalflight_worktree_pool._worktree_checking_out_branch(
        repo, f"worktree/{parent_id}"
    ) == seat


def test_resume_rebuilds_retired_seat_from_seat_refresh_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    parent_id = "retired-resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    old_seat = parent.path
    tracked_bytes = b"tracked\x00resume\xff\r\n"
    untracked_bytes = b"untracked\x00resume\xfe\n"
    (old_seat / "tracked.txt").write_bytes(tracked_bytes)
    (old_seat / "new-dir" / "new.bin").parent.mkdir()
    (old_seat / "new-dir" / "new.bin").write_bytes(untracked_bytes)
    original_status = _git(
        old_seat, "status", "--porcelain=v1", "-z", "--untracked-files=all"
    )
    head, _tree, pin_ref = _write_seat_refresh_pin(repo, old_seat, parent_id)
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00Z",
        worktree_keep_ref=pin_ref,
    )
    _git(repo, "worktree", "remove", "--force", str(old_seat))
    args = _resume_args(parent_id, "retired-resume-child", repo, old_seat)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path.is_dir()
        assert args._worktree_path == str(resumed.path)
        assert _git(resumed.path, "rev-parse", "HEAD") == head
        assert (resumed.path / "tracked.txt").read_bytes() == tracked_bytes
        assert (resumed.path / "new-dir" / "new.bin").read_bytes() == untracked_bytes
        assert _git(
            resumed.path,
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
        ) == original_status
    finally:
        resumed.release()


def test_resume_accepts_inherited_seat_refresh_pin_on_child_row(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "seat-refresh-pin-parent"
    child_id = "seat-refresh-pin-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    try:
        head, _tree, pin_ref = _write_seat_refresh_pin(repo, parent.path, parent_id)
        child_record = {
            "dispatch_id": child_id,
            "worktree_keep_ref": pin_ref,
        }

        pin = goalflight_dispatch._resume_seat_refresh_pin(
            repo, child_record, head, dispatch_id=child_id
        )

        assert pin is not None
        assert pin[0] == pin_ref
        assert _git(repo, "rev-parse", f"{pin_ref}^{{tree}}") == pin[1]
    finally:
        parent.release()


def test_resume_restores_own_quarantine_on_branch_with_seat_refresh_keep_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    parent_id = "refresh-keep-quarantine-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    old_seat = parent.path
    head = _git(old_seat, "rev-parse", "HEAD")
    (old_seat / "pinned-only.txt").write_text("older snapshot\n", encoding="utf-8")
    _head, _tree, pin_ref = _write_seat_refresh_pin(repo, old_seat, parent_id)

    (old_seat / "pinned-only.txt").unlink()
    (old_seat / "latest-untracked.txt").write_bytes(b"latest quarantine\x00\xff\n")
    _git(old_seat, "add", "-A")
    latest_tree = _git(old_seat, "write-tree")
    quarantine_commit = _git(
        repo,
        "commit-tree",
        latest_tree,
        "-p",
        head,
        "-m",
        "latest dirty state",
    )
    quarantine_ref = (
        f"refs/heads/goalflight/quarantine/s-1-{parent_id}-{time.time_ns()}"
    )
    _git(repo, "update-ref", quarantine_ref, quarantine_commit)
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        worktree_keep_ref=pin_ref,
        worktree_quarantine_ref=quarantine_ref,
    )
    _git(repo, "worktree", "remove", "--force", str(old_seat))

    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(
        _resume_args(parent_id, "refresh-keep-quarantine-child", repo, old_seat)
    )
    try:
        assert _git(resumed.path, "rev-parse", "HEAD") == head
        assert not (resumed.path / "pinned-only.txt").exists()
        assert (resumed.path / "latest-untracked.txt").read_bytes() == (
            b"latest quarantine\x00\xff\n"
        )
        assert _git(
            resumed.path,
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
        ) == "?? latest-untracked.txt\0"
    finally:
        resumed.release()


def test_resume_rebuilds_when_recorded_seat_is_reused_by_another_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    parent_id = "reused-resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    old_seat = parent.path
    tracked_bytes = b"parent tracked state\x00"
    untracked_bytes = b"parent untracked state\xff"
    (old_seat / "tracked.txt").write_bytes(tracked_bytes)
    (old_seat / "parent-new.bin").write_bytes(untracked_bytes)
    original_status = _git(
        old_seat, "status", "--porcelain=v1", "-z", "--untracked-files=all"
    )
    head, _tree, pin_ref = _write_seat_refresh_pin(repo, old_seat, parent_id)
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00Z",
        worktree_keep_ref=pin_ref,
    )
    reuser = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "seat-reuser",
        occupy_path=old_seat,
        expected_prior_dispatch_id=parent_id,
    )
    assert reuser.path == old_seat
    reuser.path.joinpath("tracked.txt").write_bytes(b"reuser state")
    _reuser_head, _reuser_tree, reuser_pin_ref = _write_seat_refresh_pin(
        repo, old_seat, "seat-reuser"
    )
    _write_seat_holder_record(
        "seat-reuser",
        repo,
        reuser,
        state="running",
        live=True,
        worktree_keep_ref=reuser_pin_ref,
    )
    args = _resume_args(parent_id, "reused-resume-child", repo, old_seat)
    args.capacity_wait_s = 0.01
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert resumed.path != old_seat
        assert resumed.path.is_dir()
        assert _git(resumed.path, "rev-parse", "HEAD") == head
        assert (resumed.path / "tracked.txt").read_bytes() == tracked_bytes
        assert (resumed.path / "parent-new.bin").read_bytes() == untracked_bytes
        assert _git(
            resumed.path,
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
        ) == original_status
        assert (old_seat / "tracked.txt").read_bytes() == b"reuser state"
    finally:
        resumed.release()
        reuser.release()


def test_resume_refuses_if_restored_tree_does_not_match_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    parent_id = "mismatched-pin-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    old_seat = parent.path
    (old_seat / "tracked.txt").write_bytes(b"pinned bytes\x00")
    _head, _pin_tree, pin_ref = _write_seat_refresh_pin(
        repo, old_seat, parent_id
    )
    parent.release()
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00Z",
        worktree_keep_ref=pin_ref,
    )
    _git(repo, "worktree", "remove", "--force", str(old_seat))
    args = _resume_args(parent_id, "mismatched-pin-child", repo, old_seat)
    real_git = goalflight_worktree_pool._git
    restored_pin = False

    def wrong_tree(path, *git_args, **kwargs):
        nonlocal restored_pin
        result = real_git(path, *git_args, **kwargs)
        if (
            len(git_args) >= 3
            and git_args[0] == "checkout"
            and git_args[1] == "--no-overlay"
            and git_args[2] == _git(repo, "rev-parse", pin_ref)
        ):
            restored_pin = True
        if restored_pin and git_args == ("write-tree",):
            return "0" * 40
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", wrong_tree)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match=r"does not match quarantine tree",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)


def test_resume_ignores_seat_refresh_pin_not_recorded_for_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    parent_id = "recorded-ref-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    old_seat = parent.path
    head = _git(old_seat, "rev-parse", "HEAD")
    (old_seat / "foreign.txt").write_text("foreign tree\n", encoding="utf-8")
    _foreign_head, _foreign_tree, _foreign_pin = _write_seat_refresh_pin(
        repo, old_seat, "foreign-dispatch"
    )
    parent.release()
    keep_ref = f"refs/goalflight/keep/{parent_id}/head-{time.time_ns()}"
    _git(repo, "update-ref", keep_ref, head)
    _write_seat_holder_record(
        parent_id,
        repo,
        parent,
        state="blocked",
        ended_at="2026-01-01T00:00:00Z",
        worktree_keep_ref=keep_ref,
    )
    _git(repo, "worktree", "remove", "--force", str(old_seat))
    args = _resume_args(parent_id, "recorded-ref-child", repo, old_seat)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert _git(resumed.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{parent_id}"
        )
        assert _git(resumed.path, "rev-parse", "HEAD") == head
        assert not (resumed.path / "foreign.txt").exists()
        assert _git(
            resumed.path,
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
        ) == ""
    finally:
        resumed.release()


def test_resume_relocates_when_acquire_raises_worktree_seat_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    parent_id = "unavailable-resume-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    tracked_bytes = b"parent tracked bytes\n"
    untracked_bytes = b"parent untracked bytes\n"
    (seat / "tracked.txt").write_bytes(tracked_bytes)
    (seat / "parent-untracked.txt").write_bytes(untracked_bytes)
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "unavailable-reclaimer")
    _write_seat_holder_record(
        "unavailable-reclaimer",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()

    args = _resume_args(parent_id, "unavailable-resume-child", repo, seat)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    acquire = goalflight_worktree_pool.acquire_worktree_seat
    unavailable_once = True

    def unavailable_for_recorded_seat(*call_args, **kwargs):
        nonlocal unavailable_once
        if unavailable_once and kwargs.get("occupy_path") == seat:
            unavailable_once = False
            raise goalflight_worktree_pool.WorktreeSeatUnavailable(
                "recorded seat is unavailable",
                seat_name=seat.name,
                current_holder="unavailable-reclaimer",
                flock_held=True,
            )
        return acquire(*call_args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "acquire_worktree_seat",
        unavailable_for_recorded_seat,
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert _git(resumed.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{parent_id}"
        )
        assert (resumed.path / "tracked.txt").read_bytes() == tracked_bytes
        assert (resumed.path / "parent-untracked.txt").read_bytes() == untracked_bytes
    finally:
        resumed.release()


def test_resume_relocates_when_recorded_seat_has_a_branch_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    parent_id = "branch-mismatch-resume-parent"
    reclaimer_id = "branch-mismatch-reclaimer"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "parent-dirty.txt").write_text("recover this file\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        reclaimer_id,
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    _write_seat_holder_record(
        reclaimer_id,
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    goalflight_dispatch._release_unlaunched_worktree_seat(reclaimer, reclaimer_id)
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{reclaimer_id}"
    )

    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    resumed = goalflight_dispatch._bind_dispatch_worktree(
        _resume_args(parent_id, "branch-mismatch-resume-child", repo, seat)
    )
    try:
        assert resumed.path == seat
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{parent_id}"
        )
        assert (seat / "parent-dirty.txt").read_text(encoding="utf-8") == (
            "recover this file\n"
        )
    finally:
        resumed.release()


def test_resume_restores_dirty_tree_on_new_sparse_seat_for_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    excluded = repo / "nested" / "excluded.txt"
    excluded.parent.mkdir()
    excluded.write_text("sparse checkout omits this\n", encoding="utf-8")
    _git(repo, "add", "nested/excluded.txt")
    _git(repo, "commit", "-m", "add sparse checkout fixture")
    _git(repo, "config", "extensions.worktreeConfig", "true")
    pattern = tmp_path / "seat-sparse.pattern"
    pattern.write_text("/*\n!/nested/\n", encoding="utf-8")
    capacity = tmp_path / "capacity.local.json"
    capacity.write_text(
        json.dumps(
            {
                "worktrees_per_repo": 2,
                "seat_cow_templates": {str(repo): False},
                "seat_sparse_pattern_files": {str(repo): str(pattern)},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(capacity))

    parent_id = "sparse-recovery-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "tracked.txt").write_text("sparse tracked recovery\n", encoding="utf-8")
    dirty_bytes = b"recovered dirty worker file\x00\xff\n"
    (seat / "resume-note.txt").write_bytes(dirty_bytes)
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer_id = "sparse-recovery-reclaimer"
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        reclaimer_id,
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    assert reclaimer.quarantine_branch
    _write_seat_holder_record(
        reclaimer_id,
        repo,
        reclaimer,
        state="running",
        live=True,
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )

    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )
    resumed = None
    try:
        resumed = goalflight_dispatch._bind_dispatch_worktree(
            _resume_args(parent_id, "sparse-recovery-child", repo, seat)
        )
        assert resumed.created
        assert resumed.path != seat
        assert _git(resumed.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{parent_id}"
        )
        assert (resumed.path / "tracked.txt").read_text(encoding="utf-8") == (
            "sparse tracked recovery\n"
        )
        assert _git(resumed.path, "config", "--get", "core.sparseCheckout") == "true"
        assert not (resumed.path / "nested" / "excluded.txt").exists()
        worker = subprocess.run(
            [
                sys.executable,
                "-c",
                "from pathlib import Path; import sys; "
                "sys.stdout.buffer.write(Path('resume-note.txt').read_bytes())",
            ],
            cwd=resumed.path,
            stdout=subprocess.PIPE,
            check=True,
        )
        assert worker.stdout == dirty_bytes
    finally:
        if resumed is not None:
            resumed.release()
        reclaimer.release()


def test_sparse_recovery_refusal_removes_new_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    excluded = repo / "nested" / "excluded.txt"
    excluded.parent.mkdir()
    excluded.write_text("sparse checkout omits this\n", encoding="utf-8")
    _git(repo, "add", "nested/excluded.txt")
    _git(repo, "commit", "-m", "add sparse checkout fixture")
    _git(repo, "config", "extensions.worktreeConfig", "true")
    pattern = tmp_path / "seat-sparse.pattern"
    pattern.write_text("/*\n!/nested/\n", encoding="utf-8")
    capacity = tmp_path / "capacity.local.json"
    capacity.write_text(
        json.dumps(
            {
                "worktrees_per_repo": 2,
                "seat_cow_templates": {str(repo): False},
                "seat_sparse_pattern_files": {str(repo): str(pattern)},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(capacity))

    parent_id = "sparse-refusal-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "tracked.txt").write_text("sparse tracked recovery\n", encoding="utf-8")
    (seat / "resume-note.txt").write_bytes(b"preserve this\n")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "sparse-refusal-reclaimer",
        occupy_path=seat,
        expected_prior_dispatch_id=parent_id,
    )
    _write_seat_holder_record(
        "sparse-refusal-reclaimer",
        repo,
        reclaimer,
        state="running",
        live=True,
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda *_args, **_kwargs: True),
    )

    def refuse_sparse_restore(path: Path, **_kwargs) -> None:
        (path / "partial-restore.txt").write_text("partial\n", encoding="utf-8")
        raise goalflight_worktree_pool.WorktreeSeatResetRefused(
            "simulated recovery restore refusal"
        )

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_restore_quarantined_worktree",
        refuse_sparse_restore,
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatResetRefused,
            match="simulated recovery restore refusal",
        ):
            goalflight_dispatch._bind_dispatch_worktree(
                _resume_args(parent_id, "sparse-refusal-child", repo, seat)
            )
        assert not (seat.parent / "s-2").exists()
        assert goalflight_worktree_pool._worktree_checking_out_branch(
            repo, f"worktree/{parent_id}"
        ) is None
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            "worktree/sparse-refusal-reclaimer"
        )
        parent_record = goalflight_ledger.read_record(parent_id)
        assert parent_record is not None
        assert parent_record["worktree_quarantine_ref"] == reclaimer.quarantine_branch
        failed_seat = goalflight_worktree_pool.worktree_seat_lock_path(
            repo, "s-2"
        )
        failure_record = goalflight_worktree_pool._unregistered_lock_metadata(
            failed_seat
        )
        assert failure_record["dispatch_id"] == "sparse-refusal-child"
        assert failure_record["reconciliation_required"] is True
        assert "simulated recovery restore refusal" in failure_record[
            "reconciliation_reason"
        ]
    finally:
        reclaimer.release()


def test_gc_reclaims_expired_terminal_seat_and_resume_relocates_from_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(tmp_path / "seat-archive"))
    import goalflight_seat_dedupe

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )
    repo = _make_repo(tmp_path)
    (repo / ".gitignore").write_text("*.local\n", encoding="utf-8")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-qm", "ignore local files")
    monkeypatch.chdir(repo)
    parent_id = "expired-resume-parent"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    (seat / "reclaimed.local").write_text("ignored bytes\n", encoding="utf-8")
    (seat / "worker-progress.txt").write_text("committed work\n", encoding="utf-8")
    _git(seat, "add", "worker-progress.txt")
    _git(seat, "commit", "-qm", "worker progress")
    head = _git(seat, "rev-parse", "HEAD^{commit}")
    finish_seat_holder(initial)
    _rewrite_seat_holder_as_dead(repo, seat.name, parent_id)
    ended_at = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1, hours=1)
    ).isoformat()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": f"worktree/{parent_id}",
            "worktree_head": head,
            "resume_mode": "resume",
            "ended_at": ended_at,
            "updated_at": ended_at,
        }
    )

    ledger_dir = goalflight_ledger.runs_dir(create=False)
    listed, error = goalflight_worktree_gc.list_worktrees(repo)
    assert error is None
    candidate = next(item for item in listed if Path(item["path"]) == seat)
    main_path = goalflight_worktree_gc.main_worktree_path(repo)
    current_checkout, current_error = goalflight_worktree_gc.current_checkout_path(repo)
    entry = goalflight_worktree_gc.classify(
        repo,
        candidate,
        into="main",
        ledger_dir=ledger_dir,
        main_path=main_path,
        current_checkout=current_checkout,
        current_error=current_error,
        process_cwd_census=lambda: [],
    )
    assert entry["decision"] == "remove", entry
    goalflight_worktree_gc.apply_removals(
        repo,
        [entry],
        into="main",
        ledger_dir=ledger_dir,
        main_path=main_path,
        current_checkout=current_checkout,
        current_error=current_error,
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
    )
    assert entry["outcome"] == "removed", entry.get("reason")
    assert not seat.exists()
    parent_record = goalflight_ledger.read_record(parent_id)
    archive_path = Path(parent_record["worktree_ignored_archive"])
    assert archive_path.is_file()

    goalflight_dispatch._validate_resume_worktree_source(
        parent_id, parent_record, seat
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="expired-resume-child",
        project_root=str(repo),
        worktree_root=str(repo / "worktrees" / "relocated-pool"),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_worktree_occupancy_before_reset",
        lambda _args: (lambda _path, _prior=None: True),
    )
    lease = goalflight_dispatch._resume_recycled_worktree_in_place(
        args,
        project_root=repo,
        parent_dispatch_id=parent_id,
        recovery_refs=goalflight_dispatch._resume_recovery_refs_for_parent(
            repo, parent_id
        ),
    )
    try:
        assert lease.path != seat
        assert lease.path.is_dir()
        assert _git(lease.path, "rev-parse", "HEAD^{commit}") == head
        assert (lease.path / "worker-progress.txt").read_text(encoding="utf-8") == (
            "committed work\n"
        )
        assert not (lease.path / "reclaimed.local").exists()
        assert str(archive_path) in args._resume_ignored_restore_notice
        assert "not restored into the relocated checkout" in (
            args._resume_ignored_restore_notice
        )
        assert "restore it manually if needed" in args._resume_ignored_restore_notice
        assert archive_path.is_file()
    finally:
        lease.release()


def test_pinned_resume_missing_checkout_never_relocates_while_flock_is_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "missing-seat-parent"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    recorded_head = _git(repo, "rev-parse", f"worktree/{parent_id}")
    initial.release()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": f"worktree/{parent_id}",
            "worktree_head": recorded_head,
        }
    )
    shutil.rmtree(seat)

    args, claim, claim_before = _queue_retry_args(
        tmp_path, repo, seat, parent_id, wait_s=0.12
    )
    args.parent_dispatch_id = parent_id
    args.cwd = str(seat.relative_to(repo))
    cwd_before = args.cwd
    pin_before = args.worktree_pin_holder
    proc, release, lock_path = _start_flock_holder(
        tmp_path, repo, seat, "missing-seat-holder", record_ledger=False
    )
    lock_before = lock_path.read_bytes()
    clock = _drive_dispatch_deadline(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        message = str(exc_info.value)
        assert clock.elapsed <= args.capacity_wait_s + 1e-9
        assert "refusing to prune its registration" in message
        assert args.cwd == cwd_before
        assert args.worktree_pin_holder == pin_before
        assert claim.read_bytes() == claim_before
        assert lock_path.read_bytes() == lock_before
        assert _lock_dispatch_id(lock_path) == "missing-seat-holder"
        assert not seat.exists()
        assert not (seat.parent / "s-2").exists()
        assert not getattr(args, "_resume_relocated_worktree", False)
    finally:
        release.touch()
        proc.wait(timeout=5)


def test_resume_refuses_recorded_branch_owned_by_another_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    old_seat = parent.path
    recorded_head = _git(repo, "rev-parse", "worktree/resume-parent")
    parent.release()
    record_finished_holder("resume-parent")
    _git(repo, "branch", "worktree/other-dispatch", recorded_head)
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "reclaimer")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "resume-parent",
            "agent": "codex",
            "engine": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(repo),
            "worker_cwd": str(old_seat),
            "worktree_id": old_seat.name,
            "worktree_path": str(old_seat),
            "worktree_branch": "worktree/other-dispatch",
            "worktree_head": recorded_head,
        }
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(old_seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused,
            match=r"root lineage branch worktree/other-dispatch",
        ):
            goalflight_dispatch._admit_dispatch_worktree(args)
        assert not (old_seat.parent / "s-2").exists()
    finally:
        reclaimer.release()


def test_resume_keeps_a_seat_held_by_the_original_dispatch_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-parent")
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="resume-parent",
        dispatch_id="resume-child",
        cwd=str(parent.path),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match=r"s-1=resume-parent",
        ):
            goalflight_dispatch._bind_dispatch_worktree(args)
        assert _git(parent.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            "worktree/resume-parent"
        )
        assert not (repo / "worktrees" / "s-2").exists()
    finally:
        parent.release()


def test_dispatch_quarantines_dirty_seat_instead_of_destroying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    dirty_writer = (
        "from pathlib import Path; "
        "Path('tracked.txt').write_text('abandoned edit\\n'); "
        "Path('abandoned.txt').write_text('preserve me\\n'); "
        "print('!BLOCKED: abandoned — stopped with finished work', flush=True)"
    )
    first = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "abandoned",
            sys.executable,
            "-c",
            dirty_writer,
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    first_output = first.stdout + first.stderr
    assert first.returncode == 0, first_output
    first_launch = _launched_payload(first.stdout)
    assert first_launch.get("worktree_seat") == "s-1", first_launch
    terminal_deadline = time.time() + 10
    record = None
    while time.time() < terminal_deadline:
        record = goalflight_ledger.read_record("abandoned")
        if (
            isinstance(record, dict)
            and record.get("terminal_state") == "blocked"
            and record.get("unharvested_work") is True
        ):
            break
        time.sleep(0.05)
    assert isinstance(record, dict), "terminal dispatch record was not written"
    assert record.get("terminal_state") == "blocked", record
    assert record.get("unharvested_work") is True, record

    marker = tmp_path / "second-ready"
    worker = (
        "from pathlib import Path; import os, time; "
        "os.fstat(int(os.environ['GOALFLIGHT_WORKTREE_LOCK_FD'])); "
        f"Path({str(marker)!r}).write_text('ready'); time.sleep(0.4); "
        "print('COMPLETE: pooled-reuse — ok', flush=True)"
    )
    proc = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "reuse-dirty",
            sys.executable,
            "-c",
            worker,
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    launched = _launched_payload(proc.stdout)
    assert launched.get("worktree_seat") == "s-1", launched
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    branches = _git(
        repo,
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/goalflight/quarantine/",
    ).splitlines()
    assert len(branches) == 1, branches
    assert "s-1" in branches[0]
    assert "abandoned.txt" not in _git(
        repo, "ls-tree", "-r", "--name-only", branches[0]
    ).splitlines()
    stash = _seat_payload_stash(repo / "worktrees" / "s-1", "abandoned")
    assert (stash / "payload" / "abandoned.txt").read_text(encoding="utf-8") == (
        "preserve me\n"
    )
    keep_refs = _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        f"refs/{goalflight_worktree_pool.KEEP_REF_PREFIX}/abandoned",
    ).splitlines()
    dirty_ref = next((ref for ref in keep_refs if "/dirty-" in ref), None)
    assert dirty_ref is not None, keep_refs
    assert _git(repo, "show", f"{dirty_ref}:tracked.txt") == "abandoned edit"
    assert "abandoned.txt" not in _git(
        repo, "ls-tree", "-r", "--name-only", dirty_ref
    ).splitlines()


@pytest.mark.parametrize(
    "obstacle",
    ["index_lock", "blocked_holder"],
    ids=["stale-index-lock", "blocked-holder"],
)
def test_dispatch_tries_next_seat_after_unavailable_candidate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    obstacle: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    env["GOALFLIGHT_WORKTREES_PER_REPO"] = "2"

    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "first-holder")
    first_path = first.path
    first.release()
    index_lock = Path(
        _git(first_path, "rev-parse", "--absolute-git-dir")
    ) / "index.lock"
    if obstacle == "index_lock":
        _write_terminal_seat_record("first-holder", repo, first_path)
        index_lock.write_text("left by an interrupted writer\n", encoding="utf-8")
    else:
        _write_seat_holder_record(
            "first-holder",
            repo,
            first,
            state="blocked",
            live=True,
            ended_at=goalflight_ledger.utc_now(),
        )

    marker = tmp_path / f"{obstacle}-fallback.ran"
    worker = (
        "from pathlib import Path; "
        f"Path({str(marker)!r}).touch(); "
        f"print('COMPLETE: fallback-{obstacle} — ok', flush=True)"
    )
    command = _dispatch_cmd(
        tmp_path,
        repo,
        f"fallback-{obstacle}",
        sys.executable,
        "-c",
        worker,
    )
    command.remove("--launch-detached")
    command.insert(command.index("--"), "--foreground")
    proc = subprocess.run(
        command,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    launched = _launched_payload(proc.stdout)
    assert launched.get("worktree_seat") == "s-2", launched
    assert marker.is_file(), combined
    assert _git(first_path, "rev-parse", "--abbrev-ref", "HEAD") == (
        "worktree/first-holder"
    )
    if obstacle == "index_lock":
        assert index_lock.is_file()


def test_cwd_without_worktree_does_not_acquire_a_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "cwd-only"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    command = _dispatch_cmd(tmp_path, repo, "cwd-only", sys.executable, "-c", worker)
    command[command.index("--") : command.index("--")] = ["--cwd", str(repo)]
    proc = subprocess.run(
        command,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 64, combined
    assert "project root" in combined.lower(), combined
    assert "DISPATCH-REFUSED " in proc.stdout
    assert not marker.exists()
    assert not (repo / "worktrees").exists()


def test_explicit_in_place_writer_runs_in_project_root(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "explicit-in-place-worker-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    command = _dispatch_cmd(
        tmp_path,
        repo,
        "explicit-in-place-writer",
        sys.executable,
        "-c",
        worker,
    )
    command.insert(command.index("--"), "--in-place")
    proc = subprocess.run(
        command,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    assert Path(marker.read_text(encoding="utf-8")).resolve() == repo.resolve()
    assert not (repo / "worktrees").exists()


def test_admit_read_only_at_root_with_leaked_seat_fd_is_allowed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "readonly-inherited-seat"
    )
    dirty_file = holder.path / "tracked.txt"
    dirty_file.write_text("preserve this edit\n", encoding="utf-8")
    head_before = _git(holder.path, "rev-parse", "HEAD")
    args = SimpleNamespace(
        agent="codex-acp",
        shape="acp",
        worker=[],
        project_root=str(repo),
        cwd=str(repo),
        worktree="off",
        read_only=True,
        in_place=False,
        dispatch_id="read-only-inherited-seat",
        capacity_wait_s=0,
        controller_label=None,
        worktree_root=None,
        skip_seat_reset=False,
        parent_dispatch_id=None,
        from_queue=False,
        _worktree_seat=None,
        dispatch_warnings=[],
    )
    acquired: list[bool] = []

    def refuse_reset(*_args, **kwargs):
        acquired.append(bool(kwargs.get("reset")))
        raise AssertionError("inherited lock reached seat acquisition")

    monkeypatch.setattr(goalflight_worktree_pool, "acquire_worktree_seat", refuse_reset)
    monkeypatch.setenv(
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV,
        str(holder.fileno()),
    )
    try:
        assert goalflight_dispatch._admit_dispatch_worktree(args) is None
        assert acquired == []
        assert dirty_file.read_text(encoding="utf-8") == "preserve this edit\n"
        assert _git(holder.path, "rev-parse", "HEAD") == head_before
    finally:
        holder.release()


def test_waiting_capacity_replay_does_not_insert_project_root_cwd(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "wait-row-holder")
    dispatch_id = "waiting-row-replay-cwd"
    marker = tmp_path / "waiting-row-worker-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    command = _dispatch_cmd(
        tmp_path,
        repo,
        dispatch_id,
        sys.executable,
        "-c",
        worker,
    )
    command[command.index("--") : command.index("--")] = [
        "--worktree",
        "HEAD",
        "--capacity-wait-s",
        "10",
    ]
    proc = subprocess.Popen(
        command,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    record_path = goalflight_ledger.record_path(dispatch_id)
    record = None
    try:
        deadline = time.time() + 5
        while time.time() < deadline and proc.poll() is None:
            if record_path.exists():
                candidate = json.loads(record_path.read_text(encoding="utf-8"))
                if candidate.get("state") == "waiting_capacity":
                    record = candidate
                    break
            time.sleep(0.02)
        assert record is not None, "dispatch did not write its pre-admit waiting row"
        assert "--cwd" not in record.get("dispatch_argv", []), record
    finally:
        finish_seat_holder(holder)
        stdout, stderr = proc.communicate(timeout=30)

    combined = stdout + stderr
    assert proc.returncode == 0, combined
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    assert Path(marker.read_text(encoding="utf-8")).resolve() != repo.resolve()


def test_replay_without_admitted_cwd_does_not_use_process_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    args = SimpleNamespace(
        _original_argv=None,
        agent="codex",
        dispatch_id="fallback-replay-cwd",
        shape="bash",
        priority="normal",
        billing="sub",
        poll_secs=1.0,
        max_idle_secs=30.0,
        cwd=None,
        _worktree_path=None,
        prompt_file=None,
        prompt=None,
        task_ids=[],
        force=False,
        model=None,
        os_sandbox=None,
        read_only=False,
        fast=False,
        web_research_ok=False,
        web_qa=False,
        ignore_git_warn=False,
        no_orientation=False,
        worktree="HEAD",
        worktree_base=None,
        worktree_root=None,
        in_place=False,
        skip_seat_reset=False,
        worktree_pin_holder=None,
        capacity_wait_s=None,
        account=None,
        interactive=False,
        permission_mode=None,
        permission_dir=None,
        permission_inline_timeout_s=None,
        permission_user_timeout_s=None,
        permission_allow_tool_title_pattern=[],
        controller_label=None,
        controller_session_id=None,
        _controller_beacon_pid=None,
        engine_session_id=None,
        codex_session_id=None,
        parent_dispatch_id=None,
        unregistered_forced=True,
        occupied_worktree_forced=False,
    )

    argv = goalflight_dispatch._canonical_replay_argv(
        args,
        [],
        tail=tmp_path / "fallback.tail",
        status_json=tmp_path / "fallback.status.json",
    )

    assert "--cwd" not in argv


def test_sidecar_env_drops_closed_worktree_lock_fd() -> None:
    import goalflight_dispatch as D

    env = {
        "PATH": "/usr/bin",
        goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV: "5",
        goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV: "7",
    }
    sidecar = D._sidecar_env(env)
    assert goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV not in sidecar
    assert goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV not in sidecar
    assert env[goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV] == "5"
    assert env[goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV] == "7"
    assert sidecar["PATH"] == "/usr/bin"


def test_worktree_launch_does_not_fail_caffeinate_on_stale_lock_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "caf-ready"
    worker = (
        "from pathlib import Path; import os; "
        "os.fstat(int(os.environ['GOALFLIGHT_WORKTREE_LOCK_FD'])); "
        f"Path({str(marker)!r}).write_text('ok'); "
        "print('COMPLETE: caffeinate-sidecar — ok', flush=True)"
    )
    proc = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "caf-sidecar",
            sys.executable,
            "-c",
            worker,
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    assert "does not name an open descriptor" not in combined
    assert '"step": "caffeinate"' not in combined or "WorktreeSeatError" not in combined
    launched = _launched_payload(proc.stdout)
    if sys.platform == "darwin":
        reason = _caffeinate_unavailable_reason()
        if reason is None:
            assert launched.get("caffeinate_pid"), combined
        else:
            pytest.skip(f"caffeinate sidecar assertion: {reason}")


def _caffeinate_unavailable_reason() -> str | None:
    executable = shutil.which("caffeinate")
    if executable is None:
        return "caffeinate is not installed on this host"
    try:
        result = subprocess.run(
            [executable, "-d", "-t", "1"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except PermissionError:
        return "sandbox denies exec of caffeinate"
    except FileNotFoundError:
        raise AssertionError("caffeinate disappeared after PATH resolution")
    except subprocess.TimeoutExpired as exc:
        raise AssertionError("caffeinate capability probe timed out") from exc
    except OSError as exc:
        raise AssertionError(f"caffeinate capability probe failed: {exc}") from exc
    if result.returncode == 0:
        return None
    output = f"{result.stdout or ''}\n{result.stderr or ''}".lower()
    if "operation not permitted" in output or "permission denied" in output:
        return "sandbox denies exec of caffeinate"
    raise AssertionError(
        "caffeinate capability probe failed without a sandbox refusal: "
        f"exit={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
    )


def test_two_worktree_launches_do_not_serialize_on_occupancy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pooled seats are distinct trees; occupancy must not lock the project root."""
    if goalflight_capacity.profile().get("operating_cap", 1) < 2:
        pytest.skip("host capacity profile cannot run two dispatches concurrently")
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    release = tmp_path / "release-both"
    marker_a = tmp_path / "ready-a"
    marker_b = tmp_path / "ready-b"

    def worker(marker: Path) -> str:
        return (
            "import os, time\n"
            "from pathlib import Path\n"
            "os.fstat(int(os.environ['GOALFLIGHT_WORKTREE_LOCK_FD']))\n"
            "os.fstat(int(os.environ['GOALFLIGHT_OCCUPANCY_LOCK_FD']))\n"
            f"Path({str(marker)!r}).write_text(os.getcwd(), encoding='utf-8')\n"
            f"release = Path({str(release)!r})\n"
            # Keep workers alive past the controller's bounded rendezvous wait,
            # so a slow second launch fails at the assertion below instead of
            # racing the worker's own timeout.
            "deadline = time.monotonic() + 60\n"
            "while not release.exists():\n"
            "    if time.monotonic() >= deadline:\n"
            "        raise TimeoutError('release')\n"
            "    time.sleep(0.05)\n"
            "print('COMPLETE: wt-conc — ok', flush=True)\n"
        )

    pa = subprocess.Popen(
        _dispatch_cmd(tmp_path, repo, "wt-conc-a", sys.executable, "-c", worker(marker_a)),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    pb = subprocess.Popen(
        _dispatch_cmd(tmp_path, repo, "wt-conc-b", sys.executable, "-c", worker(marker_b)),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not (
            marker_a.exists() and marker_b.exists()
        ):
            time.sleep(0.05)
        assert marker_a.exists() and marker_b.exists(), (
            "pooled launches did not overlap: both workers must reach the rendezvous "
            "while holding their seats before either is released",
            pa.poll(),
            pb.poll(),
        )
        cwd_a = marker_a.read_text(encoding="utf-8").strip()
        cwd_b = marker_b.read_text(encoding="utf-8").strip()
        assert cwd_a != cwd_b, (cwd_a, cwd_b)
        assert Path(cwd_a).name.startswith("s-")
        assert Path(cwd_b).name.startswith("s-")
        release.write_text("go", encoding="utf-8")
        out_a, err_a = pa.communicate(timeout=30)
        out_b, err_b = pb.communicate(timeout=30)
    finally:
        if pa.poll() is None:
            pa.kill()
            pa.wait(timeout=5)
        if pb.poll() is None:
            pb.kill()
            pb.wait(timeout=5)
    assert pa.returncode == 0, out_a + err_a
    assert pb.returncode == 0, out_b + err_b
    assert 64 not in {pa.returncode, pb.returncode}


def test_raw_worker_process_cwd_is_the_leased_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "raw-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    proc = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "raw-seat-cwd",
            sys.executable,
            "-c",
            worker,
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    launched = _launched_payload(proc.stdout)
    seat = Path(launched["worktree_path"]).resolve()
    assert Path(marker.read_text(encoding="utf-8")).resolve() == seat


def _commit_in(worktree: Path, message: str, text: str = "unique work\n") -> str:
    (worktree / "tracked.txt").write_text(text, encoding="utf-8")
    _git(worktree, "add", "tracked.txt")
    _git(worktree, "commit", "-m", message)
    return _git(worktree, "rev-parse", "HEAD")


def _payloads(stdout: str) -> tuple[dict, dict]:
    started: dict = {}
    launched: dict = {}
    for line in stdout.splitlines():
        if line.startswith("DISPATCH-START "):
            started = json.loads(line[len("DISPATCH-START ") :])
        elif line.startswith("DISPATCH-LAUNCHED "):
            launched = json.loads(line[len("DISPATCH-LAUNCHED ") :])
    return started, launched


def test_acquire_checks_out_named_seat_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "named-one")
    try:
        abbrev = _git(lease.path, "rev-parse", "--abbrev-ref", "HEAD")
        assert abbrev == "worktree/named-one", abbrev
        status = _git(lease.path, "status", "--branch", "--porcelain=v1")
        assert "HEAD (no branch)" not in status, status
        assert status.splitlines()[0].startswith("## worktree/named-one"), status
        assert lease.branch == "worktree/named-one"
    finally:
        lease.release()


def test_dispatch_status_retains_worktree_identity_after_termination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    marker = tmp_path / "branch-ready"
    worker = (
        "from pathlib import Path; import os; "
        "os.fstat(int(os.environ['GOALFLIGHT_WORKTREE_LOCK_FD'])); "
        f"Path({str(marker)!r}).write_text('ok'); "
        "print('!COMPLETE: report-branch — ok', flush=True)"
    )
    proc = subprocess.run(
        _dispatch_cmd(
            tmp_path,
            repo,
            "report-branch",
            sys.executable,
            "-c",
            worker,
        ),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    started, launched = _payloads(proc.stdout)
    assert started.get("worktree_branch") == "worktree/report-branch", started
    assert launched.get("worktree_branch") == "worktree/report-branch", launched
    assert launched.get("worktree_seat") == "s-1", launched
    assert launched.get("worktree_id") == launched.get("worktree_seat"), launched
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    status_path = tmp_path / "report-branch.status.json"
    deadline = time.time() + 10
    status = {}
    while time.time() < deadline:
        if status_path.exists():
            status = json.loads(status_path.read_text(encoding="utf-8"))
            if status.get("state") == "complete":
                break
        time.sleep(0.05)
    assert status.get("state") == "complete", status
    assert status.get("worktree_path") == launched["worktree_path"], status
    assert status.get("worktree_seat") == launched["worktree_seat"], status


@pytest.mark.parametrize("resolution", ["null", "empty", "error"])
def test_dispatch_refuses_unresolved_seat_base_before_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resolution: str
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    marker = tmp_path / "must-not-launch"
    # Fault the prepared seat's SHA probe, leaving real acquisition and launch
    # in place: an unknown base must never reach the worker.
    driver = f"""
import sys
sys.path.insert(0, {str(SCRIPTS)!r})
import goalflight_dispatch as dispatch
import goalflight_worktree_pool as pool
original_git = pool._git
def git(cwd, *args, **kwargs):
    if cwd.name == 's-1' and args == ('rev-parse', '--verify', 'HEAD^{{commit}}'):
        if {resolution!r} == 'error':
            raise pool.WorktreeSeatError('cannot read prepared HEAD')
        return None if {resolution!r} == 'null' else ''
    return original_git(cwd, *args, **kwargs)
pool._git = git
raise SystemExit(dispatch.main(sys.argv[1:]))
"""
    cmd = _dispatch_cmd(
        tmp_path, repo, "unknown-base", sys.executable, "-c",
        f"from pathlib import Path; Path({str(marker)!r}).write_text('launched')",
    )
    proc = subprocess.run(
        [sys.executable, "-c", driver, *cmd[2:]],
        cwd=str(repo), env=_env(tmp_path, seats=1), text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 1, combined
    assert "s-1" in combined, combined
    assert "base SHA" in combined, combined
    assert "--at" in combined and "omitted" in combined, combined
    assert "--at <ref>" in combined, combined
    assert not _launched_payload(proc.stdout), combined
    assert not marker.exists(), combined
    # The failed launch leaves a reclaimable high-water slot absent. At
    # capacity, acquisition can rebuild that same slot after holder validation.
    slot = goalflight_worktree_pool.repository_worktree_root(repo) / "s-1"
    assert not slot.exists()
    held, _holder = goalflight_worktree_pool._probe_worktree_seat_flock(
        repo, slot
    )
    assert held is False
    lock_root = goalflight_worktree_pool._seat_lock_root(repo)
    assert goalflight_worktree_pool._ring_state_path(lock_root).is_file()
    assert goalflight_worktree_pool._read_ring_hwm(lock_root) == 1
    with goalflight_worktree_pool.acquire_worktree_seat(
        repo, "after-refusal"
    ) as recreated:
        assert recreated.path == slot
    assert slot.is_dir()


@pytest.mark.parametrize("explicit_base", [False, True])
def test_dispatch_records_resolved_base_and_launches_from_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit_base: bool
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    # Reuse a seat left at an older commit, after the project's base advances.
    previous = goalflight_worktree_pool.acquire_worktree_seat(repo, "previous-base")
    finish_seat_holder(previous)
    base = _commit_in(repo, "advance base", "new base\n")
    marker = tmp_path / "launched-base"
    worker = (
        "from pathlib import Path; import subprocess; "
        f"Path({str(marker)!r}).write_text("
        "subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()); "
        "print('COMPLETE: resolved-base — ok', flush=True)"
    )
    cmd = _dispatch_cmd(tmp_path, repo, "resolved-base", sys.executable, "-c", worker)
    if explicit_base:
        cmd[2:2] = ["--at", "main"]
    proc = subprocess.run(
        cmd, cwd=str(repo), env=_env(tmp_path, seats=1), text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    assert marker.read_text() == base
    started, launched = _payloads(proc.stdout)
    assert started.get("worktree_base") == base, started
    assert launched.get("worktree_base") == base, launched


def test_pin_and_reset_detached_ahead_of_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A unique detached commit is pinned before acquire-time reset."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "detached-ahead")
    _git(lease.path, "checkout", "--detach")
    sha = _commit_in(lease.path, "unique detached commit")
    short = _git(lease.path, "rev-parse", "--short", "HEAD")
    finish_seat_holder(lease)

    nxt = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-occupant")
    try:
        assert _git(nxt.path, "rev-parse", "HEAD") == _git(repo, "rev-parse", "main")
        keep_refs = _git(repo, "for-each-ref", "--format=%(refname)", "refs/goalflight/keep/").splitlines()
        assert any(short in _git(repo, "rev-parse", ref) or sha == _git(repo, "rev-parse", ref) for ref in keep_refs)
    finally:
        nxt.release()


def test_detached_ahead_seat_is_skipped_for_a_free_sibling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "keep-me")
    _git(first.path, "checkout", "--detach")
    sha = _commit_in(first.path, "do not clobber")
    finish_seat_holder(first)

    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "use-wt-2")
    try:
        assert second.path.name == "s-2"
        assert second.branch == "worktree/use-wt-2"
        assert _git(second.path, "rev-parse", "HEAD") == _git(repo, "rev-parse", "main")
        assert _git(first.path, "rev-parse", "HEAD") == sha
    finally:
        second.release()


def test_reuse_keeps_prior_named_branch_reachable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "worker-a")
    sha = _commit_in(first.path, "worker a finished")
    assert _git(first.path, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/worker-a"
    finish_seat_holder(first)

    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "worker-b")
    try:
        assert second.branch == "worktree/worker-b"
        assert _git(second.path, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/worker-b"
        assert _git(repo, "rev-parse", "refs/heads/worktree/worker-a") == sha
        assert _git(repo, "show", "worktree/worker-a:tracked.txt") == "unique work"
    finally:
        second.release()


def test_same_dispatch_branch_refuses_reuse_after_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "same-id")
    sha = _commit_in(lease.path, "retry must not rewind this branch")
    seat = lease.path
    finish_seat_holder(lease)

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match=r"dispatch_branch_in_use:s-1",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "same-id")

    assert _git(seat, "rev-parse", "HEAD") == sha
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/same-id"


def test_saved_detached_commit_does_not_block_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "already-saved")
    _git(lease.path, "checkout", "--detach")
    sha = _commit_in(lease.path, "saved elsewhere")
    _git(lease.path, "branch", "rescue/already-saved")
    finish_seat_holder(lease)

    reused = goalflight_worktree_pool.acquire_worktree_seat(repo, "after-rescue")
    try:
        assert _git(reused.path, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/after-rescue"
        assert _git(repo, "rev-parse", "refs/heads/rescue/already-saved") == sha
    finally:
        reused.release()


def test_claude_preset_has_no_cwd_flag_seat_is_process_cwd() -> None:
    import argparse
    import goalflight_dispatch as D

    argv, _stdin = D.build_worker(
        argparse.Namespace(
            agent="claude",
            cwd="/repo/worktrees/wt-1",
            model=None,
            parent_dispatch_id=None,
        ),
        "/tmp/prompt.md",
        [],
    )
    assert argv[:1] == ["claude"]
    assert "--cwd" not in argv
    assert "-C" not in argv


def test_default_dispatch_acquires_captive_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    marker = tmp_path / "default-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd())"
    )
    proc = subprocess.run(
        _dispatch_cmd(tmp_path, repo, "default-seat", sys.executable, "-c", worker),
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 0, combined
    launched = _launched_payload(proc.stdout)
    assert launched.get("worktree_seat") == "s-1", launched
    seat = Path(launched["worktree_path"]).resolve()
    assert seat.name == "s-1"
    assert seat.parent.name == "worktrees"
    deadline = time.time() + 10
    while time.time() < deadline and not marker.exists():
        time.sleep(0.05)
    assert marker.exists(), combined
    assert Path(marker.read_text(encoding="utf-8")).resolve() == seat
    listed = _git(repo, "worktree", "list", "--porcelain")
    assert str(seat) in listed
    assert "bt-" not in listed


def test_explicit_project_root_cwd_allocates_captive_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "captive-seed")
    seat = seed.path
    seed.release()
    _write_terminal_seat_record("captive-seed", repo, seat)
    args = SimpleNamespace(
        agent="test-dispatch",
        project_root=str(repo),
        cwd=str(repo),
        worktree="create",
        worktree_root=None,
        dispatch_id="explicit-root-cwd",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        from_queue=False,
        capacity_wait_s=0,
        dispatch_warnings=[],
        _worktree_seat=None,
    )
    goalflight_dispatch._prepare_explicit_worktree_occupancy(args)
    assert args._worktree_occupancy_lock.path == repo.resolve()
    # Keep this regression focused on lock handoff; the source checkout lock
    # is not a seat admin dir in the pool cleanliness inventory.
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_repo_clean_report",
        lambda project_root: goalflight_worktree_pool._RepoCleanReport(
            [], repo=project_root
        ),
    )
    lease = None
    try:
        lease = goalflight_dispatch._bind_dispatch_worktree(args)
        assert lease.path != repo.resolve()
        assert lease.path.parent == repo / "worktrees"
        assert lease.path.name.startswith("s-")
    finally:
        if lease is not None:
            lease.release()
        goalflight_dispatch._release_worktree_occupancy_lock(args)


@pytest.mark.parametrize("shape", ["bash", "acp"])
def test_main_impl_prelaunch_failure_discards_root_occupancy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    _apply_env(monkeypatch, env)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_a, **_k: None)
    acquired_registration: list[bool] = []
    original_prepare = goalflight_dispatch._prepare_attempt_worktree_occupancy

    def prepare_and_observe(args):
        result = original_prepare(args)
        lock = getattr(args, "_worktree_occupancy_lock", None)
        assert lock is not None
        identity = goalflight_worktree_pool._registered_lock_identity(
            goalflight_worktree_pool.worktree_path_lock_path(Path(lock.path)),
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        )
        acquired_registration.append(identity is not None)
        return result

    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_worktree_occupancy", prepare_and_observe)

    if shape == "acp":
        monkeypatch.setattr(goalflight_dispatch, "_refuse_static_account_configuration", lambda *_a, **_k: None)
        monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda *_a, **_k: (_ for _ in ()).throw(goalflight_dispatch.DispatchUsageError("injected prelaunch failure")))
        monkeypatch.setattr(goalflight_dispatch, "_refuse_launch_model_policy", lambda *_a, **_k: None)
        argv = ["--shape", "acp", "--agent", "claude", "--prompt", "test", "--cwd", str(repo), "--in-place", "--unregistered-forced", "--dispatch-id", "prelaunch-acp"]
    else:
        monkeypatch.setattr(goalflight_dispatch, "_acquire_capacity", lambda *_a, **_k: (_ for _ in ()).throw(SystemExit(73)))
        argv = ["--shape", "bash", "--agent", "test-dispatch", "--cwd", str(repo), "--in-place", "--unregistered-forced", "--dispatch-id", "prelaunch-bash", "--", sys.executable, "-c", "pass"]

    if shape == "bash":
        with pytest.raises(SystemExit) as raised:
            goalflight_dispatch._main_impl(argv)
        assert raised.value.code == 73
    else:
        assert goalflight_dispatch._main_impl(argv) == 64
    assert acquired_registration == [True]
    assert goalflight_worktree_pool._repo_clean_report(repo).clean


def test_in_process_acp_worker_return_keeps_occupancy_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    _apply_env(monkeypatch, env)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_static_account_configuration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_launch_model_policy", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda *_a, **_k: {})
    monkeypatch.setattr(goalflight_dispatch, "_validate_claude_auth_before_attempt", lambda *_a, **_k: None)

    def return_stalled_runner(coro):
        frame = coro.cr_frame
        runner_cfg = frame.f_locals["cfg"]
        runner_cfg._dispatch_args._worker_spawn_attempted = True
        coro.close()
        return {
            "dispatch_id": "acp-stalled-registration",
            "state": "stalled",
            "worker_alive": True,
            "worker_still_alive": True,
            "worker_pid": 424242,
        }

    monkeypatch.setattr(goalflight_dispatch.asyncio, "run", return_stalled_runner)
    argv = [
        "--shape", "acp", "--agent", "claude", "--prompt", "stalled",
        "--cwd", str(repo), "--in-place", "--foreground",
        "--unregistered-forced", "--dispatch-id", "acp-stalled-registration",
    ]
    goalflight_dispatch._main_impl(argv)
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    assert goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=goalflight_worktree_pool._git_common_dir(repo)
    ) is not None


@pytest.mark.parametrize("state", ["complete", "failed", "cancelled"])
def test_terminal_in_place_acp_releases_occupancy_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    _apply_env(monkeypatch, env)
    monkeypatch.chdir(repo)
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_static_account_configuration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_launch_model_policy", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda *_a, **_k: {})
    monkeypatch.setattr(goalflight_dispatch, "_validate_claude_auth_before_attempt", lambda *_a, **_k: None)

    def return_terminal_runner(coro):
        runner_cfg = coro.cr_frame.f_locals["cfg"]
        runner_cfg._dispatch_args._worker_spawn_attempted = True
        goalflight_ledger.write_record({
            "dispatch_id": "acp-terminal-registration",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": 424242,
            "state": state,
            "worker_alive": False,
            "worker_still_alive": False,
        })
        coro.close()
        return {
            "dispatch_id": "acp-terminal-registration",
            "state": state,
            "worker_alive": False,
            "worker_still_alive": False,
            "worker_pid": 424242,
        }

    monkeypatch.setattr(goalflight_dispatch.asyncio, "run", return_terminal_runner)
    argv = [
        "--shape", "acp", "--agent", "claude", "--prompt", "terminal",
        "--cwd", str(repo), "--in-place", "--foreground",
        "--unregistered-forced", "--dispatch-id", "acp-terminal-registration",
    ]
    goalflight_dispatch._main_impl(argv)
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    assert goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=goalflight_worktree_pool._git_common_dir(repo)
    ) is None


def test_terminal_resume_cwd_releases_nonseat_occupancy_registration(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path)
    scratch = tmp_path / "scratch-checkout"
    _git(repo, "worktree", "add", "--detach", str(scratch), "HEAD")
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        scratch, "resume-cwd-terminal"
    )
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(scratch)
    args = SimpleNamespace(
        _worktree_occupancy_lock=lock,
        dispatch_id="resume-cwd-terminal",
        project_root=str(repo),
        controller_label=None,
        worktree_root=None,
    )
    goalflight_ledger.write_record({
        "dispatch_id": "resume-cwd-terminal",
        "project_root": str(repo),
        "worker_cwd": str(scratch),
        "state": "complete",
        "worker_alive": False,
        "worker_still_alive": False,
    })

    goalflight_dispatch._release_worktree_occupancy_after_attempt(
        args, worker_spawn_attempted=True
    )

    assert goalflight_worktree_pool._registered_lock_identity(
        lock_path, registry_root=goalflight_worktree_pool._git_common_dir(repo)
    ) is None
    assert lock_path.is_file()
    _git(repo, "worktree", "remove", "--force", str(scratch))


def test_finish_ledger_releases_terminal_resume_registration_only_after_worker_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = {
        "dispatch_id": "resume-terminal-hook",
        "state": "complete",
        "worker_still_alive": False,
    }
    released: list[tuple] = []
    monkeypatch.setattr(goalflight_ledger, "cmd_finish", lambda _args: 0)
    monkeypatch.setattr(goalflight_ledger, "read_record", lambda _dispatch_id: record)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_release_terminal_canonical_occupancy_registration",
        lambda *args, **kwargs: released.append((args, kwargs)),
    )

    goalflight_dispatch._finish_ledger(
        "resume-terminal-hook", "complete", "resume complete", worker_still_alive=False
    )
    goalflight_dispatch._finish_ledger(
        "resume-terminal-hook", "complete", "resume still live", worker_still_alive=True
    )

    assert len(released) == 1
    assert released[0][0] == ("resume-terminal-hook",)
    assert released[0][1]["worker_still_alive"] is False


def test_detached_acp_child_prelaunch_discards_parent_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    _apply_env(monkeypatch, env)
    monkeypatch.chdir(repo)
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, "detached-child-prelaunch"
    )
    child_fd = os.dup(lock.fileno())
    os.set_inheritable(child_fd, True)
    monkeypatch.setenv(goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV, str(child_fd))
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_static_account_configuration", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_refuse_launch_model_policy", lambda *_a, **_k: None)
    monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda *_a, **_k: (_ for _ in ()).throw(goalflight_dispatch.DispatchUsageError("injected detached prelaunch failure")))

    try:
        assert goalflight_dispatch._main_impl([
            "--shape", "acp", "--agent", "claude", "--prompt", "test",
            "--cwd", str(repo), "--in-place", "--acp-detached-child",
            "--unregistered-forced", "--dispatch-id", "detached-child-prelaunch",
        ]) == 64
        assert goalflight_worktree_pool._registered_lock_identity(
            goalflight_worktree_pool.worktree_path_lock_path(repo),
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        ) is None
    finally:
        lock.release()


def _assert_acp_resume_admission_keeps_parent_occupancy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    detached_child: bool,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", os.devnull)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    monkeypatch.delenv(goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV, raising=False)
    monkeypatch.delenv(goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV, raising=False)
    repo = _make_repo(tmp_path)
    seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "acp-resume-seed")
    seat = seed.path
    seed.release()
    _write_terminal_seat_record("acp-resume-seed", repo, seat)
    dispatch_id = f"acp-resume-{('detached' if detached_child else 'foreground')}"
    args = SimpleNamespace(
        agent="codex-acp",
        model=None,
        prompt_file=None,
        cwd=str(seat),
        project_root=str(repo),
        worktree="create",
        worktree_base="HEAD",
        worktree_root=None,
        controller_label=None,
        worktree_pin_holder=None,
        read_only=False,
        in_place=False,
        prompt="COMPLETE: no-op",
        max_idle_secs="300",
        poll_secs="0.1",
        dispatch_id=dispatch_id,
        parent_dispatch_id="acp-resume-seed",
        status_json=None,
        permission_mode="auto",
        permission_dir=None,
        permission_inline_timeout_s=None,
        permission_user_timeout_s=None,
        billing="sub",
        tail=None,
        priority="normal",
        capacity_wait_s=0,
        skip_seat_reset=False,
        from_queue=False,
        dispatch_warnings=[],
        _worktree_seat=None,
    )
    monkeypatch.setattr(
        goalflight_dispatch,
        "_persist_acp_watcher_prompt",
        lambda **_kwargs: tmp_path / f"{dispatch_id}.prompt",
    )

    inherited_fd = None
    if detached_child:
        parent_lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, dispatch_id
        )
        inherited_fd = os.dup(parent_lock.fileno())
        os.set_inheritable(inherited_fd, True)
        monkeypatch.setenv(
            goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV,
            str(inherited_fd),
        )
        goalflight_dispatch._prepare_explicit_worktree_occupancy(args)
    else:
        parent_lock = None
        goalflight_dispatch._prepare_explicit_worktree_occupancy(args)
        parent_lock = args._worktree_occupancy_lock

    lease = None
    cfg = None
    try:
        cfg = goalflight_dispatch._build_acp_cfg(
            args,
            status_json=tmp_path / f"{dispatch_id}.status.json",
            base=tmp_path,
        )
        if not detached_child:
            assert cfg._worktree_occupancy_lock is parent_lock
        lease = goalflight_dispatch._admit_dispatch_worktree(cfg)
        assert lease.path == seat
        assert isinstance(
            cfg._worktree_occupancy_lock,
            goalflight_worktree_pool.WorktreePathLock,
        )
        assert cfg._worktree_occupancy_lock.dispatch_id == dispatch_id
        if detached_child:
            assert cfg._worktree_occupancy_lock.fileno() == inherited_fd
    finally:
        if lease is not None:
            lease.release()
        if detached_child and cfg is not None:
            goalflight_dispatch._release_worktree_occupancy_lock(cfg)
        elif not detached_child:
            goalflight_dispatch._release_worktree_occupancy_lock(args)
        if detached_child and parent_lock is not None:
            parent_lock.release()


def test_acp_foreground_resume_hands_occupancy_lock_to_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _assert_acp_resume_admission_keeps_parent_occupancy(
        tmp_path, monkeypatch, detached_child=False
    )


def test_acp_detached_resume_revalidates_inherited_occupancy_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _assert_acp_resume_admission_keeps_parent_occupancy(
        tmp_path, monkeypatch, detached_child=True
    )


def test_sequential_default_dispatch_uses_unused_seats_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "4")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=4)
    paths = []
    for name in ("seq-a", "seq-b"):
        marker = tmp_path / f"{name}.cwd"
        worker = (
            "from pathlib import Path; import os, time; time.sleep(0.5); "
            f"Path({str(marker)!r}).write_text(os.getcwd()); "
            f"print('COMPLETE: {name} — ok', flush=True)"
        )
        command = _dispatch_cmd(tmp_path, repo, name, sys.executable, "-c", worker)
        command.remove("--launch-detached")
        command.insert(command.index("--"), "--foreground")
        proc = subprocess.run(
            command,
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr
        launched = _launched_payload(proc.stdout)
        paths.append(Path(launched["worktree_path"]).resolve())
        deadline = time.time() + 10
        while time.time() < deadline and not marker.exists():
            time.sleep(0.05)
        status_path = tmp_path / f"{name}.status.json"
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                state = json.loads(status_path.read_text(encoding="utf-8")).get("state")
            except (FileNotFoundError, json.JSONDecodeError):
                state = None
            if state in {"complete", "failed", "worker_dead", "worker_error"}:
                break
            time.sleep(0.05)
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                leases = json.loads((tmp_path / "state" / "capacity.json").read_text(encoding="utf-8")).get("leases", {})
            except (FileNotFoundError, json.JSONDecodeError):
                leases = {}
            if not leases:
                break
            time.sleep(0.05)
    assert paths[0] != paths[1]
    assert {path.name for path in paths} == {"s-1", "s-2"}
    assert not (paths[0].parent / "s-3").exists()


def test_cwd_to_cache_worktree_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    cache = repo / ".cache" / "worktrees" / "foo"
    cache.mkdir(parents=True)
    proc = subprocess.run(
        [
            sys.executable,
            str(DISPATCH),
            "--unregistered-forced",
            "--agent",
            "test-dispatch",
            "--dispatch-id",
            "cwd-refuse",
            "--cwd",
            str(cache),
            "--launch-detached",
            "--tail",
            str(tmp_path / "cwd-refuse.tail"),
            "--status-json",
            str(tmp_path / "cwd-refuse.status.json"),
            "--",
            sys.executable,
            "-c",
            "print('nope')",
        ],
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode != 0, combined
    assert "not a seat" in combined or "refusing" in combined.lower()
    assert not (cache / ".git").exists()
    assert not (repo / "worktrees").exists()


def test_resume_injects_skip_seat_reset(tmp_path: Path) -> None:
    import argparse
    import goalflight_dispatch as D

    worktree = tmp_path / "historical-bt"
    worktree.mkdir()
    prompt = tmp_path / "resume.md"
    prompt.write_text("continue\n", encoding="utf-8")
    source = {
        "engine": "grok",
        "agent": "grok-code",
        "session_id": "sess",
        "shape": "bash",
        "record": {
            "worker_cwd": str(worktree),
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--cwd",
                str(worktree),
            ],
        },
    }
    resume_args = argparse.Namespace(
        dispatch_id="parent-resume",
        cwd=None,
        unregistered_forced=True,
        controller_label=None,
        controller_pid=None,
        controller_session_id=None,
    )
    argv = D._resume_launch_argv(
        source,
        child_dispatch_id="child-resume",
        prompt_path=prompt,
        resume_args=resume_args,
    )
    assert "--skip-seat-reset" in argv
    cwd = D._option_value_before_worker_remainder(argv, "--cwd")
    assert Path(str(cwd)).resolve() == worktree.resolve()


def test_queue_retry_carrier_refuses_checked_out_dispatch_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    claim = tmp_path / "queued.claimed"
    dispatch_id = "queue-pin-retry"
    goalflight_dispatch._write_json_atomic(
        claim,
        {
            "dispatch_id": dispatch_id,
            "queue_launch_token": "queue-token",
            "dispatch_argv": [
                "--agent",
                "test-dispatch",
                "--dispatch-id",
                dispatch_id,
                "--worktree",
                "HEAD",
            ],
        },
    )
    monkeypatch.setattr(goalflight_dispatch, "_project_root", lambda _args: repo)
    monkeypatch.setattr(
        goalflight_dispatch,
        "_controller_ring_label",
        lambda *_args: "controller",
    )
    calls: list[dict] = []
    real_acquire = goalflight_worktree_pool.acquire_worktree_seat

    def acquire(*args, **kwargs):
        calls.append(dict(kwargs))
        return real_acquire(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "acquire_worktree_seat", acquire)
    first_args = SimpleNamespace(
        agent="test-dispatch",
        dispatch_id=dispatch_id,
        cwd=None,
        worktree="HEAD",
        in_place=False,
        skip_seat_reset=False,
        from_queue=True,
        queue_claim_path=str(claim),
        queue_launch_token="queue-token",
        controller_label="controller",
        parent_dispatch_id=None,
        _worktree_seat=None,
    )
    first = goalflight_dispatch._bind_dispatch_worktree(first_args)
    assert first is not None
    seat = first.path
    first.release()

    carrier = json.loads(claim.read_text(encoding="utf-8"))
    assert carrier["worktree_path"] == str(seat)
    assert carrier["worktree_seat"] == seat.name
    assert "--skip-seat-reset" in carrier["dispatch_argv"]
    assert carrier["dispatch_argv"][carrier["dispatch_argv"].index("--cwd") + 1] == str(seat)

    retry_args = SimpleNamespace(
        **{
            **vars(first_args),
            "cwd": str(seat),
            "skip_seat_reset": True,
            "_worktree_seat": None,
        }
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match=r"dispatch_branch_in_use:",
    ):
        goalflight_dispatch._bind_dispatch_worktree(retry_args)
    assert calls[-1]["reset"] is False
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
        f"worktree/{dispatch_id}"
    )


def test_pinned_queue_free_flock_does_not_treat_lock_json_as_live_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder_id = "released-queue-pin-holder"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    _write_terminal_seat_record(holder_id, repo, seat)
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    assert _lock_dispatch_id(lock_path) == holder_id
    args, _claim, _claim_before = _queue_retry_args(
        tmp_path, repo, seat, holder_id, wait_s=0.2
    )

    lease = goalflight_dispatch._admit_dispatch_worktree(args)
    try:
        assert lease is not None
        assert lease.path == seat
        assert _lock_dispatch_id(lock_path) == args.dispatch_id
        assert not (seat.parent / "s-2").exists()
    finally:
        if lease is not None:
            lease.release()
        goalflight_dispatch._release_worktree_occupancy_lock(args)


def test_live_dispatch_metadata_on_other_seats_keeps_pool_exhausted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "3")
    repo = _make_repo(tmp_path)
    seeds = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"seed-seat-{index}")
        for index in range(1, 4)
    ]
    seats = [lease.path for lease in seeds]
    for lease in seeds:
        _write_terminal_seat_record(lease.dispatch_id, repo, lease.path)
        lease.release()
    markers = []
    for seat in seats[:2]:
        marker = seat / "preserve-live-occupant.txt"
        marker.write_text("retain live metadata seat\n", encoding="utf-8")
        markers.append(marker)

    live_id = "live-holder-on-another-seat"
    live = goalflight_worktree_pool.acquire_worktree_seat(
        repo, live_id, occupy_path=seats[2]
    )
    _write_seat_holder_record(live_id, repo, live, state="running", live=True)
    active_occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        live.path, live_id
    )
    read_record = goalflight_ledger.read_record
    monkeypatch.setattr(
        goalflight_ledger,
        "read_record",
        lambda dispatch_id: (
            None if dispatch_id == live_id else read_record(dispatch_id)
        ),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [(os.getpid(), str(live.path))],
    )

    def stamp_stale_metadata(seat: Path) -> None:
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, live_id
        )
        occupancy.release()
        lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
            repo, seat.name
        )
        with lock_path.open("r+", encoding="utf-8") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            goalflight_worktree_pool._write_occupant(
                handle, seat_name=seat.name, dispatch_id=live_id
            )
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    try:
        stamp_stale_metadata(seats[0])
        stamp_stale_metadata(seats[1])
        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", lambda *, timeout_s: None
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(repo, "unknown-cwd-census")
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_process_cwd_snapshot",
            lambda *, timeout_s: [],
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(repo, "live-census-clear")
        assert all(
            marker.read_text(encoding="utf-8") == "retain live metadata seat\n"
            for marker in markers
        )
        assert [_lock_dispatch_id(
            goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
        ) for seat in seats[:2]] == [live_id, live_id]
    finally:
        active_occupancy.release()
        live.release()


def test_terminal_native_unknown_identity_keeps_live_cwd_seat(
    tmp_path: Path,
    isolated_pool_state: Path,
) -> None:
    repo = _make_repo(tmp_path)
    holder_id = "terminal-native-unknown"
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = holder.path
    marker = seat / "preserve-me.txt"
    marker.write_text("still in use\n", encoding="utf-8")
    holder.release()

    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": holder_id,
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "lock_holder": "native",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
            "worktree_head": _git(seat, "rev-parse", "HEAD"),
        }
    )

    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        cwd=seat,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert worker.poll() is None
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(repo, "native-reclaimer")

        assert marker.read_text(encoding="utf-8") == "still in use\n"
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{holder_id}"
        )
    finally:
        worker.terminate()
        worker.wait(timeout=5)


def test_pinned_queue_seat_live_flock_refuses_without_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder_id = "queue-parent-live"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "keep-me.txt"
    dirty_file.write_text("dirty checkout\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    proc, release, lock_path = _start_flock_holder(
        tmp_path, repo, seat, holder_id
    )
    args, claim, claim_before = _queue_retry_args(
        tmp_path, repo, seat, holder_id, wait_s=0.12
    )
    lock_before = lock_path.read_bytes()
    clock = _drive_dispatch_deadline(monkeypatch)
    probe_durations = _record_bind_probe_durations(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        message = str(exc_info.value)
        assert clock.elapsed == pytest.approx(args.capacity_wait_s)
        assert len(probe_durations) > 1
        assert message.count(holder_id) == 1
        assert "flock_liveness=held" in message
        assert "holder_liveness=live" in message
        assert args.cwd == str(seat)
        assert args.worktree_pin_holder == holder_id
        assert args.from_queue is True
        assert args.queue_claim_path == str(claim)
        assert claim.read_bytes() == claim_before
        assert lock_path.read_bytes() == lock_before
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == "dirty checkout\n"
        assert not (seat.parent / "s-2").exists()
    finally:
        release.touch()
        proc.wait(timeout=5)


def test_pinned_worktree_inspection_refusal_uses_pinned_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder_id = "queue-parent-unobserved"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "keep-me.txt"
    dirty_file.write_text("dirty checkout\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    args, claim, claim_before = _queue_retry_args(
        tmp_path, repo, seat, holder_id, wait_s=0.2
    )
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    lock_before = lock_path.read_bytes()
    clock = _drive_dispatch_deadline(monkeypatch)
    inspections = 0
    real_prepare = goalflight_worktree_pool._prepare_claimed_seat_locked

    def refuse_uninspectable_claim(**kwargs):
        nonlocal inspections
        real_path_presence = goalflight_worktree_pool._path_presence

        def unknown_presence(_path: Path) -> str:
            nonlocal inspections
            inspections += 1
            return "unknown"

        goalflight_worktree_pool._path_presence = unknown_presence
        try:
            return real_prepare(**kwargs)
        finally:
            goalflight_worktree_pool._path_presence = real_path_presence

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_prepare_claimed_seat_locked",
        refuse_uninspectable_claim,
    )
    with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
        goalflight_dispatch._admit_dispatch_worktree(args)

    message = str(exc_info.value)
    assert clock.elapsed == pytest.approx(args.capacity_wait_s)
    assert inspections > 1
    assert message.count(holder_id) == 1
    assert "flock_liveness=unknown" in message
    assert args.cwd == str(seat)
    assert args.worktree_pin_holder == holder_id
    assert args.from_queue is True
    assert args.queue_claim_path == str(claim)
    assert claim.read_bytes() == claim_before
    assert lock_path.read_bytes() == lock_before
    assert _git(seat, "rev-parse", "HEAD") == head_before
    assert dirty_file.read_text(encoding="utf-8") == "dirty checkout\n"
    assert not (seat.parent / "s-2").exists()


def test_pinned_queue_seat_proceeds_when_flock_frees_within_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    monkeypatch.chdir(tmp_path)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder_id = "queue-parent-live"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    proc, release, _lock_path = _start_flock_holder(
        tmp_path, repo, seat, holder_id, record_ledger=False
    )
    _write_terminal_seat_record(holder_id, repo, seat)
    args, _claim, _claim_before = _queue_retry_args(
        tmp_path, repo, seat, holder_id, wait_s=0.8
    )
    bind_attempts: list[bool] = []
    original_bind = goalflight_dispatch._bind_dispatch_worktree

    def release_after_first_busy_bind(bind_args):
        bind_attempts.append(True)
        try:
            return original_bind(bind_args)
        except goalflight_worktree_pool.WorktreeSeatUnavailable:
            if len(bind_attempts) == 1:
                release.touch()
                proc.wait(timeout=5)
            raise

    monkeypatch.setattr(
        goalflight_dispatch, "_bind_dispatch_worktree", release_after_first_busy_bind
    )
    clock = _drive_dispatch_deadline(monkeypatch)
    lease = None
    try:
        lease = goalflight_dispatch._admit_dispatch_worktree(args)
        assert lease is not None
        assert lease.path == seat
        assert len(bind_attempts) == 2
        assert len(clock.requested_sleeps) == 1
        assert clock.elapsed == pytest.approx(0.05)
        assert sum(clock.requested_sleeps) <= args.capacity_wait_s
    finally:
        release.touch()
        proc.wait(timeout=5)
        if lease is not None:
            lease.release()


def test_pinned_resume_retries_allocation_lock_without_relocating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-allocation-parent"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "allocation-parent-dirty.txt"
    dirty_file.write_text("keep the recorded checkout\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    _write_terminal_seat_record(parent_id, repo, seat)
    proc, release, _lock_path = _start_allocation_flock_holder(tmp_path, repo)
    real_acquire_allocation_lock = goalflight_worktree_pool._acquire_allocation_lock
    released_after_miss = False

    def acquire_allocation_lock(*args, **kwargs):
        nonlocal released_after_miss
        try:
            return real_acquire_allocation_lock(*args, **kwargs)
        except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
            if not released_after_miss and "worktree allocation lock" in str(exc):
                released_after_miss = True
                release.touch()
                proc.wait(timeout=5)
            raise

    monkeypatch.setattr(
        goalflight_worktree_pool, "_acquire_allocation_lock", acquire_allocation_lock
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-allocation-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=0.6,
    )
    lease = None
    try:
        lease = goalflight_dispatch._admit_dispatch_worktree(args)
        assert lease is not None
        assert lease.path == seat
        assert not getattr(args, "_resume_relocated_worktree", False)
        assert args.cwd == str(seat)
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == "keep the recorded checkout\n"
        assert not (seat.parent / "s-2").exists()
    finally:
        release.touch()
        if proc.poll() is None:
            proc.wait(timeout=5)
        if lease is not None:
            lease.release()


def test_pinned_allocation_lock_misses_use_cap_and_report_unobserved_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    assert goalflight_dispatch.PINNED_SEAT_WAIT_MAX_S == 120.0
    monkeypatch.setattr(goalflight_dispatch, "PINNED_SEAT_WAIT_MAX_S", 0.12)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    holder_id = "allocation-blocked-seat-holder"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "allocation-held-dirty.txt"
    dirty_file.write_text("do not reset\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    seat_proc, seat_release, seat_lock = _start_flock_holder(
        tmp_path, repo, seat, holder_id
    )
    allocation_proc, allocation_release, _allocation_lock = (
        _start_allocation_flock_holder(tmp_path, repo)
    )
    args, claim, claim_before = _queue_retry_args(
        tmp_path, repo, seat, holder_id, wait_s=1800.0
    )
    seat_lock_before = seat_lock.read_bytes()
    clock = _drive_dispatch_deadline(monkeypatch)
    probe_durations = _record_bind_probe_durations(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        message = str(exc_info.value)
        assert clock.elapsed == pytest.approx(0.12)
        assert len(probe_durations) > 1
        assert message.count(holder_id) == 1
        assert "flock_liveness=unknown" in message
        assert "wait for a seat" in message
        assert args.cwd == str(seat)
        assert args.worktree_pin_holder == holder_id
        assert args.from_queue is True
        assert args.queue_claim_path == str(claim)
        assert claim.read_bytes() == claim_before
        assert seat_lock.read_bytes() == seat_lock_before
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == "do not reset\n"
        assert not (seat.parent / "s-2").exists()
    finally:
        allocation_release.touch()
        seat_release.touch()
        allocation_proc.wait(timeout=5)
        seat_proc.wait(timeout=5)


def test_pinned_queue_refusal_is_retryable_by_drain_after_holder_exits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    dispatch_id = "drain-pinned-seat-retry"
    holder_id = "drain-pinned-seat-holder"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, holder_id)
    seat = initial.path
    initial.release()
    proc, release, _lock_path = _start_flock_holder(
        tmp_path, repo, seat, holder_id, record_ledger=False
    )
    held, _holder = goalflight_worktree_pool._probe_worktree_seat_flock(
        repo, seat
    )
    assert held is True
    queue_dir = tmp_path / "state" / "dispatch-queue"
    queue_dir.mkdir(parents=True)
    queue_path = queue_dir / f"{dispatch_id}.json"
    marker = tmp_path / "drain-pinned-worker-ran"
    tail = tmp_path / f"{dispatch_id}.tail"
    status = tmp_path / f"{dispatch_id}.status.json"
    entry = {
        "schema": goalflight_dispatch.DISPATCH_QUEUE_SCHEMA,
        "state": "queued",
        "dispatch_id": dispatch_id,
        "agent": "test-dispatch",
        "shape": "bash",
        "project_root": str(repo),
        "process_cwd": str(repo),
        "created_at": goalflight_ledger.utc_now(),
        "updated_at": goalflight_ledger.utc_now(),
        "queue_path": str(queue_path),
        "worktree_seat": seat.name,
        "worktree_path": str(seat),
        "worktree_pin_holder": holder_id,
        "dispatch_argv": [
            "--agent",
            "test-dispatch",
            "--unregistered-forced",
            "--dispatch-id",
            dispatch_id,
            "--tail",
            str(tail),
            "--status-json",
            str(status),
            "--poll-secs",
            "0.1",
            "--max-idle-secs",
            "10",
            "--worktree",
            "HEAD",
            "--cwd",
            str(seat),
            "--skip-seat-reset",
            "--worktree-pin-holder",
            holder_id,
            "--capacity-wait-s",
            "0",
            "--",
            sys.executable,
            "-c",
            (
                "from pathlib import Path; "
                f"Path({str(marker)!r}).write_text('ran'); "
                f"print('COMPLETE: {dispatch_id} — retry ran')"
            ),
        ],
        "request": {"cwd": str(seat), "tail": str(tail), "status_json": str(status)},
    }
    goalflight_dispatch._write_json_atomic(queue_path, entry)
    env = _env(tmp_path, seats=2)

    def drain() -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                str(DISPATCH),
                "drain",
                "--capacity-wait-s",
                "0",
                "--json",
            ],
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
            check=False,
        )

    try:
        refused = drain()
        assert refused.returncode == 0, (refused.stdout, refused.stderr)
        first_payload = json.loads(refused.stdout)
        assert first_payload["launched"] == 0, first_payload
        assert first_payload["left_queued"] == 1, json.dumps(
            first_payload, sort_keys=True
        )[:5000]
        first_detail = first_payload["details"][0]
        assert "launch_attempt_class" in first_detail, (
            first_payload,
            refused.stderr,
        )
        assert first_detail["launch_attempt_class"] == (
            goalflight_dispatch.LAUNCH_ATTEMPT_CLASS_PROVEN_TRANSIENT
        ), first_detail
        assert "launch_backoff_until" not in first_detail, first_detail
        assert queue_path.is_file()
        queued = json.loads(queue_path.read_text(encoding="utf-8"))
        assert queued["worktree_path"] == str(seat)
        assert queued["worktree_seat"] == seat.name
        assert queued["worktree_pin_holder"] == holder_id
        assert "launch_backoff_until" not in queued
    finally:
        release.touch()
        proc.wait(timeout=15)
    held, _holder = goalflight_worktree_pool._probe_worktree_seat_flock(
        repo, seat
    )
    assert held is False
    _write_terminal_seat_record(holder_id, repo, seat)

    retried = drain()
    assert retried.returncode == 0, (retried.stdout, retried.stderr)
    second_payload = json.loads(retried.stdout)
    assert second_payload["launched"] == 1, second_payload
    assert not queue_path.exists()
    deadline = time.monotonic() + 30
    final_status: dict = {}
    while time.monotonic() < deadline:
        if marker.exists() and marker.read_text(encoding="utf-8") == "ran":
            try:
                final_status = json.loads(status.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                final_status = {}
            if final_status.get("state") == "complete" and final_status.get("worker_alive") is not True:
                break
        time.sleep(0.05)
    assert marker.exists() and marker.read_text(encoding="utf-8") == "ran"
    assert final_status.get("state") == "complete", final_status


@pytest.mark.parametrize("evidence", ["dead", "held", "pid-only", "pgid-only", "mixed"])
def test_resume_checks_free_flock_and_worker_group_before_takeover(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    evidence: str,
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-unknown-holder"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    branch = _git(seat, "branch", "--show-current")
    head = _git(seat, "rev-parse", "HEAD")
    dirty_file = seat / "resume-context.txt"
    dirty_file.write_text("keep the checkout\n", encoding="utf-8")
    _write_terminal_seat_record(parent_id, repo, seat)
    record = goalflight_ledger.read_record(parent_id)
    assert record is not None
    # Exercise the fallback for a launch PID stored inside the identity only.
    record["worker_pid"] = None
    if evidence == "pgid-only":
        record["worker_identity"] = None
    record["worker_pgid"] = {
        "dead": 2147483647,
        "held": 2147483647,
        "pid-only": None,
        "pgid-only": 2147483647,
        "mixed": os.getpgrp(),
    }[evidence]
    goalflight_ledger.write_record(record)
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    lock_before = lock_path.read_bytes()
    if evidence != "held":
        parent.release()
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-takeover-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        worktree_root=None,
        capacity_wait_s=0,
    )

    if evidence in {"pid-only", "pgid-only", "mixed"}:
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, args.dispatch_id
        )
        goalflight_dispatch._bind_worktree_occupancy_lock(args, occupancy)
    try:
        if evidence == "dead":
            lease = goalflight_dispatch._admit_dispatch_worktree(args)
            try:
                assert lease.path == seat
                assert _lock_dispatch_id(lock_path) == args.dispatch_id
                assert f"takeover: {args.dispatch_id} replaced dead holder {parent_id}" in caplog.text
            finally:
                lease.release()
        else:
            with pytest.raises(goalflight_dispatch.DispatchUsageError) as caught:
                goalflight_dispatch._admit_dispatch_worktree(args)
            assert {
                "held": "flock_liveness=held",
                "pid-only": "missing recorded worker PGID",
                "pgid-only": "missing proof of worker PID/start-token exit",
                "mixed": f"empty worker PGID {os.getpgrp()} could not be verified",
            }[evidence] in str(caught.value)
            assert lock_path.read_bytes() == lock_before
            assert getattr(args, "_worktree_occupancy_lock", None) is None
            assert goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV not in os.environ
            with goalflight_worktree_pool.try_acquire_worktree_path_lock(seat, "next-probe"):
                pass

        assert _git(seat, "branch", "--show-current") == branch
        assert _git(seat, "rev-parse", "HEAD") == head
        assert dirty_file.read_text(encoding="utf-8") == "keep the checkout\n"
        assert not (seat.parent / "s-2").exists()
    finally:
        goalflight_dispatch._release_worktree_occupancy_lock(args)
        if evidence == "held":
            parent.release()


def test_pinned_resume_with_live_parent_flock_uses_bounded_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent-live"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "resume-live-dirty.txt"
    dirty_file.write_text("leave intact\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    proc, release, lock_path = _start_flock_holder(
        tmp_path, repo, seat, parent_id
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=0.12,
    )
    lock_before = lock_path.read_bytes()
    clock = _drive_dispatch_deadline(monkeypatch)
    probe_durations = _record_bind_probe_durations(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        message = str(exc_info.value)
        assert clock.elapsed == pytest.approx(args.capacity_wait_s)
        assert len(probe_durations) > 1
        assert message.count(parent_id) == 1
        assert "holder_liveness=live" in message
        assert args.cwd == str(seat)
        assert lock_path.read_bytes() == lock_before
        assert _git(seat, "rev-parse", "HEAD") == head_before
        assert dirty_file.read_text(encoding="utf-8") == "leave intact\n"
        assert not (seat.parent / "s-2").exists()
    finally:
        release.touch()
        proc.wait(timeout=5)


def test_rejected_resume_preserves_relative_cwd_pin_and_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent-terminal"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    initial.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    proc, release, _lock_path = _start_flock_holder(
        tmp_path, repo, seat, "resume-occupancy-holder", occupancy=True
    )
    args, claim, claim_before = _queue_retry_args(
        tmp_path, repo, seat, parent_id, wait_s=0.12
    )
    args.parent_dispatch_id = parent_id
    args.cwd = str(seat.relative_to(repo))
    cwd_before = args.cwd
    pin_before = args.worktree_pin_holder
    clock = _drive_dispatch_deadline(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._admit_dispatch_worktree(args)
        assert clock.elapsed == pytest.approx(0.12)
        assert "resume-occupancy-holder" in str(exc_info.value)
        assert args.cwd == cwd_before
        assert args.worktree_pin_holder == pin_before
        assert claim.read_bytes() == claim_before
        assert not (seat.parent / "s-2").exists()
    finally:
        release.touch()
        proc.wait(timeout=5)


def test_pinned_parent_with_unknown_worker_liveness_is_not_adopted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent-unknown"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    initial.release()
    dirty_file = seat / "unknown-parent-dirty.txt"
    dirty_file.write_text("leave intact\n", encoding="utf-8")
    head_before = _git(seat, "rev-parse", "HEAD")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "state": "complete",
            "terminal_state": "complete",
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
            "worktree_head": head_before,
        }
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(seat.relative_to(repo)),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        worktree_pin_holder=parent_id,
        from_queue=True,
        queue_claim_path=str(tmp_path / "resume-unknown.claimed"),
        queue_launch_token="resume-unknown-token",
        capacity_wait_s=0.2,
    )
    claim = Path(args.queue_claim_path)
    claim.write_bytes(b'{"dispatch_id":"resume-child","state":"claimed"}\n')
    claim_before = claim.read_bytes()
    cwd_before = args.cwd
    pin_before = args.worktree_pin_holder
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="recorded lock PID/start token still matches",
    ):
        goalflight_dispatch._admit_dispatch_worktree(args)
    assert args.cwd == cwd_before
    assert args.worktree_pin_holder == pin_before
    assert claim.read_bytes() == claim_before
    assert _lock_dispatch_id(lock_path) == parent_id
    assert _git(seat, "rev-parse", "HEAD") == head_before
    assert dirty_file.read_text(encoding="utf-8") == "leave intact\n"
    assert not (seat.parent / "s-2").exists()


def test_pinned_parent_with_exited_worker_but_nonterminal_state_is_not_adopted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "resume-parent-running"
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = initial.path
    initial.release()
    head_before = _git(seat, "rev-parse", "HEAD")
    dirty_file = seat / "nonterminal-parent-dirty.txt"
    dirty_file.write_text("leave intact\n", encoding="utf-8")
    status_path = tmp_path / "parent-status.json"
    status_path.write_text(
        json.dumps(
            {
                "dispatch_id": parent_id,
                "state": "complete",
                "worker_pid": 2147483647,
                "expected_worker_identity": {
                    "pid": 2147483647,
                    "start_token": "exited-test-worker",
                },
            }
        ),
        encoding="utf-8",
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": parent_id,
            "state": "running",
            "terminal_state": "unknown",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
            "worktree_head": head_before,
            "status_path": str(status_path),
        }
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="resume-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=0.2,
    )
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="terminal ledger record with proven-exited worker liveness",
    ):
        goalflight_dispatch._admit_dispatch_worktree(args)
    assert _lock_dispatch_id(lock_path) == parent_id
    assert _git(seat, "rev-parse", "HEAD") == head_before
    assert dirty_file.read_text(encoding="utf-8") == "leave intact\n"
    assert not (seat.parent / "s-2").exists()


def test_pinned_occupancy_flock_refuses_within_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, "seat-owner")
    seat = initial.path
    initial.release()
    proc, release, _lock_path = _start_flock_holder(
        tmp_path, repo, seat, "occupancy-holder", occupancy=True
    )
    args = SimpleNamespace(
        agent="codex-acp",
        shape="acp",
        read_only=False,
        worktree="HEAD",
        parent_dispatch_id=None,
        dispatch_id="pinned-occupancy",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        from_queue=True,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=0.12,
    )
    clock = _drive_dispatch_deadline(monkeypatch)
    probe_durations = _record_path_probe_durations(monkeypatch)
    try:
        with pytest.raises(goalflight_dispatch.DispatchUsageError) as exc_info:
            goalflight_dispatch._prepare_attempt_worktree_occupancy(args)
        message = str(exc_info.value)
        assert clock.elapsed == pytest.approx(args.capacity_wait_s)
        assert probe_durations
        assert message.count("occupancy-holder") == 1
        assert "holder_liveness=live" in message
        assert args.cwd == str(seat)
    finally:
        release.touch()
        proc.wait(timeout=5)


def test_pinned_occupancy_flock_proceeds_when_released_within_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_pinned_test_env(monkeypatch)
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    initial = goalflight_worktree_pool.acquire_worktree_seat(repo, "seat-owner")
    seat = initial.path
    initial.release()
    proc, release, _lock_path = _start_flock_holder(
        tmp_path, repo, seat, "occupancy-holder", occupancy=True
    )
    args = SimpleNamespace(
        agent="codex-acp",
        shape="acp",
        read_only=False,
        worktree="HEAD",
        parent_dispatch_id=None,
        dispatch_id="pinned-occupancy",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        from_queue=True,
        controller_label=None,
        worktree_root=None,
        _worktree_seat=None,
        capacity_wait_s=0.8,
    )
    path_lock_attempts: list[bool] = []
    original_probe = goalflight_worktree_pool.try_acquire_worktree_path_lock

    def release_after_first_busy_probe(*probe_args, **probe_kwargs):
        path_lock_attempts.append(True)
        try:
            return original_probe(*probe_args, **probe_kwargs)
        except goalflight_worktree_pool.WorktreePathLockBusy:
            if len(path_lock_attempts) == 1:
                release.touch()
                proc.wait(timeout=5)
            raise

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "try_acquire_worktree_path_lock",
        release_after_first_busy_probe,
    )
    clock = _drive_dispatch_deadline(monkeypatch)
    try:
        assert goalflight_dispatch._prepare_attempt_worktree_occupancy(args) is None
        assert len(path_lock_attempts) == 2
        assert len(clock.requested_sleeps) == 1
        assert clock.elapsed == pytest.approx(0.05)
        assert sum(clock.requested_sleeps) <= args.capacity_wait_s
    finally:
        release.touch()
        proc.wait(timeout=5)
        goalflight_dispatch._release_worktree_occupancy_lock(args)


def _completion_refusal_env(tmp_path: Path) -> dict[str, str]:
    """Launch env that cannot touch the operator's ledger, journal, or tasks."""
    env = _env(tmp_path, seats=2)
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp_path / "task-store")
    env["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = "4"
    for key in (
        "GOALFLIGHT_DISPATCH_ID",
        "GOALFLIGHT_DISPATCH_SCRIPT",
        "GOALFLIGHT_PROMPT_FILE",
        "GOALFLIGHT_PROJECT_ROOT",
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_CONTROLLER_PID",
        "GOALFLIGHT_CONTROLLER_SESSION_ID",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
        "GOALFLIGHT_PROCESS_ROLE",
        "GOALFLIGHT_ALLOW_EXTERNAL_STEER_FILE",
    ):
        env.pop(key, None)
    return env


def _apply_env(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    for key in (
        "GOALFLIGHT_DISPATCH_ID",
        "GOALFLIGHT_DISPATCH_SCRIPT",
        "GOALFLIGHT_PROMPT_FILE",
        "GOALFLIGHT_STEER_FILE",
        "GOALFLIGHT_PROJECT_ROOT",
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_CONTROLLER_PID",
        "GOALFLIGHT_CONTROLLER_SESSION_ID",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
        "GOALFLIGHT_PROCESS_ROLE",
        "GOALFLIGHT_WORKTREE_LOCK_FD",
        "GOALFLIGHT_OCCUPANCY_LOCK_FD",
        "GOALFLIGHT_ALLOW_EXTERNAL_STEER_FILE",
    ):
        if key not in env:
            monkeypatch.delenv(key, raising=False)


def _lock_dispatch_id(lock_path: Path) -> str:
    payload = json.loads(lock_path.read_text(encoding="utf-8"))
    return str(payload.get("dispatch_id") or "")


def _assert_pool_admission_refuses_occupied_path(
    repo: Path, seat: Path, dispatch_id: str
) -> None:
    try:
        admitted = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            dispatch_id,
            occupy_path=seat,
            reset=False,
        )
    except goalflight_worktree_pool.WorktreeSeatUnavailable:
        return
    admitted.release()
    pytest.fail("pool admission accepted an unregistered or foreign occupancy lock")


def test_pool_admission_reuses_preclaimed_occupancy_lock(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path)
    seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "registered-seed")
    seat = seed.path
    seed.release()
    _write_terminal_seat_record("registered-seed", repo, seat)
    dispatch_id = "preclaimed-child"
    preclaimed = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        seat, dispatch_id
    )
    lease = None
    try:
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            dispatch_id,
            occupy_path=seat,
            reset=False,
            _preclaimed_occupancy_lock=preclaimed,
        )
        assert lease.path == seat
    finally:
        if lease is not None:
            lease.release()
        preclaimed.release()


@pytest.mark.parametrize(
    "holder_metadata",
    ["stale", "written-by-holder"],
    ids=["unlocked-same-inode-fd", "metadata-written-by-other-holder"],
)
def test_pool_admission_refuses_forged_inherited_occupancy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    holder_metadata: str,
) -> None:
    repo = _make_repo(tmp_path)
    seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "registered-seed")
    seat = seed.path
    seed.release()
    child_id = "resume-child"
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
    inherited_fd = (
        os.open(lock_path, os.O_RDWR) if holder_metadata == "stale" else None
    )
    holder_id = "foreign-holder" if holder_metadata == "stale" else child_id
    holder, release, _seat_lock_path = _start_flock_holder(
        tmp_path,
        repo,
        seat,
        holder_id,
        occupancy=True,
        record_ledger=False,
    )
    try:
        if inherited_fd is None:
            inherited_fd = os.open(lock_path, os.O_RDWR)
        if holder_metadata == "stale":
            with lock_path.open("r+", encoding="utf-8") as lock_file:
                goalflight_worktree_pool._write_occupant(
                    lock_file, seat_name=seat.name, dispatch_id=child_id
                )
        metadata = json.loads(lock_path.read_text(encoding="utf-8"))
        assert metadata.get("dispatch_id") == child_id
        if holder_metadata == "written-by-holder":
            assert metadata.get("pid") != os.getpid()
        monkeypatch.setenv(
            goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV,
            str(inherited_fd),
        )
        _assert_pool_admission_refuses_occupied_path(repo, seat, child_id)
    finally:
        release.touch()
        holder_out, holder_err = holder.communicate(timeout=10)
        assert holder.returncode == 0, (holder.returncode, holder_out, holder_err)
        if inherited_fd is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(inherited_fd, fcntl.LOCK_UN)
            os.close(inherited_fd)


def test_pool_admission_refuses_replaced_registered_occupancy_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "registered-seed")
    seat = seed.path
    seed.release()
    child_id = "resume-child"
    registered_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
    registered_identity = registered_path.stat()
    holder, release, _seat_lock_path = _start_flock_holder(
        tmp_path,
        repo,
        seat,
        "foreign-holder",
        occupancy=True,
        record_ledger=False,
    )
    inherited_fd = None
    try:
        registered_path.unlink()
        inherited_fd = os.open(
            registered_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600
        )
        fcntl.flock(inherited_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with os.fdopen(os.dup(inherited_fd), "r+", encoding="utf-8") as lock_file:
            goalflight_worktree_pool._write_occupant(
                lock_file, seat_name=seat.name, dispatch_id=child_id
            )
        replacement_identity = os.fstat(inherited_fd)
        assert (registered_identity.st_dev, registered_identity.st_ino) != (
            replacement_identity.st_dev,
            replacement_identity.st_ino,
        )
        monkeypatch.setenv(
            goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV,
            str(inherited_fd),
        )
        _assert_pool_admission_refuses_occupied_path(repo, seat, child_id)
    finally:
        release.touch()
        holder_out, holder_err = holder.communicate(timeout=10)
        assert holder.returncode == 0, (holder.returncode, holder_out, holder_err)
        if inherited_fd is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(inherited_fd, fcntl.LOCK_UN)
            os.close(inherited_fd)


@pytest.mark.parametrize("shape", ["bash", "acp"])
def test_completion_refusal_leaves_seat_occupant_unchanged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    shape: str,
) -> None:
    """A launch the completion gate refuses must not rewrite the seat occupant.

    Both launch shapes bind the seat before they refuse today, so a rejected
    child becomes the lock-file occupant and the next resume of the real
    holder is told the seat was reclaimed.
    """
    import goalflight_ledger as ledger
    import goalflight_task

    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _completion_refusal_env(tmp_path)
    _apply_env(monkeypatch, env)
    monkeypatch.chdir(repo)

    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, "seat-parent")
    seat = parent.path
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        repo,
        parent.seat_name,
        controller_label=goalflight_worktree_pool.default_controller_ring_label(
            None, project_root=repo
        ),
    )
    parent.release()
    (seat / "keep-me.txt").write_text("still here\n", encoding="utf-8")
    assert _lock_dispatch_id(lock_path) == "seat-parent"

    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "blocker-dead",
            "agent": "test-dispatch",
            "state": "worker_dead",
            "terminal_state": "worker_dead",
            "project_root": str(repo),
            "task_ids": ["t-370"],
            "started_at": "2026-01-01T00:00:00+00:00",
            "worker_cwd": str(seat),
        }
    )
    store = goalflight_task.TaskStore(repo)
    store.docs_dir.mkdir(parents=True, exist_ok=True)
    store.tasks_path.write_text(
        json.dumps(
            {
                "id": "t-370",
                "kind": "task",
                "title": "held by a dead attempt",
                "blocked_by": [],
                "links": [],
                "tags": [],
                "done": False,
                "created_at": "2026-01-01T00:00:00+00:00",
                "created_by": "test",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    child_id = f"refused-child-{shape}"
    argv = [
        sys.executable,
        str(DISPATCH),
        "--unregistered-forced",
        "--shape",
        shape,
        "--dispatch-id",
        child_id,
        "--task",
        "t-370",
        "--cwd",
        str(seat),
        "--launch-detached",
    ]
    if shape == "acp":
        prompt = tmp_path / "prompt.md"
        prompt.write_text("continue the held task\n", encoding="utf-8")
        argv.extend(["--agent", "claude", "--prompt-file", str(prompt)])
    else:
        argv.extend(
            [
                "--agent",
                "test-dispatch",
                "--",
                sys.executable,
                "-c",
                "raise SystemExit('should-not-spawn')",
            ]
        )

    proc = subprocess.run(
        argv,
        cwd=str(repo),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    combined = proc.stdout + proc.stderr
    assert proc.returncode == 64, combined
    assert "partial_task_supersession" in combined, combined
    assert _lock_dispatch_id(lock_path) == "seat-parent", combined
    assert child_id not in _lock_dispatch_id(lock_path)
    assert (seat / "keep-me.txt").read_text(encoding="utf-8") == "still here\n"


def _finish_registered_occupancy(repo: Path, dispatch_id: str) -> Path:
    """Finish a seat and leave its occupancy lock file registered."""
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        lease.path, dispatch_id
    )
    occupancy.release()
    path = lease.path
    finish_seat_holder(lease)
    return path


def test_dispatcher_self_heals_canonical_lock_from_managed_seat_context(
    tmp_path: Path,
) -> None:
    """A terminal main-checkout lock is healed when dispatch starts in a seat."""
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    controller_seat = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "controller-seat"
    )
    dispatch_id = "finished-in-place"
    lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        repo, dispatch_id
    )
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
    lock.release()
    lock_path.write_text(
        json.dumps({
            "dispatch_id": dispatch_id,
            "pid": 2**30,
            "start_token": "exited-in-place-worker",
        }) + "\n",
        encoding="utf-8",
    )
    goalflight_ledger.write_record({
        "dispatch_id": dispatch_id,
        "project_root": str(repo),
        "worker_cwd": str(repo),
        "state": "complete",
        "worker_pid": 2**30,
        "worker_identity": {
            "pid": 2**30,
            "start_token": "exited-in-place-worker",
        },
        "worker_still_alive": False,
    })
    assert goalflight_worktree_pool._repo_clean_report(controller_seat.path).clean

    marker = tmp_path / "dispatcher-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd(), encoding='utf-8')"
    )
    payload: dict = {}
    try:
        proc = subprocess.run(
            _dispatch_cmd(tmp_path, repo, "after-finished-in-place", sys.executable, "-c", worker),
            cwd=str(controller_seat.path),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 0, combined
        payload = _launched_payload(proc.stdout)
        assert payload.get("dispatch_id") == "after-finished-in-place", combined
        seat = Path(payload["worktree_path"]).resolve()
        assert seat == (repo / "worktrees" / "s-2").resolve(), payload
        assert not lock_path.exists(), combined
        assert "repo_not_clean" not in combined, combined
        deadline = time.time() + 10
        while time.time() < deadline and not marker.exists():
            time.sleep(0.05)
        assert marker.exists(), combined
        assert Path(marker.read_text(encoding="utf-8")).resolve() == seat
    finally:
        _kill_launch_pids(payload)
        controller_seat.release()


def _kill_launch_pids(payload: dict) -> None:
    for key in ("worker_pid", "watcher_pid", "caffeinate_pid"):
        pid = payload.get(key)
        if not pid:
            continue
        try:
            os.kill(int(pid), signal.SIGKILL)
        except (ProcessLookupError, OSError, ValueError):
            pass


def test_unclean_admin_lock_skip_launches_next_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unclean admin lock is a skip. The next seat still launches once."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=2)
    stale = _finish_registered_occupancy(repo, "stale-admin-lock")
    kept = _finish_registered_occupancy(repo, "kept-seat")
    shutil.rmtree(stale)
    report = goalflight_worktree_pool._repo_clean_report(repo)
    assert not report.clean
    assert any("admin_not_clean" in item for item in report.items), report.items
    marker = tmp_path / "unclean-next-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd(), encoding='utf-8')"
    )
    payload: dict = {}
    try:
        proc = subprocess.run(
            _dispatch_cmd(
                tmp_path,
                repo,
                "unclean-admin-next",
                sys.executable,
                "-c",
                worker,
            ),
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 0, combined
        launch_lines = [
            line
            for line in proc.stdout.splitlines()
            if line.startswith("DISPATCH-LAUNCHED ")
        ]
        assert len(launch_lines) == 1, proc.stdout
        payload = json.loads(launch_lines[0][len("DISPATCH-LAUNCHED ") :])
        assert payload["dispatch_id"] == "unclean-admin-next"
        seat = Path(payload["worktree_path"]).resolve()
        assert seat == kept.resolve(), (seat, kept)
        assert seat.name == "s-2"
        deadline = time.time() + 10
        while time.time() < deadline and not marker.exists():
            time.sleep(0.05)
        assert marker.exists(), combined
        assert Path(marker.read_text(encoding="utf-8")).resolve() == seat
        for forbidden in (
            "repo_not_clean",
            "refusing",
            "NOT LAUNCHED",
            "operator must inspect",
        ):
            assert forbidden not in combined, (forbidden, combined)
        assert combined.count("WARN: skipped worktree seats:") == 1, combined
        assert "launch continues" in combined
        assert "s-1" in combined
        assert f"dispatched {payload['dispatch_id']}" in proc.stderr
    finally:
        _kill_launch_pids(payload)


def test_unclean_admin_lock_refusal_spawns_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real refusal names the unclean lock and does not start a worker."""
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    env = _env(tmp_path, seats=1)
    stale = _finish_registered_occupancy(repo, "only-unclean-admin")
    shutil.rmtree(stale)
    report = goalflight_worktree_pool._repo_clean_report(repo)
    assert not report.clean
    assert any("admin_not_clean" in item for item in report.items), report.items
    marker = tmp_path / "refused-cwd"
    worker = (
        "from pathlib import Path; import os; "
        f"Path({str(marker)!r}).write_text(os.getcwd(), encoding='utf-8')"
    )
    payload: dict = {}
    try:
        proc = subprocess.run(
            _dispatch_cmd(
                tmp_path,
                repo,
                "unclean-admin-refused",
                sys.executable,
                "-c",
                worker,
            ),
            cwd=str(repo),
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        combined = proc.stdout + proc.stderr
        assert proc.returncode == 2, combined
        assert "DISPATCH-LAUNCHED" not in proc.stdout, proc.stdout
        assert "DISPATCH-START" not in proc.stdout, proc.stdout
        assert "repo_not_clean" in combined, combined
        assert "refusing to git worktree add" in combined, combined
        assert "launch continues" not in combined, combined
        assert not (repo / "worktrees" / "s-2").exists()
        for line in proc.stdout.splitlines():
            if line.startswith("DISPATCH-LAUNCHED "):
                payload = json.loads(line[len("DISPATCH-LAUNCHED ") :])
        time.sleep(0.4)
        assert not marker.exists(), combined
    finally:
        _kill_launch_pids(payload)


def test_skipped_worktree_seats_are_visible_on_stderr_and_status() -> None:
    """A continued launch warns. A real refusal still prints the skip JSON."""
    rows = (("s-1", "stale_registration"),)
    args = SimpleNamespace(
        dispatch_id="skip-visible",
        agent="test",
        shape="bash",
        dispatch_warnings=[],
    )
    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
        goalflight_dispatch._note_skipped_worktree_seats(args, rows)
        goalflight_dispatch._emit_dispatch_warnings(args.dispatch_warnings)
        failure = goalflight_worktree_pool.WorktreeSeatUnavailable(
            "pool exhausted",
            skipped_slots=rows,
        )
        goalflight_dispatch._emit_skipped_worktree_seat_failure(failure)
    text = buf.getvalue()
    payloads = [
        json.loads(line)
        for line in text.splitlines()
        if line.startswith("{")
    ]
    assert payloads == [
        {"skipped_worktree_seats": [{"reason": "stale_registration", "seat": "s-1"}]},
    ]
    assert (
        "goalflight_dispatch: WARN: skipped worktree seats: "
        "s-1=stale_registration; launch continues"
        in text
    )
    assert text.count("WARN: skipped worktree seats:") == 1
    metadata = goalflight_dispatch._prelaunch_status_metadata(args)
    assert metadata["skipped_worktree_seats"] == [
        {"seat": "s-1", "reason": "stale_registration"}
    ]
    assert "seat_skip_detail" not in metadata


def test_skipped_worktree_seat_status_is_bounded_by_rows_and_bytes() -> None:
    args = SimpleNamespace(
        dispatch_id="bounded-skip-status",
        agent="codex",
        shape="bash",
        _skipped_worktree_seats=[
            {"seat": f"s-{index}", "reason": "r" * 900}
            for index in range(20)
        ]
    )
    metadata = goalflight_dispatch._prelaunch_status_metadata(args)
    encoded = json.dumps(metadata["skipped_worktree_seats"], ensure_ascii=False).encode()
    assert len(metadata["skipped_worktree_seats"]) <= 12
    assert len(encoded) <= 4096
    assert len(metadata["skipped_worktree_seats"]) < 20
    launch_rows, launch_more = goalflight_dispatch._bounded_skipped_worktree_seat_rows(
        [
            {"seat": f"s-{index}", "reason": "stale"}
            for index in range(20)
        ]
    )
    assert len(launch_rows) == 12
    assert launch_more == 8
    shown, more = goalflight_dispatch._bounded_skipped_worktree_seat_rows(
        [{"seat": "s-1", "reason": "x" * 10000}]
    )
    assert shown == [{"seat": "s-1", "reason": "x" * 1024}]
    assert more == 0


def test_recovery_keep_and_quarantine_refs_include_nanosecond_stamps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    (repo / ".gitignore").write_text("*.local\n", encoding="utf-8")
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-m", "ignore local files")
    monkeypatch.chdir(repo)

    parent_id = "stamped-recovery-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    (parent.path / "unfinished.local").write_bytes(b"unfinished work\n")
    _git(parent.path, "add", "-f", "unfinished.local")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "stamped-recovery-child"
    )
    try:
        assert reclaimer.keep_ref and reclaimer.quarantine_branch
        keep_name = reclaimer.keep_ref.rsplit("/", 1)[-1]
        assert keep_name.startswith("head-")
        assert keep_name.split("-", 2)[1].isdecimal()
        assert reclaimer.quarantine_branch.rsplit("-", 2)[-2].isdecimal()
    finally:
        reclaimer.release()


def test_resume_refuses_when_current_occupant_quarantine_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    (repo / ".gitignore").write_text("*.local\n", encoding="utf-8")
    (repo / "staged.txt").write_text("base staged\n", encoding="utf-8")
    _git(repo, "add", ".gitignore", "staged.txt")
    _git(repo, "commit", "-m", "add ignored and staged test paths")
    monkeypatch.chdir(repo)

    parent_id = "quarantine-failure-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "shared.local").write_bytes(b"parent payload\n")
    _git(seat, "add", "-f", "shared.local")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "quarantine-failure-current")
    (seat / "shared.local").write_bytes(b"ignored current payload\n")
    (seat / "staged.txt").write_text("staged payload\n", encoding="utf-8")
    _git(seat, "add", "staged.txt")
    (seat / "staged.txt").write_text("different working payload\n", encoding="utf-8")
    _write_seat_holder_record(
        "quarantine-failure-current",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()

    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="quarantine-failure-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="separate staged and working versions",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)
    assert (seat / "staged.txt").read_text(encoding="utf-8") == (
        "different working payload\n"
    )
    assert (seat / "shared.local").read_bytes() == b"ignored current payload\n"
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    stashes = list(stash_parent.glob("*-quarantine-failure-current")) if stash_parent.exists() else []
    assert not stashes


def test_resume_restores_deleted_and_renamed_paths_exactly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    (repo / ".gitignore").write_text(
        "deleted.txt\nrename-old.txt\n", encoding="utf-8"
    )
    _git(repo, "add", ".gitignore")
    _git(repo, "commit", "-m", "ignore deleted fixture paths")
    (repo / "deleted.txt").write_bytes(b"must stay deleted\x00\xff\n")
    (repo / "rename-old.txt").write_bytes(b"renamed bytes\x00\xff\n")
    _git(repo, "add", "-f", "deleted.txt", "rename-old.txt")
    _git(repo, "commit", "-m", "add delete and rename fixtures")
    monkeypatch.chdir(repo)

    parent_id = "exact-restore-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    original_head = _git(seat, "rev-parse", "HEAD")
    (seat / "deleted.txt").unlink()
    _git(seat, "mv", "rename-old.txt", "rename-new.txt")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, "exact-restore-reclaimer")
    _write_seat_holder_record(
        "exact-restore-reclaimer",
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="exact-restore-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )

    resumed = goalflight_dispatch._bind_dispatch_worktree(args)
    try:
        assert _git(seat, "rev-parse", "HEAD") == original_head
        assert not (seat / "deleted.txt").exists()
        assert not (seat / "rename-old.txt").exists()
        assert (seat / "rename-new.txt").read_bytes() == b"renamed bytes\x00\xff\n"
    finally:
        resumed.release()


def test_resume_ignores_newer_quarantine_in_another_lineage_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "snapshot-order-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(seat, "rev-parse", "HEAD")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    keep_ref = f"refs/goalflight/keep/{parent_id}/head"
    newer_lineage_ref = (
        f"refs/heads/goalflight/quarantine/s-1-{parent_id}-"
        "20400101T000000000000Z"
    )
    latest_ref = (
        f"refs/heads/goalflight/quarantine/s-1-{parent_id}-"
        "20300101T000000000000Z"
    )
    _git(repo, "update-ref", keep_ref, head)
    base_tree = _git(repo, "rev-parse", f"{head}^{{tree}}")
    stale_commit = _git(
        repo, "commit-tree", base_tree, "-p", head, "-m", "older snapshot"
    )
    index_path = tmp_path / "latest.index"
    index_env = {**os.environ, "GIT_INDEX_FILE": str(index_path)}
    blob = subprocess.run(
        ["git", "hash-object", "-w", "--stdin"],
        cwd=repo,
        input=b"latest snapshot\n",
        stdout=subprocess.PIPE,
        check=True,
    ).stdout.decode().strip()
    subprocess.run(
        ["git", "read-tree", head], cwd=repo, env=index_env, check=True
    )
    subprocess.run(
        [
            "git", "update-index", "--add", "--cacheinfo",
            f"100644,{blob},latest.txt",
        ],
        cwd=repo,
        env=index_env,
        check=True,
    )
    latest_tree = subprocess.run(
        ["git", "write-tree"], cwd=repo, env=index_env,
        stdout=subprocess.PIPE, check=True,
    ).stdout.decode().strip()
    latest_commit = _git(
        repo, "commit-tree", latest_tree, "-p", head, "-m", "latest snapshot"
    )
    _git(repo, "update-ref", newer_lineage_ref, stale_commit)
    _git(repo, "update-ref", latest_ref, latest_commit)

    reclaimer_id = "z-latest-reclaimer"
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, reclaimer_id)
    _write_seat_holder_record(
        reclaimer_id,
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=keep_ref,
        worktree_quarantine_ref=latest_ref,
    )
    reclaimer.release()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": "a-newer-reclaimer",
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "project_root": str(repo),
            "worktree_reclaimed_dispatch_id": parent_id,
            "worktree_keep_ref": keep_ref,
            "worktree_quarantine_ref": newer_lineage_ref,
        }
    )

    assert goalflight_dispatch._resume_recovery_refs_for_parent(
        repo, parent_id
    ) == [keep_ref, latest_ref]
    assert _git(repo, "rev-parse", "--verify", f"{newer_lineage_ref}^{{commit}}") == stale_commit
    assert _git(repo, "rev-parse", "--verify", f"{latest_ref}^{{commit}}") == latest_commit


def test_failed_recycled_restore_leaves_seat_allocatable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import goalflight_seat_dedupe

    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (False, None, None),
    )
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "failed-restore-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    (seat / "tracked.txt").write_text("parent bytes\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer_id = "failed-restore-reclaimer"
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, reclaimer_id)
    (seat / "reclaimer-commit.txt").write_text("saved occupant head\n", encoding="utf-8")
    _git(seat, "add", "reclaimer-commit.txt")
    _git(seat, "commit", "-m", "save current occupant head")
    reclaimer_head = _git(seat, "rev-parse", "HEAD")
    _write_seat_holder_record(
        reclaimer_id,
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=reclaimer.keep_ref,
        worktree_quarantine_ref=reclaimer.quarantine_branch,
    )
    reclaimer.release()

    def fail_after_partial_restore(path: Path, **_kwargs) -> None:
        (path / "partial-restore.txt").write_text("partial\n", encoding="utf-8")
        raise goalflight_worktree_pool.WorktreeSeatResetRefused("restore failed")

    restore_quarantined_worktree = (
        goalflight_worktree_pool._restore_quarantined_worktree
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_restore_quarantined_worktree",
        fail_after_partial_restore,
    )
    args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="failed-restore-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused, match="restore failed"
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)
    branch_after_restore = _git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    assert branch_after_restore == f"worktree/{reclaimer_id}", (
        f"failed restore left branch {branch_after_restore!r} at "
        f"{_git(seat, 'rev-parse', 'HEAD')}, expected reclaimer head {reclaimer_head}"
    )
    assert _git(seat, "rev-parse", "HEAD") == reclaimer_head
    reclaimer_keep_refs = _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        f"refs/goalflight/keep/{reclaimer_id}/",
    ).splitlines()
    assert any(
        ref.rsplit("/", 1)[-1].startswith("head-")
        and _git(repo, "rev-parse", ref) == reclaimer_head
        for ref in reclaimer_keep_refs
    )
    assert not _git(
        repo,
        "for-each-ref",
        "--format=%(refname)",
        f"refs/goalflight/restored/{parent_id}/",
    )

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_restore_quarantined_worktree",
        restore_quarantined_worktree,
    )
    retry = goalflight_worktree_pool.acquire_worktree_seat(repo, "after-failed-restore")
    try:
        assert retry.path == seat
        assert retry.quarantine_branch is None
        stash = _seat_payload_stash(seat, reclaimer_id)
        assert (stash / "payload" / "partial-restore.txt").read_text(
            encoding="utf-8"
        ) == "partial\n"
    finally:
        retry.release()


def test_resume_of_resume_falls_back_to_its_branch_tip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "consumed-snapshot-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    saved_head = _git(seat, "rev-parse", "HEAD")
    (seat / "preserved.txt").write_text("recovered work\n", encoding="utf-8")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    reclaimer_id = "consumed-snapshot-reclaimer"
    reclaimer = goalflight_worktree_pool.acquire_worktree_seat(repo, reclaimer_id)
    keep_ref = reclaimer.keep_ref
    quarantine_ref = reclaimer.quarantine_branch
    assert keep_ref and quarantine_ref is None
    _write_seat_holder_record(
        reclaimer_id,
        repo,
        reclaimer,
        state="complete",
        worktree_reclaimed_dispatch_id=parent_id,
        worktree_keep_ref=keep_ref,
        worktree_quarantine_ref=quarantine_ref,
    )
    reclaimer.release()

    first_args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id=parent_id,
        dispatch_id="consumed-snapshot-child",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    first = goalflight_dispatch._bind_dispatch_worktree(first_args)
    try:
        assert _git(seat, "rev-parse", "HEAD") == saved_head
        assert (seat / "preserved.txt").read_text(encoding="utf-8") == "recovered work\n"
        (seat / "child-commit.txt").write_text("new child work\n", encoding="utf-8")
        _git(seat, "add", "child-commit.txt")
        _git(seat, "commit", "-m", "commit after recovery")
        child_head = _git(seat, "rev-parse", "HEAD")
    finally:
        first.release()

    _write_seat_holder_record(
        "consumed-snapshot-child",
        repo,
        first,
        state="blocked",
        parent_dispatch_id=parent_id,
    )
    second_args = SimpleNamespace(
        worktree="HEAD",
        parent_dispatch_id="consumed-snapshot-child",
        dispatch_id="consumed-snapshot-grandchild",
        project_root=str(repo),
        cwd=str(seat),
        skip_seat_reset=True,
        in_place=False,
        controller_label=None,
        _worktree_seat=None,
    )
    child_record = goalflight_ledger.read_record("consumed-snapshot-child")
    assert child_record is not None
    assert goalflight_dispatch._resume_recovery_refs_for_parent(
        repo, "consumed-snapshot-child"
    ) == []
    goalflight_dispatch._validate_resume_worktree_source(
        "consumed-snapshot-child", child_record, seat
    )
    second = goalflight_dispatch._bind_dispatch_worktree(second_args)
    try:
        assert second.path == seat
        assert _git(seat, "rev-parse", "HEAD") == child_head
        assert _git(repo, "rev-parse", f"{keep_ref}^{{commit}}") == saved_head
        assert not list(
            goalflight_worktree_pool._seat_payload_stash_parent(seat).glob(
                f"s-1-{parent_id}-*"
            )
        )
    finally:
        second.release()


def test_resume_ignores_unrecorded_snapshots_and_restore_markers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "unrecorded-snapshot-parent"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(seat, "rev-parse", "HEAD")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")
    stamp = time.time_ns()
    _git(
        repo,
        "update-ref",
        f"refs/goalflight/keep/{parent_id}/head-{stamp}-{head[:12]}",
        head,
    )
    _git(
        repo,
        "update-ref",
        f"refs/goalflight/restored/{parent_id}/{stamp}-{head[:12]}",
        head,
    )
    _git(
        repo,
        "update-ref",
        f"refs/heads/goalflight/quarantine/s-1-{parent_id}-{stamp}",
        head,
    )

    assert goalflight_dispatch._resume_recovery_refs_for_parent(repo, parent_id) == []


def test_branch_refusal_does_not_clean_untracked_files_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    owner = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "branch-refusal-owner", base="HEAD"
    )
    seat = owner.path
    base = _git(seat, "rev-parse", "HEAD")
    target_branch = "worktree/branch-refusal-parent"
    _git(repo, "branch", target_branch, base)
    external = tmp_path / "external-checkout"
    _git(repo, "worktree", "add", str(external), target_branch)
    preserved = seat / "untracked-before-refusal.txt"
    preserved.write_bytes(b"must remain before branch refusal\x00\xff\n")
    try:
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
            goalflight_worktree_pool._prepare_seat_checkout(
                seat,
                branch=target_branch,
                base_commit=base,
                keep_id="branch-refusal-resume-child",
            )
        assert preserved.read_bytes() == b"must remain before branch refusal\x00\xff\n"
    finally:
        owner.release()
        _git(repo, "worktree", "remove", "--force", str(external))


def test_reclaimed_read_only_resume_prompt_names_the_new_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    base = _git(repo, "rev-parse", "HEAD")
    old_path = tmp_path / "reclaimed-read-only-seat"
    new_path, _selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "readonly-prompt-seed", base=base
    )
    prompt = tmp_path / "resume-prompt.md"
    prompt.write_text("Continue the review.\n", encoding="utf-8")
    args = SimpleNamespace(
        cwd=str(old_path),
        parent_dispatch_id="readonly-prompt-parent",
        dispatch_id="readonly-prompt-child",
        read_only=True,
    )
    try:
        goalflight_dispatch._record_shared_read_only_worktree(
            args, new_path, base, hold
        )
        assembled = goalflight_dispatch._materialize_steer_prompt(
            str(prompt),
            tmp_path,
            args.dispatch_id,
            agent="codex",
            resume_cwd_notice=args._resume_cwd_notice,
            read_only=True,
        )
        text = Path(assembled).read_text(encoding="utf-8")
        assert f"Your previous checkout path {old_path} was reclaimed" in text
        assert f"you are now in {new_path}" in text
        assert f"do not read {old_path}" in text
        assert goalflight_dispatch.COMMIT_CUSTODY_PREAMBLE not in text
    finally:
        if hold is not None:
            hold.release()


def test_resume_ignores_recovery_refs_not_recorded_on_its_own_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "crash-before-reclaim-record"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    head = _git(seat, "rev-parse", "HEAD")
    parent.release()
    _write_seat_holder_record(parent_id, repo, parent, state="blocked")

    keep_ref = f"refs/goalflight/keep/{parent_id}/head"
    quarantine_ref = (
        f"refs/heads/goalflight/quarantine/s-1-{parent_id}-"
        "20261016T120000000000Z"
    )
    commit = _git(
        repo,
        "commit-tree",
        _git(repo, "rev-parse", f"{head}^{{tree}}"),
        "-p",
        head,
        "-m",
        "recovery without ledger row",
    )
    _git(repo, "update-ref", keep_ref, head)
    _git(repo, "update-ref", quarantine_ref, commit)

    assert goalflight_dispatch._resume_recovery_refs_for_parent(repo, parent_id) == []


def test_raw_read_only_command_gets_a_writer_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    args = SimpleNamespace(
        agent="codex",
        shape="bash",
        read_only=True,
        os_sandbox=None,
        worker=["--", "sh", "-c", "touch writable.txt"],
        project_root=str(repo),
        cwd=None,
        worktree=None,
        worktree_root=None,
        dispatch_id="raw-read-only-writer",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        _worktree_seat=None,
    )

    lease = goalflight_dispatch._bind_dispatch_worktree(args)
    assert lease is not None
    try:
        assert args.cwd == str(lease.path)
        assert lease.path.parent == goalflight_worktree_pool.repository_worktree_root(repo)
        assert lease.path.parent.name != goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
    finally:
        lease.release_unlaunched()


def test_s7_prelaunch_child_attribution_uses_resume_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "7")
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    fillers = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"filler-{index}")
        for index in range(6)
    ]
    parent_id = "example-dispatch-1"
    resume_id = "example-resume-2"
    child_id = "example-resume-3"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    assert seat.name == "s-7"
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)

    resume = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        resume_id,
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id=parent_id,
    )
    _write_terminal_seat_record(
        resume_id, repo, seat, parent_dispatch_id=parent_id
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": resume_id,
            "project_root": str(repo),
            "state": "failed",
            "terminal_state": "error",
            "prelaunch_failure": True,
            "worker_pid": None,
            "worker_identity": None,
            "codex_session_id": "inherited-session",
            "engine_session_id": "inherited-session",
        }
    )
    goalflight_worktree_pool._write_occupant(
        resume._lock_file,
        seat_name=seat.name,
        dispatch_id=child_id,
    )

    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable
        ) as busy:
            goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "resume-while-live-holder",
                occupy_path=seat,
                reset=False,
                expected_prior_dispatch_id=resume_id,
            )
        assert not isinstance(busy.value, goalflight_worktree_pool.WorktreeSeatReclaimed)
    finally:
        resume.release()

    _rewrite_test_seat_lock_identity_dead(
        repo, seat.name
    )

    resumed = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "resume-after-prelaunch-child",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id=resume_id,
    )
    try:
        assert resumed.path == seat
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{parent_id}"
    finally:
        resumed.release()
        for lease in fillers:
            lease.release()


@pytest.mark.parametrize("lock_identity", ["live", "unknown", "dead"])
def test_prelaunch_attribution_keeps_raw_lock_owner_for_validation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_identity: str,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "raw-lock-parent"
    resume_id = "raw-lock-resume"
    child_id = "raw-lock-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [],
    )

    resume = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        resume_id,
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id=parent_id,
    )
    _write_terminal_seat_record(
        resume_id, repo, seat, parent_dispatch_id=parent_id
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": resume_id,
            "project_root": str(repo),
            "state": "failed",
            "terminal_state": "error",
            "prelaunch_failure": True,
            "worker_pid": None,
            "worker_identity": None,
        }
    )
    goalflight_worktree_pool._write_occupant(
        resume._lock_file,
        seat_name=seat.name,
        dispatch_id=child_id,
    )
    assert goalflight_worktree_pool._attribute_prelaunch_seat_holder(
        seat,
        child_id,
        project_root=repo,
        lock_metadata=goalflight_worktree_pool._lock_metadata(resume._lock_file),
    ) == resume_id
    if lock_identity == "unknown":
        metadata = goalflight_worktree_pool._lock_metadata(resume._lock_file)
        metadata.update(pid=None, start_token=None)
        resume._lock_file.seek(0)
        resume._lock_file.truncate()
        json.dump(metadata, resume._lock_file, sort_keys=True)
        resume._lock_file.write("\n")
        resume._lock_file.flush()
    elif lock_identity == "dead":
        _mark_test_seat_lock_identity_dead(resume._lock_file)
    resume.release()

    census_calls: list[bool] = []

    def clear_census(*, timeout_s: float):
        census_calls.append(True)
        return []

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", clear_census
    )
    if lock_identity == "dead":
        reclaimed = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "raw-lock-retry",
            occupy_path=seat,
            reset=True,
        )
        assert reclaimed.path == seat
        reclaimed.release()
        return

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as retained:
        goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "raw-lock-retry",
            occupy_path=seat,
            reset=True,
        )

    expected_reason = (
        "identity_live" if lock_identity == "live" else "identity_unknown"
    )
    assert retained.value.reason == expected_reason
    assert census_calls == []


def test_prelaunch_attribution_refuses_a_seat_reset_to_another_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "7")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    fillers = [
        goalflight_worktree_pool.acquire_worktree_seat(repo, f"filler-{index}")
        for index in range(6)
    ]
    branch_owner_id = "example-resume-4"
    resume_parent_id = "example-resume-2"
    child_id = "example-resume-3"
    unrelated_id = "unrelated-reset-dispatch"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, branch_owner_id)
    seat = parent.path
    assert seat.name == "s-7"
    parent.release()
    _write_terminal_seat_record(branch_owner_id, repo, seat)
    resume_parent = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        resume_parent_id,
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id=branch_owner_id,
    )
    _write_terminal_seat_record(
        resume_parent_id, repo, seat, parent_dispatch_id=branch_owner_id
    )
    resume_parent.release()
    _rewrite_test_seat_lock_identity_dead(
        repo, seat.name
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": resume_parent_id,
            "project_root": str(repo),
            "state": "failed",
            "terminal_state": "error",
            "prelaunch_failure": True,
        }
    )
    reset = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        unrelated_id,
        occupy_path=seat,
        reset=True,
        expected_prior_dispatch_id=resume_parent_id,
    )
    reset.release()
    _write_terminal_seat_record(unrelated_id, repo, seat)
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as handle:
        goalflight_worktree_pool._write_occupant(
            handle, seat_name=seat.name, dispatch_id=child_id
        )
        _mark_test_seat_lock_identity_dead(handle)

    try:
        try:
            admitted = goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "resume-after-unrelated-reset",
                occupy_path=seat,
                reset=False,
                expected_prior_dispatch_id=resume_parent_id,
            )
        except goalflight_worktree_pool.WorktreeSeatError:
            pass
        else:
            admitted.release()
            pytest.fail("resume adopted a seat reset to an unrelated branch")
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{unrelated_id}"
        )
        assert _lock_dispatch_id(lock_path) == child_id
    finally:
        for lease in fillers:
            lease.release()


@pytest.mark.parametrize("evidence", ["identity", "cwd", "spawn"])
def test_prelaunch_attribution_refuses_worker_evidence_on_child(
    evidence: str, tmp_path: Path
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "live-evidence-parent"
    child_id = "live-evidence-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    worker_evidence = {
        "identity": {
            "worker_pid": os.getpid(),
            "worker_identity": goalflight_ledger.process_identity(os.getpid()),
        },
        "cwd": {"worker_cwd": str(seat)},
        "spawn": {"worker_spawn_attempted": True},
    }[evidence]
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": parent_id,
            "project_root": str(repo),
            "state": "failed",
            "terminal_state": "error",
            "prelaunch_failure": True,
            **worker_evidence,
        }
    )
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as handle:
        goalflight_worktree_pool._write_occupant(
            handle, seat_name=seat.name, dispatch_id=child_id
        )

    try:
        admitted = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "resume-live-child",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id=parent_id,
        )
    except goalflight_worktree_pool.WorktreeSeatError:
        pass
    else:
        admitted.release()
        pytest.fail(f"resume adopted a seat with {evidence} evidence on its child")
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{parent_id}"
    assert _lock_dispatch_id(lock_path) == child_id


def test_prelaunch_row_after_reset_cannot_resume_onto_old_parent_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "reset-lineage-parent"
    child_id = "reset-lineage-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    child = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        child_id,
        occupy_path=seat,
        reset=True,
        expected_prior_dispatch_id=parent_id,
    )
    child.release_unlaunched()
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": parent_id,
            "project_root": str(repo),
            "state": "failed",
            "terminal_state": "error",
            "prelaunch_failure": True,
            "worktree_path": str(seat),
            "worktree_branch": f"worktree/{child_id}",
        }
    )

    try:
        admitted = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "resume-reset-lineage-parent",
            occupy_path=seat,
            reset=False,
            expected_prior_dispatch_id=parent_id,
        )
    except goalflight_worktree_pool.WorktreeSeatError:
        pass
    else:
        admitted.release()
        pytest.fail("resume adopted a child branch as its old parent's checkout")
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{child_id}"
    assert _lock_dispatch_id(
        goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    ) == child_id


def test_prelaunch_withdrawal_clears_child_lock_via_parent_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    parent_id = "withdraw-parent"
    child_id = "withdraw-prelaunch-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)
    child = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": child_id,
        "parent_dispatch_id": parent_id,
        "project_root": str(repo),
        "state": "failed",
        "terminal_state": "error",
        "prelaunch_failure": True,
        "worker_pid": None,
        "worker_identity": None,
        "engine_session_id": "inherited-session",
    }
    goalflight_ledger.write_record(child)
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        repo,
        seat.name,
        controller_label=goalflight_worktree_pool.default_controller_ring_label(
            None, project_root=repo
        ),
    )
    with lock_path.open("r+", encoding="utf-8") as handle:
        goalflight_worktree_pool._write_occupant(
            handle, seat_name=seat.name, dispatch_id=child_id
        )
    monkeypatch.setattr(
        goalflight_worktree_pool.goalflight_compat,
        "process_identity_matches",
        lambda *_args, **_kwargs: False,
    )

    goalflight_dispatch._release_withdrawn_worktree(child, child_id)

    assert _lock_dispatch_id(lock_path) == parent_id
    resumed = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        "withdraw-parent-resume",
        occupy_path=seat,
        reset=False,
        expected_prior_dispatch_id=parent_id,
    )
    resumed.release()


def test_successful_reset_keeps_lock_text_on_new_branch_when_unlaunched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    parent_id = "reset-parent"
    child_id = "reset-prelaunch-child"
    parent = goalflight_worktree_pool.acquire_worktree_seat(repo, parent_id)
    seat = parent.path
    parent.release()
    _write_terminal_seat_record(parent_id, repo, seat)

    (repo / "tracked.txt").write_text("advanced base\n", encoding="utf-8")
    _git(repo, "add", "tracked.txt")
    _git(repo, "commit", "-m", "advance base")
    new_base = _git(repo, "rev-parse", "HEAD")
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo,
        child_id,
        occupy_path=seat,
        base=new_base,
        reset=True,
        expected_prior_dispatch_id=parent_id,
    )
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        repo,
        seat.name,
        controller_label=goalflight_worktree_pool.default_controller_ring_label(
            None, project_root=repo
        ),
    )
    lease.release_unlaunched()

    assert _lock_dispatch_id(lock_path) == child_id
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == f"worktree/{child_id}"


def test_dirty_shared_review_checkout_returns_typed_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _make_repo(tmp_path)
    monkeypatch.chdir(repo)
    base = _git(repo, "rev-parse", "HEAD")
    shared, _base_commit = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )
    (shared / "dirty-review.txt").write_text("uncommitted\n", encoding="utf-8")
    args = SimpleNamespace(
        agent="codex",
        shape="bash",
        read_only=True,
        os_sandbox=None,
        worker=[],
        project_root=str(repo),
        cwd=None,
        worktree="HEAD",
        worktree_root=None,
        dispatch_id="dirty-shared-review",
        controller_label=None,
        skip_seat_reset=False,
        in_place=False,
        _worktree_seat=None,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="read-only review checkout unavailable",
    ):
        goalflight_dispatch._bind_dispatch_worktree(args)
    assert not (repo / "worktrees" / "s-1").exists()


def _make_release_seat_dispatch(tmp_path: Path, dispatch_id: str):
    repo = _make_repo(tmp_path)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    finish_seat_holder(lease)
    _rewrite_seat_holder_as_dead(repo, seat.name, dispatch_id)
    authority = goalflight_journal.open_or_create_journal(repo)
    prepared = authority.prepare_attempt(
        dispatch_id,
        owner_controller_label="owner",
        owner_session_nonce="release-seat-test",
    )
    assert prepared.committed and prepared.value is not None
    terminal = authority.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="complete",
        observation={"state": "complete"},
    )
    assert terminal.committed
    identity = {"pid": 2147483647, "start_token": "exited-test-worker"}
    record = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "state": "complete",
        "terminal_state": "complete",
        "controller_label": "owner",
        "worker_pid": identity["pid"],
        "worker_identity": identity,
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_id": seat.name,
        "worktree_path": str(seat),
        "worktree_branch": _git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
        "worktree_head": _git(seat, "rev-parse", "HEAD"),
    }
    goalflight_ledger.write_record(record)
    goalflight_dispatch._queue_entry_path(dispatch_id).parent.mkdir(
        parents=True, exist_ok=True
    )
    lock_path = goalflight_worktree_pool._seat_lock_root(repo) / f"{seat.name}.lock"
    return repo, seat, record, lock_path


def _release_seat_command(dispatch_id: str, *options: str) -> tuple[int, dict]:
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = goalflight_dispatch.main(
            ["release-seat", dispatch_id, "--controller-label", "owner", "--json", *options]
        )
    return code, json.loads(output.getvalue())


def test_release_seat_clean_integrated_dispatch_releases_and_allows_reuse(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-clean"
    )

    code, result = _release_seat_command("release-clean")

    assert code == 0 and result["status"] == "released", result
    assert result["integrated_into"] == "main"
    assert goalflight_ledger.read_record("release-clean")["seat_release"]["status"] == "released"
    assert lock_path.read_text(encoding="utf-8") == ""
    assert goalflight_worktree_gc._resumable_terminal_hold_reason(
        goalflight_ledger.read_record("release-clean")
    ) is None
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="no longer resumable because its seat was released",
    ):
        goalflight_dispatch._validate_resume_source("release-clean")

    next_lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "release-reuse")
    try:
        assert next_lease.path == seat
    finally:
        next_lease.release()


def test_release_seat_reclaims_preboot_holder_and_worker(
    tmp_path: Path,
    isolated_pool_state,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setattr(goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    repo, seat, record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-preboot-holder"
    )
    preboot_identity = {"pid": 2147483647, "start_token": "darwin:900:0"}
    lock_payload = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_payload.update(preboot_identity)
    lock_path.write_text(json.dumps(lock_payload, sort_keys=True) + "\n", encoding="utf-8")
    record.update(worker_pid=preboot_identity["pid"], worker_identity=preboot_identity)
    goalflight_ledger.write_record(record)

    code, result = _release_seat_command("release-preboot-holder")

    assert code == 0 and result["status"] == "released", result
    assert lock_path.read_text(encoding="utf-8") == ""
    assert seat.exists()


def test_pool_reclaims_preboot_holder_when_other_checks_pass(
    tmp_path: Path,
    isolated_pool_state,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.setattr(goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(goalflight_compat, "_current_boot_time", lambda: 1000.0)
    repo, seat, record, lock_path = _make_release_seat_dispatch(
        tmp_path, "pool-preboot-holder"
    )
    preboot_identity = {"pid": 2147483647, "start_token": "darwin:900:0"}
    lock_payload = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_payload.update(preboot_identity)
    lock_path.write_text(json.dumps(lock_payload, sort_keys=True) + "\n", encoding="utf-8")
    record.update(worker_pid=preboot_identity["pid"], worker_identity=preboot_identity)
    goalflight_ledger.write_record(record)

    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "pool-preboot-reuse")
    try:
        assert lease.path == seat
        assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
            "pool-preboot-reuse"
        )
    finally:
        lease.release()


def test_release_seat_serializes_with_codex_resume_claim_revalidation(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, _seat, record, _lock_path = _make_release_seat_dispatch(
        tmp_path, "release-resume-race"
    )
    session_id = "00000000-0000-4000-8000-000000000007"
    home = goalflight_dispatch._codex_dispatch_homes_dir() / "release-resume-race"
    rollout = (
        home
        / "sessions"
        / "2026"
        / "01"
        / "01"
        / f"rollout-2026-01-01T00-00-00-{session_id}.jsonl"
    )
    rollout.parent.mkdir(parents=True)
    rollout.write_text('{"type":"session_meta"}\n', encoding="utf-8")
    record.update(
        codex_session_id=session_id,
        codex_home=str(home),
        codex_home_owner_dispatch_id="release-resume-race",
    )
    goalflight_ledger.write_record(record)

    source = goalflight_dispatch._validate_resume_source("release-resume-race")
    assert source["session_id"] == session_id
    release_result: list[tuple[int, dict]] = []
    release_started = threading.Event()
    release_done = threading.Event()

    def release() -> None:
        release_started.set()
        release_result.append(_release_seat_command("release-resume-race"))
        release_done.set()

    with goalflight_dispatch._codex_resume_lock(home, session_id):
        thread = threading.Thread(target=release)
        thread.start()
        assert release_started.wait(5), "release worker did not start"
        assert not release_done.wait(0.1), "release must wait for resume claim lock"
        goalflight_dispatch._revalidate_codex_resume_claim(
            parent_dispatch_id="release-resume-race",
            expected_home=home,
            expected_session_id=session_id,
            expected_home_owner_dispatch_id="release-resume-race",
        )
    assert release_done.wait(5), "release did not resume after claim lock was released"
    thread.join(timeout=5)
    assert release_result[0][0] == 0 and release_result[0][1]["status"] == "released"
    with pytest.raises(
        goalflight_dispatch.DispatchUsageError,
        match="no longer resumable because its seat was released",
    ):
        goalflight_dispatch._revalidate_codex_resume_claim(
            parent_dispatch_id="release-resume-race",
            expected_home=home,
            expected_session_id=session_id,
            expected_home_owner_dispatch_id="release-resume-race",
        )


def test_release_seat_pins_tracked_changes_before_releasing(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-dirty"
    )
    (seat / "tracked.txt").write_text("dirty\n", encoding="utf-8")

    code, result = _release_seat_command("release-dirty")

    assert code == 0 and result["status"] == "released", result
    quarantine_ref = result["quarantine_ref"]
    assert _git(repo, "show", f"{quarantine_ref}:tracked.txt") == "dirty"
    assert (seat / "tracked.txt").read_text(encoding="utf-8") == "base\n"
    assert goalflight_ledger.read_record("release-dirty")["worktree_quarantine_ref"] == quarantine_ref
    assert lock_path.read_text(encoding="utf-8") == ""


@pytest.mark.parametrize("identity", ("missing", "dead"))
def test_release_refuses_live_seat_cwd_without_live_lock_identity(
    tmp_path: Path,
    isolated_pool_state: Path,
    identity: str,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"release-live-cwd-{identity}"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    lease.release()
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    payload = json.loads(lock_path.read_text(encoding="utf-8"))
    if identity == "missing":
        payload.pop("pid", None)
        payload.pop("start_token", None)
    else:
        payload.update(pid=2147483647, start_token="exited-test-worker")
    lock_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
        }
    )
    marker = seat / "written-after-quarantine.txt"
    marker.write_text("preserve active work\n", encoding="utf-8")
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        cwd=seat,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        assert worker.poll() is None
        callback_calls: list[Path] = []
        released, reason = goalflight_worktree_pool.release_worktree_for_dispatch(
            repo,
            seat,
            dispatch_id,
            before_release=lambda path, _lock: (
                callback_calls.append(path),
                marker.unlink(),
            ),
        )

        assert not released
        assert "worker_cwd_live" in reason
        assert callback_calls == []
        assert marker.read_text(encoding="utf-8") == "preserve active work\n"
    finally:
        worker.terminate()
        worker.wait(timeout=5)


@pytest.mark.parametrize("census_failure", ("raises", "unknown"))
def test_release_refuses_destructive_callback_when_cwd_census_is_unknown(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
    census_failure: str,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = f"release-unknown-census-{census_failure}"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    lease.release()
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    payload = json.loads(lock_path.read_text(encoding="utf-8"))
    payload.update(pid=2147483647, start_token="exited-test-worker")
    lock_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
        }
    )
    marker = seat / "preserve-on-unknown-census.txt"
    marker.write_text("preserve active work\n", encoding="utf-8")

    if census_failure == "raises":
        def fail_census(*, timeout_s: float):
            raise OSError("injected incomplete process census")

        monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", fail_census)
    else:
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_process_cwd_snapshot",
            lambda *, timeout_s: None,
        )

    callback_calls: list[Path] = []
    released, reason = goalflight_worktree_pool.release_worktree_for_dispatch(
        repo,
        seat,
        dispatch_id,
        before_release=lambda path, _lock: (
            callback_calls.append(path),
            marker.unlink(),
        ),
    )

    assert not released
    assert "worker_cwd_unknown" in reason
    assert callback_calls == []
    assert marker.read_text(encoding="utf-8") == "preserve active work\n"


def test_release_seat_resolves_missing_lock_identity_from_terminal_record(
    tmp_path: Path,
    isolated_pool_state,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-missing-identity"
    )
    lock_payload = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_payload.pop("pid", None)
    lock_payload.pop("start_token", None)
    lock_path.write_text(json.dumps(lock_payload, sort_keys=True) + "\n", encoding="utf-8")
    (seat / "must-not-reset.txt").write_text("retain this work\n", encoding="utf-8")
    code, result = _release_seat_command("release-missing-identity")

    assert code == 0 and result["status"] == "released", result
    assert result.get("quarantine_ref") is None
    assert not (seat / "must-not-reset.txt").exists()
    stash = _seat_payload_stash(seat, "release-missing-identity")
    assert (stash / "payload" / "must-not-reset.txt").read_text(
        encoding="utf-8"
    ) == "retain this work\n"
    assert lock_path.read_text(encoding="utf-8") == ""


def test_release_seat_native_dead_holder_with_occupied_census_skips_callback(
    tmp_path: Path,
    isolated_pool_state,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-native-occupied-census"
    )
    (seat / "must-not-reset.txt").write_text("retain this work\n", encoding="utf-8")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda *, timeout_s: [(os.getpid(), str(seat))],
    )
    callback_calls: list[Path] = []
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_prepare_seat_checkout",
        lambda path, **_kwargs: callback_calls.append(path),
    )

    code, result = _release_seat_command("release-native-occupied-census")

    assert code == 1 and result["reason_code"] == "seat_holder_unavailable", result
    assert "worker_cwd_live" in result["reason"]
    assert callback_calls == []
    assert (seat / "must-not-reset.txt").read_text(encoding="utf-8") == "retain this work\n"
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
        "release-native-occupied-census"
    )


def test_release_keeps_seat_flock_during_census(
    tmp_path: Path,
    isolated_pool_state: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _make_repo(tmp_path)
    dispatch_id = "release-flock-census-race"
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = lease.path
    lease.release()
    lock_path = goalflight_worktree_pool._candidate_lock_path(
        repo, seat, managed_root=seat.parent
    )
    lock_payload = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_payload.update(pid=2147483647, start_token="exited-test-worker")
    lock_path.write_text(
        json.dumps(lock_payload, sort_keys=True) + "\n", encoding="utf-8"
    )
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_path": str(seat),
        }
    )
    original_metadata = lock_path.read_text(encoding="utf-8")
    marker = seat / "preserve-during-census-race.txt"
    marker.write_text("preserve active work\n", encoding="utf-8")
    worker_processes: list[subprocess.Popen] = []
    claimant_acquired: list[bool] = []

    def census_with_claimant(*, timeout_s: float) -> list[tuple[int, str]]:
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            cwd=seat,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        worker_processes.append(worker)
        assert worker.poll() is None
        claimant = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import fcntl, sys\n"
                    "with open(sys.argv[1], 'r+') as lock:\n"
                    " try: fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                    " except BlockingIOError: sys.exit(3)\n"
                    " fcntl.flock(lock.fileno(), fcntl.LOCK_UN)\n"
                ),
                str(lock_path),
            ],
            cwd=seat,
            capture_output=True,
            text=True,
            timeout=5,
        )
        claimant_acquired.append(claimant.returncode == 0)
        return [(worker.pid, str(seat))]

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", census_with_claimant
    )
    try:
        released, reason = goalflight_worktree_pool.release_worktree_for_dispatch(
            repo,
            seat,
            dispatch_id,
            before_release=lambda path, _lock: marker.unlink(),
        )

        assert claimant_acquired == [False]
        assert not released
        assert "worker_cwd_live" in reason
        assert marker.read_text(encoding="utf-8") == "preserve active work\n"
        assert lock_path.read_text(encoding="utf-8") == original_metadata
    finally:
        for worker in worker_processes:
            worker.terminate()
            worker.wait(timeout=5)


def test_release_seat_refuses_unmerged_branch(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-unmerged"
    )
    (seat / "branch-only.txt").write_text("not integrated\n", encoding="utf-8")
    _git(seat, "add", "branch-only.txt")
    _git(seat, "commit", "-m", "unmerged work")

    code, result = _release_seat_command("release-unmerged")

    assert code == 1 and result["reason_code"] == "branch_not_integrated", result
    assert (seat / "branch-only.txt").exists()
    assert goalflight_ledger.read_record("release-unmerged").get("seat_release") is None
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == "release-unmerged"


def test_release_seat_accepts_work_pinned_under_heads_keep(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-pinned-branch"
    )
    head = _git(seat, "rev-parse", "HEAD^{commit}")
    _git(repo, "update-ref", "refs/heads/keep/release-pinned-branch", head)

    code, result = _release_seat_command("release-pinned-branch")

    assert code == 0 and result["status"] == "released", result
    assert goalflight_ledger.read_record("release-pinned-branch")["seat_release"][
        "status"
    ] == "released"
    assert lock_path.read_text(encoding="utf-8") == ""


def test_release_seat_retains_journal_terminal_without_worker_identity(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-no-ledger"
    )
    goalflight_ledger.record_path("release-no-ledger").unlink()

    code, result = _release_seat_command(
        "release-no-ledger", "--project-root", str(repo)
    )

    assert code == 1 and result["reason_code"] == "seat_holder_unavailable", result
    assert "identity_unknown" in result["reason"]
    assert seat.is_dir()
    assert goalflight_ledger.read_record("release-no-ledger") is None
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
        "release-no-ledger"
    )


def test_release_seat_refuses_non_owner(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _seat, _record, _lock_path = _make_release_seat_dispatch(
        tmp_path, "release-not-owner"
    )
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = goalflight_dispatch.main(
            [
                "release-seat",
                "release-not-owner",
                "--controller-label",
                "other",
                "--json",
            ]
        )
    result = json.loads(output.getvalue())

    assert code == 1 and result["reason_code"] == "not_owner", result
    assert goalflight_ledger.read_record("release-not-owner").get("seat_release") is None


def test_release_seat_stashes_untracked_files_for_resume(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-untracked"
    )
    (seat / "user-work.txt").write_text("keep me\n", encoding="utf-8")

    code, result = _release_seat_command("release-untracked")

    assert code == 0 and result["status"] == "released", result
    assert result.get("quarantine_ref") is None
    assert not (seat / "user-work.txt").exists()
    stashes = list(
        goalflight_worktree_pool._seat_payload_stash_parent(seat).glob(
            "s-1-release-untracked-*"
        )
    )
    assert len(stashes) == 1
    assert (stashes[0] / "payload" / "user-work.txt").read_text(
        encoding="utf-8"
    ) == "keep me\n"
    assert goalflight_ledger.read_record("release-untracked").get(
        "worktree_quarantine_ref"
    ) is None
    assert lock_path.read_text(encoding="utf-8") == ""


def test_release_seat_refuses_parent_preserved_seat_without_cleaning_it(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, child, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-preserved-child"
    )
    parent_id = "release-preserved-parent"
    parent = {
        "schema": goalflight_ledger.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "codex",
        "engine": "codex",
        "state": "complete",
        "terminal_state": "complete",
        "controller_label": "owner",
        "project_root": str(repo),
        "worker_cwd": str(seat),
        "worktree_path": str(seat),
        "worktree_branch": child["worktree_branch"],
    }
    goalflight_ledger.write_record(parent)
    child.update(
        parent_dispatch_id=parent_id,
        prelaunch_failure=True,
        worker_pid=None,
        worker_identity=None,
        worker_cwd=None,
    )
    goalflight_ledger.write_record(child)
    user_file = seat / "shared-user-data.txt"
    user_file.write_text("keep this shared checkout data\n", encoding="utf-8")

    code, result = _release_seat_command("release-preserved-child")

    assert code == 1 and result["reason_code"] == "seat_preserved_for_parent", result
    assert user_file.read_text(encoding="utf-8") == "keep this shared checkout data\n"
    record = goalflight_ledger.read_record("release-preserved-child")
    assert record.get("seat_release") is None
    assert record.get("worktree_quarantine_ref") is None
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == parent_id


def test_release_seat_midway_refusal_leaves_resume_available(
    tmp_path: Path,
    isolated_pool_state,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    repo, seat, record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-midway-refusal"
    )
    session_id = "00000000-0000-4000-8000-000000000035"
    home = goalflight_dispatch._codex_dispatch_homes_dir() / "release-midway-refusal"
    rollout = (
        home
        / "sessions"
        / "2026"
        / "01"
        / "01"
        / f"rollout-2026-01-01T00-00-00-{session_id}.jsonl"
    )
    rollout.parent.mkdir(parents=True)
    rollout.write_text('{"type":"session_meta"}\n', encoding="utf-8")
    record.update(
        codex_session_id=session_id,
        codex_home=str(home),
        codex_home_owner_dispatch_id="release-midway-refusal",
    )
    goalflight_ledger.write_record(record)
    user_file = seat / "user-work.txt"
    user_file.write_text("preserve after a failed release\n", encoding="utf-8")

    def fail_checkout_reset(*_args, **_kwargs):
        raise goalflight_worktree_pool.WorktreeSeatError("injected reset refusal")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_prepare_seat_checkout", fail_checkout_reset
    )

    code, result = _release_seat_command("release-midway-refusal")

    assert code == 1 and result["reason_code"] == "quarantine_failed", result
    latest = goalflight_ledger.read_record("release-midway-refusal")
    assert latest.get("seat_release") is None
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    stashes = list(stash_parent.glob("s-1-release-midway-refusal-*"))
    assert len(stashes) == 1
    assert (stashes[0] / "payload" / "user-work.txt").read_text(
        encoding="utf-8"
    ) == "preserve after a failed release\n"
    assert not user_file.exists()
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == "release-midway-refusal"
    source = goalflight_dispatch._validate_resume_source("release-midway-refusal")
    assert source["session_id"] == session_id


def test_release_seat_repeat_is_noop(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-repeat"
    )
    code, first = _release_seat_command("release-repeat")
    assert code == 0 and first["status"] == "released", first
    record_bytes = goalflight_ledger.record_path("release-repeat").read_bytes()
    lock_bytes = lock_path.read_bytes()

    code, second = _release_seat_command("release-repeat")

    assert code == 0 and second["status"] == "already released", second
    assert goalflight_ledger.record_path("release-repeat").read_bytes() == record_bytes
    assert lock_path.read_bytes() == lock_bytes


def test_release_seat_dry_run_writes_nothing(
    tmp_path: Path, isolated_pool_state, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, seat, _record, lock_path = _make_release_seat_dispatch(
        tmp_path, "release-dry-run"
    )
    untracked = seat / "preview.txt"
    untracked.write_text("preserve on preview\n", encoding="utf-8")
    ledger_path = goalflight_ledger.record_path("release-dry-run")
    record_bytes = ledger_path.read_bytes()
    lock_bytes = lock_path.read_bytes()
    refs_before = _git(repo, "for-each-ref", "--format=%(refname)", "refs/heads/goalflight/quarantine")

    code, result = _release_seat_command("release-dry-run", "--dry-run")

    assert code == 0 and result["status"] == "dry-run", result
    assert result["quarantine_paths"] == ["preview.txt"]
    assert ledger_path.read_bytes() == record_bytes
    assert lock_path.read_bytes() == lock_bytes
    assert untracked.read_text(encoding="utf-8") == "preserve on preview\n"
    assert _git(repo, "for-each-ref", "--format=%(refname)", "refs/heads/goalflight/quarantine") == refs_before


@pytest.mark.parametrize("deadline", [True, False])
def test_direct_dispatch_seat_preparation_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, deadline: bool
) -> None:
    repo = _make_repo(tmp_path)
    _apply_env(monkeypatch, _env(tmp_path, seats=1))
    monkeypatch.chdir(repo)
    monkeypatch.setattr(goalflight_dispatch, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(
        goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_a, **_k: None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_cow_prepare_outside_locks",
        lambda *_a, **_k: (True, "no-template", "/*"),
    )
    git = goalflight_worktree_pool._git
    attempts = []
    backoffs = []

    class Clock:
        monotonic = staticmethod(goalflight_worktree_pool.time.monotonic)

        def __getattr__(self, name):
            return getattr(time, name)

        def sleep(self, seconds):
            if seconds in (1, 3):
                backoffs.append(seconds)
            else:
                time.sleep(seconds)

    monkeypatch.setattr(goalflight_worktree_pool, "time", Clock())

    def fail_preparation(cwd, *args, **kwargs):
        is_checkout = "checkout" in args and "-f" in args
        if (deadline and args[:2] == ("clean", "-fd")) or (not deadline and is_checkout):
            attempts.append(cwd)
            reason = (
                "git clean -fd not started: its shared deadline expired"
                if deadline else "git checkout failed: invalid reference"
            )
            raise goalflight_worktree_pool.WorktreeSeatError(reason)
        return git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_preparation)
    result = goalflight_dispatch._main_impl([
        "--shape", "bash", "--agent", "test-dispatch",
        "--dispatch-id", "direct-seat-refusal", "--foreground",
        "--unregistered-forced", "--capacity-wait-s", "0", "--worktree", "HEAD",
        "--", sys.executable, "-c", "raise AssertionError('unexpected worker launch')",
    ])

    assert result == (75 if deadline else 64)
    assert len(attempts) == (3 if deadline else 1)
    assert len(set(attempts)) == 1
    assert backoffs == ([1, 3] if deadline else [])
    refusal = next(
        json.loads(line.removeprefix(goalflight_dispatch.DISPATCH_REFUSED_PREFIX))
        for line in capsys.readouterr().out.splitlines()
        if line.startswith(goalflight_dispatch.DISPATCH_REFUSED_PREFIX)
    )
    assert refusal["permanent"] is (not deadline)
