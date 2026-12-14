from __future__ import annotations

import csv
import datetime as dt
import ctypes
import hashlib
import io
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_worktree_gc as gc
import goalflight_seat_dedupe as dedupe
import goalflight_worktree_pool as pool
import goalflight_seat_refresh as refresh


def _git(root: Path, *args: str) -> str:
    result = subprocess.run(["git", "-C", str(root), *args], check=True, text=True,
                            capture_output=True)
    return result.stdout.strip()


def _repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    subprocess.run(["git", "init", str(root)], check=True, capture_output=True)
    _git(root, "config", "user.name", "Seat Refresh Test")
    _git(root, "config", "user.email", "seat-refresh@example.invalid")
    _git(root, "branch", "-M", "main")
    (root / "base.txt").write_text("base\n", encoding="utf-8")
    _git(root, "add", "base.txt")
    _git(root, "commit", "-m", "base")
    return root


def _seat(root: Path, name: str = "s-1") -> Path:
    path = root / "worktrees" / "worker" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    _git(root, "worktree", "add", "-b", f"worktree/{name}", str(path), "HEAD")
    common = pool._git_common_dir(root)
    seat_lock = common / "goalflight-worktree-seat-locks" / "worker" / f"{name}.lock"
    seat_lock.parent.mkdir(parents=True, exist_ok=True)
    fd = pool._open_registered_lock(seat_lock, os.O_RDWR | os.O_CREAT,
                                    registry_root=common, allow_create=True)
    os.close(fd)
    occupancy = pool._try_acquire_worktree_path_lock(
        path, "test-seed", shared=False
    )
    occupancy.release()
    pool.worktree_path_lock_path(path).write_text("{}\n", encoding="utf-8")
    return path


def _make_tree_old(path: Path, timestamp: float) -> None:
    for current, directories, files in os.walk(path, topdown=False):
        for name in files:
            os.utime(Path(current) / name, (timestamp, timestamp))
        for name in directories:
            os.utime(Path(current) / name, (timestamp, timestamp))
        os.utime(current, (timestamp, timestamp))


def test_private_bytes_walk_sums_files_and_stops_after_threshold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    files = [checkout / "a", checkout / "b", checkout / "c"]
    for path in files:
        path.write_text("x", encoding="utf-8")
    sizes = {str(checkout): 0, str(files[0]): 10, str(files[1]): 20, str(files[2]): 30}

    class AttrLibrary:
        calls: list[str] = []

        def getattrlist(self, path, _attributes, buffer, _length, _options):
            value = sizes[os.fsdecode(path)]
            self.calls.append(os.fsdecode(path))
            ctypes.c_uint32.from_buffer(buffer).value = 12
            ctypes.c_int64.from_buffer(buffer, 4).value = value
            return 0

    library = AttrLibrary()
    monkeypatch.setattr(dedupe, "_apfs_library", lambda: library)

    assert dedupe._private_bytes_file(checkout) == 0  # A directory-only getattrlist sees no file payload.
    library.calls.clear()
    assert dedupe._private_bytes(checkout) == 60
    assert set(library.calls) == {str(path) for path in files}
    library.calls.clear()
    assert dedupe._private_bytes(checkout, stop_after=1) > 1
    assert len(library.calls) == 1


def _safe_survey(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(refresh.gc, "ledger_index_for_dir", lambda *_a, **_k: gc.LedgerIndex([], []))
    monkeypatch.setattr(pool, "_native_process_cwd_snapshot", lambda **_k: [])
    monkeypatch.setattr(refresh, "_unowned", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: set())


def test_orphan_open_snapshot_disables_eperm_reprobe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(refresh.sys, "platform", "darwin")
    observed = {}

    def snapshot(paths, _diagnostics, **kwargs):
        observed.update(kwargs)
        return {key: (True, "") for key in paths}

    monkeypatch.setattr(refresh.reap, "_native_open_file_snapshot", snapshot)
    assert refresh._orphan_readonly_open(
        tmp_path / "orphan", deadline=time.monotonic() + 5,
    ) is False
    assert observed["foreign_uid_paths_must_be_checked"] is True
    assert observed["allow_eperm_reprobe"] is False
    assert observed["allow_system_eperm_exemption"] is False


def test_all_registered_projects_cli_enumerates_fixture_pools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "first").mkdir()
    (tmp_path / "second").mkdir()
    (tmp_path / "unpooled").mkdir()
    first = _repo(tmp_path / "first")
    second = _repo(tmp_path / "second")
    unpooled = _repo(tmp_path / "unpooled")
    seat = _seat(first, "s-1")
    _seat(second, "s-1")
    monkeypatch.setattr(refresh.reap, "_read_project_registry_strict", lambda: [
        {"project_root": str(first)}, {"project_root": str(seat)},
        {"project_root": str(second)}, {"project_root": str(unpooled)},
    ])
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "codex-state"))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    processed = []

    def process(project, *_args, **_kwargs):
        processed.append(project)
        return project, {}, []

    monkeypatch.setattr(refresh, "_process", process)

    assert refresh.main(["--all-registered-projects"]) == 0
    assert processed == [first, second]


def test_orphan_readonly_pass_removes_only_old_unregistered_unlocked_closed_dirs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    readonly_root = pool.read_only_worktree_root(root)
    readonly_root.mkdir(parents=True)
    registered = readonly_root / "registered"
    subprocess.run(
        ["git", "-C", str(root), "worktree", "add", "--detach", str(registered), "HEAD"],
        check=True, capture_output=True, text=True,
    )

    old_time = time.time() - 2 * 24 * 60 * 60

    def tree(name: str, *, old: bool = True) -> Path:
        path = readonly_root / name
        path.mkdir()
        file = path / "payload"
        file.write_bytes(b"payload")
        if old:
            _make_tree_old(path, old_time)
        return path

    old = tree("old")
    recent = tree("recent", old=False)
    opened = tree("open")
    open_unknown = tree("open-unknown")
    locked = tree("locked-clone")
    shared_clone = readonly_root / "shared-clone"
    unknown_clone = readonly_root / "unknown-clone"
    subprocess.run(
        ["git", "clone", "--no-hardlinks", str(root), str(shared_clone)],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        ["git", "clone", "--no-hardlinks", str(root), str(unknown_clone)],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        ["git", "-C", str(unknown_clone), "config", "user.name", "Seat Refresh Test"],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        ["git", "-C", str(unknown_clone), "config", "user.email", "seat-refresh@example.invalid"],
        check=True, capture_output=True, text=True,
    )
    (unknown_clone / "unknown.txt").write_text("not in parent\n", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(unknown_clone), "add", "unknown.txt"],
        check=True, capture_output=True, text=True,
    )
    subprocess.run(
        ["git", "-C", str(unknown_clone), "commit", "-m", "unknown parent commit"],
        check=True, capture_output=True, text=True,
    )
    (locked / ".git").mkdir(parents=True)
    (locked / ".git" / "index.lock").write_text("locked\n", encoding="utf-8")
    dangling = tree("dangling")
    common = pool._git_common_dir(root)
    missing_admin = common / "worktrees" / "missing-admin"
    (dangling / ".git").write_text(f"gitdir: {missing_admin}\n", encoding="utf-8")
    _make_tree_old(dangling, old_time)
    named_ghost = common / "worktrees" / "named-ghost"
    named_ghost.mkdir(parents=True)
    (named_ghost / "gitdir").write_text(f"{dangling / '.git'}\n", encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_link = readonly_root / "outside-link"
    outside_link.symlink_to(outside, target_is_directory=True)
    _make_tree_old(shared_clone, old_time)
    _make_tree_old(unknown_clone, old_time)
    _make_tree_old(locked, old_time)
    expected_bytes = refresh.reap._tree_snapshot(old)["allocated_bytes"]
    expected_bytes += refresh.reap._tree_snapshot(shared_clone)["allocated_bytes"]
    expected_bytes += refresh.reap._tree_snapshot(dangling)["allocated_bytes"]
    monkeypatch.setattr(
        refresh, "_orphan_readonly_open",
        lambda path, **_kwargs: (
            True if path.name == "open" else None if path.name == "open-unknown" else False
        ),
    )
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_args, **_kwargs: [root, registered])
    git_calls = []
    real_git = refresh._git

    def git(project, *args, **kwargs):
        git_calls.append(args)
        assert args[:2] != ("worktree", "prune")
        return real_git(project, *args, **kwargs)

    monkeypatch.setattr(refresh, "_git", git)

    counts, errors = refresh._orphan_readonly_pass(
        root, common, apply=True,
        deadline=time.monotonic() + 30,
    )

    assert errors == []
    assert counts["orphan_readonly_candidates"] == 3
    assert counts["orphan_readonly_removed"] == 3
    assert counts["orphan_readonly_bytes"] == expected_bytes
    assert not any(args[:2] == ("worktree", "prune") for args in git_calls)
    assert not old.exists()
    assert not shared_clone.exists() and not dangling.exists()
    assert not named_ghost.exists()
    assert recent.is_dir() and opened.is_dir() and open_unknown.is_dir()
    assert locked.is_dir() and unknown_clone.is_dir() and registered.is_dir()
    assert outside_link.is_symlink() and outside.is_dir()


def test_orphan_readonly_dry_run_keeps_old_dirs_and_reports_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    readonly_root = pool.read_only_worktree_root(root)
    orphan = readonly_root / "orphan"
    orphan.mkdir(parents=True)
    payload = orphan / "payload"
    payload.write_bytes(b"payload")
    old_time = time.time() - 2 * 24 * 60 * 60
    _make_tree_old(orphan, old_time)
    monkeypatch.setattr(refresh, "_orphan_readonly_open", lambda *_args, **_kwargs: False)

    counts, errors = refresh._orphan_readonly_pass(
        root, pool._git_common_dir(root), apply=False,
        deadline=time.monotonic() + 30,
    )

    assert errors == []
    assert orphan.is_dir()
    assert counts["orphan_readonly_removed"] == 0
    assert counts["orphan_readonly_bytes_would_remove"] > 0


def _awake_clock(monkeypatch: pytest.MonkeyPatch) -> dict[str, float]:
    clock = {"uptime": 1000.0, "wall": 1000.0}
    monkeypatch.setattr(
        refresh.goalflight_awake, "_clock_sample",
        lambda: ("boot-a", clock["uptime"]),
    )
    monkeypatch.setattr(refresh.goalflight_awake.time, "time", lambda: clock["wall"])
    return clock


def _seed_awake_ages(state_home: Path, ages: dict[str, float]) -> Path:
    refresh.goalflight_awake.sweep_home_awake_ages(
        {key: key for key in ages}, ages, namespace="seats",
    )
    state_path = refresh.goalflight_awake._namespace_paths(state_home, "seats")[0]
    state = json.loads(state_path.read_text(encoding="utf-8"))
    for key, age in ages.items():
        state["homes"][key]["awake_seconds"] = age
    state_path.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
    return state_path


def _run_interrupted_sweep(
    monkeypatch: pytest.MonkeyPatch, projects: list[Path], seat_key: str, *,
    busy: bool = False, stop: bool = True,
) -> int:
    def process(project: Path, _args, _home: Path, state: dict, deadline: float, _progress=None):
        if project == projects[0]:
            state.setdefault("surveyed_seats", set()).add(seat_key)
            if busy:
                state.setdefault("busy_seats", set()).add(seat_key)
                state["seats"].pop(seat_key, None)
            else:
                state.setdefault("busy_seats", set()).discard(seat_key)
            if stop:
                refresh.STOP_REQUESTED = True
        return project, {}, []

    monkeypatch.setattr(refresh, "_process", process)
    return refresh.main([
        *(argument for project in projects for argument in ("--project-root", str(project))),
        "--apply",
    ])


def _interrupted_projects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[Path], Path, list[str]]:
    projects = [tmp_path / "project-1", tmp_path / "project-2"]
    for project in projects:
        project.mkdir()
    state_home = tmp_path / "awake-state"
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state_home))
    monkeypatch.setattr(refresh, "_git", lambda project, *_a, **_k: str(project))
    monkeypatch.setattr(
        pool, "_registered_worktree_paths",
        lambda root, **_k: [root, root / "worktrees" / "worker" / "s-1"],
    )
    keys = [refresh._seat_state_key(project / "worktrees" / "worker" / "s-1", project)
            for project in projects]
    return projects, state_home, keys


def test_unknown_lock_owner_without_live_process_does_not_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pool, "_lock_identity_liveness", lambda *_a: None)
    clear, reason = refresh._holder_clear(_repo(tmp_path), tmp_path, [{"pid": 123}], resumable_ok=False)
    assert clear and reason == ""


def test_provably_live_lock_owner_blocks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pool, "_lock_identity_liveness", lambda *_a: True)
    clear, reason = refresh._holder_clear(_repo(tmp_path), tmp_path, [{"pid": 123}], resumable_ok=False)
    assert not clear and "live" in reason


def test_resume_queue_blocks_known_lineage(monkeypatch: pytest.MonkeyPatch) -> None:
    records = [
        {"dispatch_id": "parent", "parent_dispatch_id": None},
        {"dispatch_id": "child", "parent_dispatch_id": "parent"},
    ]
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: {"child"})
    blocked, reason = refresh._resume_blocked(Path("/seat"), {"parent"}, gc.LedgerIndex(records, []))
    assert blocked and "pending resume" in reason


def test_unknown_resume_lineage_does_not_block(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: set())
    records = [{"dispatch_id": "parent", "parent_dispatch_id": "missing"}]
    blocked, reason = refresh._resume_blocked(Path("/seat"), {"parent"}, gc.LedgerIndex(records, []))
    assert not blocked and reason == ""


def test_unrelated_queued_resume_does_not_block(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: {"other-seat"})
    blocked, reason = refresh._resume_blocked(Path("/seat"), {"seat-owner"}, gc.LedgerIndex([], []))
    assert not blocked and reason == ""


def test_unreadable_resume_queue_blocks_seat(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: None)
    blocked, reason = refresh._resume_blocked(Path("/seat"), {"seat-owner"}, gc.LedgerIndex([], []))
    assert blocked and reason == "resume queue unreadable"
    blocked, reason = refresh._resume_blocked(
        Path("/seat"), {"seat-owner"}, gc.LedgerIndex([], []), resumable_ok=True,
    )
    assert blocked and reason == "resume queue unreadable"


def test_resumable_ok_allows_a_queued_resume_during_verify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    seat = tmp_path / "seat"
    seat.mkdir()
    monkeypatch.setattr(refresh, "_metadata", lambda *_a, **_k: {"dispatch_id": "pending"})
    monkeypatch.setattr(refresh, "_holder_clear", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(refresh, "_unowned", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(refresh.reap, "_resume_chain_ids", lambda *_a, **_k: None)
    monkeypatch.setattr(refresh.reap, "_cleanup_hold_reason", lambda *_a, **_k: None)
    monkeypatch.setattr(refresh, "_clean", lambda *_a, **_k: (True, {}))
    monkeypatch.setattr(refresh, "_git", lambda *_a, **_k: "head")
    locks = (io.StringIO("{}"), SimpleNamespace(_lock_file=io.StringIO("{}")), None)
    index = gc.LedgerIndex([], [])

    blocked, reason, *_ = refresh._verify(
        root, seat, locks, index, resumable_ok=False, deadline=float("inf"),
        fresh_cwd=False, cwd_snapshot=[], pending_resume_ids={"pending"},
    )
    allowed, allowed_reason, *_ = refresh._verify(
        root, seat, locks, index, resumable_ok=True, deadline=float("inf"),
        fresh_cwd=False, cwd_snapshot=[], pending_resume_ids={"pending"},
    )

    assert not blocked and reason == "dispatch or lineage is pending resume"
    assert allowed and allowed_reason == ""


@pytest.mark.parametrize("raw", ["[]", '{"dispatch_id": 7}', '{"dispatch_id": null}'])
def test_malformed_resume_queue_blocks_retirement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    queue = tmp_path / "dispatch-queue"
    queue.mkdir()
    (queue / "entry.json").write_text(raw, encoding="utf-8")
    monkeypatch.setattr(refresh.reap.goalflight_dispatch_paths, "dispatch_queue_dir", lambda *_a: queue)
    assert refresh.reap._pending_codex_home_resume_ids() is None


def test_resume_queue_listing_error_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    import goalflight_dispatch

    monkeypatch.setattr(refresh.reap.goalflight_dispatch_paths, "dispatch_queue_dir", lambda *_a: Path("/queue"))
    monkeypatch.setattr(
        goalflight_dispatch, "_queue_dir_listing",
        lambda *_a: (_ for _ in ()).throw(PermissionError("queue unreadable")),
    )
    assert refresh.reap._pending_codex_home_resume_ids() is None


def test_unreadable_resume_queue_blocks_every_surveyed_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _repo(tmp_path)
    seats = [_seat(root, "s-1"), _seat(root, "s-2")]
    _safe_survey(monkeypatch)
    monkeypatch.setattr(refresh.reap, "_pending_codex_home_resume_ids", lambda: None)
    state = {"seats": {refresh._seat_state_key(seat, root): 1.0 for seat in seats}}
    items, _counts = refresh._survey(
        root, pool._git_common_dir(root), time.monotonic() + 30, state, False,
        dry_run=True,
    )
    rows = [item for item in items if item["path"] in seats]
    assert len(rows) == 2
    assert all(not row["free"] and row["reason"] == "resume queue unreadable" for row in rows)
    keys = {refresh._seat_state_key(seat, root) for seat in seats}
    assert state["surveyed_seats"] == keys
    assert state["busy_seats"] == keys


def test_survey_skips_claude_scratchpad_worktrees(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _repo(tmp_path)
    scratchpad = Path("/private/tmp/claude-501/scratchpad/hop-test/ex2")
    assert refresh._is_claude_session_scratchpad(scratchpad)
    _safe_survey(monkeypatch)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, scratchpad])
    monkeypatch.setattr(
        pool, "read_only_worktree_path_verdict",
        lambda *_a, **_k: pytest.fail("scratchpad worktree must not be inspected"),
    )
    items, counts = refresh._survey(
        root, pool._git_common_dir(root), time.monotonic() + 30, {}, False,
        dry_run=True,
    )
    assert items == []
    assert counts["seats_total"] == 0


def test_survey_marks_over_threshold_private_bytes_as_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    _safe_survey(monkeypatch)
    monkeypatch.setattr(refresh.sys, "platform", "darwin")
    monkeypatch.setattr(
        refresh.goalflight_seat_dedupe,
        "_private_bytes",
        lambda _path, **_kwargs: 4096,
    )

    items, counts = refresh._survey(
        root, pool._git_common_dir(root), time.monotonic() + 30, {}, False,
        dry_run=True,
    )

    item = next(row for row in items if row["path"] == seat)
    assert item["private_bytes"] == 4096
    assert item["private_measurement"] == "over_threshold"
    assert counts["private_bytes"] is None
    assert counts["private_bytes_sampled"] == 1
    assert counts["private_bytes_complete"] == 0
    assert counts["private_bytes_over_threshold"] == 1


def test_unmeasured_private_bytes_are_reported_and_never_trigger_remint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    _safe_survey(monkeypatch)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, seat])
    monkeypatch.setattr(refresh.sys, "platform", "darwin")
    monkeypatch.setattr(
        dedupe, "_private_bytes",
        lambda *_a, **_k: (_ for _ in ()).throw(OSError("private-size unavailable")),
    )
    monkeypatch.setattr(
        refresh, "_cow_hygiene_remint",
        lambda *_a, **_k: pytest.fail("an unmeasured seat must not be reminted"),
    )
    args = SimpleNamespace(apply=False, warm=4, idle_hours=24, resumable_ok=False)

    _processed_root, counts, errors = refresh._process(
        root, args, tmp_path / "state", {}, time.monotonic() + 30,
    )

    assert errors == []
    assert counts["private_bytes"] is None
    assert counts["private_bytes_sampled"] == 0
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    survey = next(row for row in events if row.get("event") == "survey")
    assert survey["private_measurement"] == "unmeasured"
    assert survey["private_bytes"] == "unmeasured"
    assert survey["private_walk_seconds"] >= 0
    assert not [row for row in events if row.get("event") == "would-remint"]


def test_early_exit_private_bytes_are_reported_as_a_lower_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    _safe_survey(monkeypatch)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, seat])
    monkeypatch.setattr(refresh.sys, "platform", "darwin")
    lower_bound = refresh.PRIVATE_BYTES_REMINT_THRESHOLD + 1
    monkeypatch.setattr(dedupe, "_private_bytes", lambda *_a, **_k: lower_bound)
    monkeypatch.setattr(refresh, "_unmerged", lambda *_a, **_k: 0)
    args = SimpleNamespace(apply=False, warm=4, idle_hours=24, resumable_ok=False)

    _processed_root, _counts, errors = refresh._process(
        root, args, tmp_path / "state", {}, time.monotonic() + 30,
    )

    assert errors == []
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    survey = next(row for row in events if row.get("event") == "survey")
    remint = next(row for row in events if row.get("event") == "would-remint")
    for event in (survey, remint):
        assert event["private_bytes_lower_bound"] == lower_bound
        assert "private_bytes" not in event


@pytest.mark.parametrize(
    "raw", ["", '{"pid":', '[]', '{"pid":"123"}', '{"pid":null}',
            '{"dispatch_id":"worker"}'],
)
def test_malformed_holder_metadata_is_busy(tmp_path: Path, raw: str) -> None:
    metadata = refresh._metadata(io.StringIO(raw))
    assert metadata is None
    clear, reason = refresh._holder_clear(
        _repo(tmp_path), tmp_path, [metadata], resumable_ok=False,
    )
    assert not clear and reason == "holder metadata is malformed"


def test_dirty_checkout_is_not_clean_and_has_report_detail(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / "base.txt").write_text("staged version\n", encoding="utf-8")
    _git(root, "add", "base.txt")
    (root / "base.txt").write_text("unstaged version\n", encoding="utf-8")
    (root / "new.txt").write_text("untracked\n", encoding="utf-8")
    clean, detail = refresh._clean(root, time.monotonic() + 30)
    assert not clean
    assert detail["changed_entries"] == 2
    assert "??" in detail["changed_statuses"]


@pytest.mark.parametrize(
    ("flag", "kind"),
    [("--skip-worktree", "skip_worktree"), ("--assume-unchanged", "assume_unchanged")],
)
def test_hidden_index_flag_is_dirty_and_reported_in_pins(
    tmp_path: Path, flag: str, kind: str
) -> None:
    root = _repo(tmp_path)
    _git(root, "update-index", flag, "base.txt")
    (root / "base.txt").write_text("hidden edit\n", encoding="utf-8")
    clean, details = refresh._clean(root, time.monotonic() + 30)
    assert not clean
    assert details["index_flags"][kind] == ["base.txt"]
    assert details["index_flagged_entries"] == 1

    home = tmp_path / "state"
    refresh._dirty_row(home, root, root, [], gc.LedgerIndex([], []), details,
                       time.monotonic() + 30)
    with (home / "harvest-ledger" / "pins.tsv").open(encoding="utf-8") as stream:
        row = list(csv.reader(stream, delimiter="\t"))[1]
    assert row[4] == "1"
    assert json.loads(row[6])["index_flags"][kind] == ["base.txt"]


def test_filemode_change_is_dirty_when_git_config_disables_detection(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    _git(root, "config", "core.fileMode", "false")
    file = root / "base.txt"
    file.chmod(file.stat().st_mode | 0o100)
    clean, detail = refresh._clean(root, time.monotonic() + 30)
    assert not clean
    assert detail["changed_entries"] == 1


def test_ignored_docs_private_content_is_pinned_in_a_commit(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / ".gitignore").write_text("docs-private/\n", encoding="utf-8")
    _git(root, "add", ".gitignore")
    _git(root, "commit", "-m", "ignore private reports")
    seat = _seat(root)
    (seat / "docs-private").mkdir()
    (seat / "docs-private" / "report.md").write_text("report\n", encoding="utf-8")
    clean, detail = refresh._clean(seat, time.monotonic() + 30)
    assert clean
    assert detail["ignored_docs_private"] > 0
    head = _git(seat, "rev-parse", "HEAD")
    ref, original_head = refresh._pin(root, seat, time.monotonic() + 30)
    assert original_head == head
    assert _git(root, "show", f"{ref}:docs-private/report.md") == "report"
    assert _git(root, "rev-parse", ref) != head


def test_large_ignored_docs_private_file_is_listed_and_dropped(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / ".gitignore").write_text("docs-private/\n", encoding="utf-8")
    _git(root, "add", ".gitignore")
    _git(root, "commit", "-m", "ignore private reports")
    seat = _seat(root)
    large = seat / "docs-private" / "large.bin"
    large.parent.mkdir()
    size = refresh.PRIVATE_FILE_LIMIT + 1
    with large.open("wb") as stream:
        stream.truncate(size)
    digest = hashlib.sha256()
    with large.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    clean, _detail = refresh._clean(seat, time.monotonic() + 60)
    assert clean
    ref, _head = refresh._pin(root, seat, time.monotonic() + 60)
    message = _git(root, "show", "-s", "--format=%B", ref)
    assert json.dumps({"path": "docs-private/large.bin", "size_bytes": size,
                       "sha256": digest.hexdigest()}, sort_keys=True) in message
    omitted = subprocess.run(
        ["git", "-C", str(root), "cat-file", "-e", f"{ref}:docs-private/large.bin"],
        capture_output=True,
    )
    assert omitted.returncode != 0


def test_nested_checkout_is_not_clean(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    nested = root / "vendor" / "nested"
    nested.mkdir(parents=True)
    (nested / ".git").write_text("gitdir: ../.git/modules/nested\n", encoding="utf-8")
    another = root / "vendor" / "another"
    another.mkdir()
    (another / ".git").mkdir()
    clean, detail = refresh._clean(root, time.monotonic() + 30)
    assert not clean
    assert set(detail["nested_checkouts"]) == {"vendor/another", "vendor/nested"}


def test_dangling_docs_private_symlink_is_dirty(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    (root / ".gitignore").write_text("docs-private/\n", encoding="utf-8")
    _git(root, "add", ".gitignore")
    _git(root, "commit", "-m", "ignore private reports")
    (root / "docs-private").symlink_to("missing-target")
    clean, detail = refresh._clean(root, time.monotonic() + 30)
    assert not clean
    assert detail["changed_entries"] + detail["ignored_docs_private"] > 0


def test_clean_pin_is_a_plain_ref_to_head(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    head = _git(seat, "rev-parse", "HEAD")
    ref, pinned = refresh._pin(root, seat, time.monotonic() + 30)
    assert ref.startswith("refs/keep/seat-refresh/")
    assert pinned == head
    assert _git(root, "rev-parse", ref) == head


def test_busy_occupancy_lock_is_reported_as_held(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    key = refresh._seat_state_key(seat, root)
    held = pool.try_acquire_worktree_path_lock(seat, "live-worker")
    _safe_survey(monkeypatch)
    registry = pool._git_common_dir(root)
    state = {"seats": {key: 80000.0}}
    items, counts = refresh._survey(root, registry, time.monotonic() + 30, state, False, dry_run=True)
    row = next(item for item in items if item["path"] == seat)
    held.release()
    assert not row["free"]
    assert counts["seats_held"] == 1
    assert key not in state["seats"]
    assert refresh._activity(seat, root, state, time.monotonic() + 30)[0] is None


def test_survey_signal_pause_stops_before_the_next_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _repo(tmp_path)
    first, second = _seat(root, "s-1"), _seat(root, "s-2")
    _safe_survey(monkeypatch)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, first, second])
    monkeypatch.setattr(pool, "_registered_pool_seat_lock_info", lambda *_a, **_k: (pool.YES, "", None, None))
    monkeypatch.setattr(refresh, "_locks", lambda *_a, **_k: (None, SimpleNamespace(), None))
    monkeypatch.setattr(refresh, "_release", lambda *_a: None)
    verified = []
    monkeypatch.setattr(
        refresh, "_verify",
        lambda _root, path, *_a, **_k: (verified.append(path) or True, "", [{}, {}], {}, "head"),
    )
    stop_calls = 0

    def should_stop():
        nonlocal stop_calls
        stop_calls += 1
        return stop_calls > 1

    monkeypatch.setattr(refresh, "_stop_requested", should_stop)
    with pytest.raises(InterruptedError, match="stop requested"):
        refresh._survey(root, pool._git_common_dir(root), float("inf"), {}, False, dry_run=True)
    assert verified == [first]
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(event.get("path") == str(first) and event["event"] == "survey" for event in events)
    assert not any(event.get("path") == str(second) for event in events)


def test_survey_deadline_unknown_lock_preserves_idle_age(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    key = refresh._seat_state_key(seat, root)
    state_home = tmp_path / "awake-state"
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state_home))
    _awake_clock(monkeypatch)
    state_path = _seed_awake_ages(state_home, {key: 7200.0})
    state = {"seats": {key: 7200.0}}
    _safe_survey(monkeypatch)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, seat])
    monkeypatch.setattr(pool, "read_only_worktree_path_verdict", lambda *_a, **_k: (pool.NO, ""))
    monkeypatch.setattr(
        pool, "_registered_pool_seat_lock_info",
        lambda *_a, **_k: (pool.UNKNOWN, "occupancy lock lookup deadline expired", None, None),
    )

    refresh._survey(
        root, pool._git_common_dir(root), time.monotonic() + 30, state, False,
        dry_run=True,
    )

    assert state["seats"][key] == 7200.0
    assert key not in state.get("surveyed_seats", set())
    assert key not in state.get("busy_seats", set())
    refresh.goalflight_awake.sweep_home_awake_ages(
        {}, {key}, namespace="seats",
    )
    persisted = json.loads(state_path.read_text(encoding="utf-8"))
    assert persisted["homes"][key] == {"finished_key": key, "awake_seconds": 7200.0}


def test_live_cwd_keeps_seat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seat = tmp_path / "seat"
    monkeypatch.setattr(pool, "_process_cwd_under_seat", lambda _snapshot, _path: True)
    ok, reason = refresh._unowned(_repo(tmp_path), seat, gc.LedgerIndex([], []), [],
                                  resumable_ok=False, deadline=time.monotonic() + 30)
    assert not ok and "cwd" in reason


def test_live_nonterminal_dispatch_blocks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, seat = _repo(tmp_path), tmp_path / "seat"
    monkeypatch.setattr(pool, "_process_cwd_under_seat", lambda *_a: False)
    monkeypatch.setattr(gc, "_record_cwd_matches", lambda *_a, **_k: True)
    monkeypatch.setattr(gc, "_identity_live", lambda *_a: True)
    index = gc.LedgerIndex([{"dispatch_id": "running", "state": "running"}], [])
    ok, reason = refresh._unowned(root, seat, index, [], resumable_ok=False,
                                  deadline=time.monotonic() + 30)
    assert not ok and "live" in reason


def test_unknown_nonterminal_dispatch_does_not_block(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, seat = _repo(tmp_path), tmp_path / "seat"
    monkeypatch.setattr(pool, "_process_cwd_under_seat", lambda *_a: None)
    monkeypatch.setattr(gc, "_record_cwd_matches", lambda *_a, **_k: True)
    monkeypatch.setattr(gc, "_identity_live", lambda *_a: None)
    index = gc.LedgerIndex([{"dispatch_id": "unknown", "state": "running"}], [])
    ok, reason = refresh._unowned(root, seat, index, [], resumable_ok=False,
                                  deadline=time.monotonic() + 30)
    assert ok and reason == ""


def test_unknown_process_cwd_does_not_prove_a_live_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, seat = _repo(tmp_path), tmp_path / "seat"
    monkeypatch.setattr(pool, "_process_cwd_under_seat", lambda *_a: None)
    ok, reason = refresh._unowned(root, seat, gc.LedgerIndex([], []), None,
                                  resumable_ok=False, deadline=time.monotonic() + 30)
    assert ok and reason == ""


def test_cleanup_hold_keeps_seat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class Lock:
        _lock_file = __import__("io").StringIO("{}")
    monkeypatch.setattr(refresh, "_metadata", lambda *_a, **_k: {})
    monkeypatch.setattr(pool, "_native_process_cwd_snapshot", lambda **_k: [])
    monkeypatch.setattr(refresh, "_unowned", lambda *_a, **_k: (True, ""))
    monkeypatch.setattr(refresh, "_resume_blocked", lambda *_a, **_k: (False, ""))
    monkeypatch.setattr(refresh.reap, "_cleanup_hold_reason", lambda *_a, **_k: "held")
    seat = tmp_path / "seat"
    seat.mkdir()
    ok, reason, *_ = refresh._verify(Path("/repo"), seat, (Lock(), Lock(), None),
                                     gc.LedgerIndex([], []), resumable_ok=False,
                                     deadline=time.monotonic() + 30)
    assert not ok and reason == "cleanup hold"


def test_activity_reads_awake_age_from_shared_module_state(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    path = root / "seat"
    path.mkdir()
    key = refresh._seat_state_key(path, root)
    state = {"seats": {key: 6300.0}}
    idle, _ = refresh._activity(path, root, state, time.monotonic() + 30)
    assert idle == 6300.0


def test_concurrent_apply_sweeps_do_not_double_or_lose_awake_delta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _repo(tmp_path)
    seat = root / "seat"
    seat.mkdir()
    home, awake_home = tmp_path / "state", tmp_path / "awake-state"
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(home))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(awake_home))
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, seat])
    clock = {"uptime": 1000.0, "wall": 1000.0}
    monkeypatch.setattr(
        refresh.goalflight_awake, "_clock_sample",
        lambda: ("boot-a", clock["uptime"]),
    )
    monkeypatch.setattr(refresh.goalflight_awake.time, "time", lambda: clock["wall"])
    awake_ages = []
    real_awake_sweep = refresh.goalflight_awake.sweep_home_awake_ages

    def awake_sweep(finished_keys, existing_ids, *, namespace, persist=True):
        result = real_awake_sweep(
            finished_keys, existing_ids, namespace=namespace, persist=persist,
        )
        if persist and threading.current_thread().name == "first":
            clock.update(uptime=3700.0, wall=3700.0)
        return result

    monkeypatch.setattr(refresh.goalflight_awake, "sweep_home_awake_ages", awake_sweep)
    first_entered, second_lock_attempted, continue_first = threading.Event(), threading.Event(), threading.Event()
    process_lock, process_calls = threading.Lock(), 0
    counts = {"seats_total": 1, "seats_free": 1, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    seat_key = refresh._seat_state_key(seat, root)

    def process(_project: Path, _args, _home: Path, state: dict, _deadline: float, _progress=None):
        nonlocal process_calls
        with process_lock:
            process_calls += 1
            number = process_calls
        state.setdefault("surveyed_seats", set()).add(seat_key)
        if number == 1:
            first_entered.set()
            assert continue_first.wait(5)
        awake_ages.append(refresh._activity(seat, root, state, time.monotonic() + 30)[0])
        return root, counts, []

    monkeypatch.setattr(refresh, "_process", process)
    original_flock = refresh.fcntl.flock

    def observed_flock(fd: int, operation: int) -> None:
        if (threading.current_thread().name == "second"
                and operation == (refresh.fcntl.LOCK_EX | refresh.fcntl.LOCK_NB)):
            second_lock_attempted.set()
        original_flock(fd, operation)

    monkeypatch.setattr(refresh.fcntl, "flock", observed_flock)
    results, errors = [], []

    def run(name: str) -> None:
        try:
            results.append(refresh.main(["--project-root", str(root), "--apply"]))
        except BaseException as exc:
            errors.append(exc)

    first = threading.Thread(target=run, args=("first",), name="first")
    second = threading.Thread(target=run, args=("second",), name="second")
    first.start()
    assert first_entered.wait(5)
    second.start()
    try:
        assert second_lock_attempted.wait(5)
    finally:
        continue_first.set()
    first.join(5)
    second.join(5)
    assert not first.is_alive() and not second.is_alive()
    assert not errors and results == [0, 0]
    state = json.loads(
        refresh.goalflight_awake._namespace_paths(awake_home, "seats")[0].read_text(encoding="utf-8")
    )
    assert awake_ages == [0.0, 2700.0]
    assert state["homes"][seat_key] == {"finished_key": seat_key, "awake_seconds": 2700.0}


def test_dry_run_never_retires_just_released_seats_over_warm_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _repo(tmp_path)
    items = [{"path": root / f"s-{index}", "kind": "writer", "free": True,
              "oldest": index, "idle": 0} for index in range(8)]
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: (
        items, {"seats_total": 8, "seats_free": 8, "seats_held": 0,
                "private_bytes": None, "private_bytes_sampled": 0}))
    args = SimpleNamespace(operation_seconds=30, apply=False, warm=2, idle_hours=24, resumable_ok=False)
    refresh._process(root, args, tmp_path / "state", {}, time.monotonic() + args.operation_seconds)
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [row for row in events if row["event"] == "would-retire"]


def test_dry_run_does_not_retire_using_the_legacy_idle_and_warm_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _repo(tmp_path)
    items = [
        {"path": root / name, "kind": "writer", "free": True, "oldest": age, "idle": idle}
        for name, age, idle in (
            ("s-recent", 50, 0),
            ("s-short", 40, 36000),
            ("s-longest", 30, 172800),
            ("s-threshold", 20, 86400),
            ("s-middle", 10, 108000),
        )
    ]
    counts = {"seats_total": 5, "seats_free": 5, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: (items, counts))
    args = SimpleNamespace(operation_seconds=30, apply=False, warm=2, idle_hours=24, resumable_ok=False)

    refresh._process(root, args, tmp_path / "state", {}, time.monotonic() + args.operation_seconds)

    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [row for row in events if row["event"] == "would-retire"]


def test_dry_run_remints_divergent_free_warm_seats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    items = [{"path": root / f"s-{index}", "kind": "writer", "free": True,
              "oldest": index, "idle": 0,
              "private_bytes": refresh.PRIVATE_BYTES_REMINT_THRESHOLD + 1,
              "private_measurement": "over_threshold", "private_walk_seconds": 0.01}
             for index in range(4)]
    counts = {"seats_total": 4, "seats_free": 4, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 4,
              "private_bytes_complete": 0, "private_bytes_over_threshold": 4}
    monkeypatch.setattr(refresh.sys, "platform", "darwin")
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: (items, counts))
    monkeypatch.setattr(refresh, "_unmerged", lambda *_a, **_k: 0)
    args = SimpleNamespace(apply=False, warm=4, idle_hours=24, resumable_ok=False)

    refresh._process(root, args, tmp_path / "state", {}, float("inf"))

    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    remints = [row for row in events if row["event"] == "would-remint"]
    assert len(remints) == 4
    assert all("private_bytes_lower_bound" in row and "private_bytes" not in row for row in remints)
    assert not [row for row in events if row["event"] == "would-retire"]


def test_cow_hygiene_remint_requires_cow_and_rechecks_eligibility(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    seat = root / "worktrees" / "worker" / "s-1"
    calls = []
    locks = (object(), SimpleNamespace(), None)

    def acquire(*_args, **kwargs):
        assert kwargs == {"dry_run": False, "acting": True}
        return locks

    def verify(*_args, **kwargs):
        assert kwargs["resumable_ok"] is False
        calls.append("verified")
        return True, "", [{}, {}], {}, "head"

    def prepare(*_args, **kwargs):
        assert kwargs["require_cow"] is True
        calls.append("prepared-cow")
        return object(), None

    def remint(*_args, **kwargs):
        assert kwargs["require_cow"] is True
        assert kwargs["occupancy_lock"] is locks[1]
        calls.append("reminted-cow")

    monkeypatch.setattr(refresh, "_locks", acquire)
    monkeypatch.setattr(refresh, "_release", lambda held: calls.append("released") if held else None)
    monkeypatch.setattr(refresh.gc, "ledger_index_for_dir", lambda *_a, **_k: gc.LedgerIndex([], []))
    monkeypatch.setattr(refresh, "_verify", verify)
    monkeypatch.setattr(refresh, "_unmerged", lambda *_a, **_k: 0)
    monkeypatch.setattr(
        refresh.goalflight_seat_dedupe, "_private_bytes",
        lambda _path, **_kwargs: refresh.PRIVATE_BYTES_REMINT_THRESHOLD + 1,
    )
    monkeypatch.setattr(refresh.pool, "default_seat_base", lambda *_a, **_k: "HEAD")
    monkeypatch.setattr(refresh, "_git", lambda path, *_a, **_k: "branch" if path == seat else "base")
    monkeypatch.setattr(refresh.pool, "_cow_prepare_outside_locks", prepare)
    monkeypatch.setattr(refresh.pool, "_remint_reused_seat", remint)
    monkeypatch.setattr(refresh.goalflight_ledger, "runs_dir", lambda **_k: tmp_path / "ledger")
    args = SimpleNamespace(resumable_ok=False)

    result = refresh._cow_hygiene_remint(root, seat, root, args=args, deadline=float("inf"))

    assert result.startswith("reminted:")
    assert calls == ["verified", "prepared-cow", "reminted-cow", "released"]


def test_cow_hygiene_remint_does_not_remint_under_threshold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    seat = root / "worktrees" / "worker" / "s-1"
    released = []
    monkeypatch.setattr(refresh, "_locks", lambda *_a, **_k: (object(), object(), None))
    monkeypatch.setattr(refresh, "_release", lambda locks: released.append(locks))
    monkeypatch.setattr(refresh.gc, "ledger_index_for_dir", lambda *_a, **_k: gc.LedgerIndex([], []))
    monkeypatch.setattr(refresh, "_verify", lambda *_a, **_k: (True, "", [{}, {}], {}, "head"))
    monkeypatch.setattr(refresh, "_unmerged", lambda *_a, **_k: 0)
    monkeypatch.setattr(
        dedupe, "_private_bytes",
        lambda _path, **_kwargs: refresh.PRIVATE_BYTES_REMINT_THRESHOLD,
    )
    monkeypatch.setattr(
        pool, "_remint_reused_seat",
        lambda *_a, **_k: pytest.fail("under-threshold seat must stay allocated"),
    )

    result = refresh._cow_hygiene_remint(
        root, seat, root, args=SimpleNamespace(resumable_ok=False), deadline=float("inf"),
    )

    assert result == f"current: private_bytes={refresh.PRIVATE_BYTES_REMINT_THRESHOLD}"
    assert len(released) == 1


def test_apply_does_not_retire_using_the_legacy_idle_and_warm_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _repo(tmp_path)
    seats = [_seat(root, name) for name in ("s-recent", "s-short", "s-longest", "s-threshold", "s-middle")]
    items = [
        {"path": seat, "kind": "writer", "free": True, "oldest": age, "idle": idle}
        for seat, age, idle in zip(seats, (50, 40, 30, 20, 10), (0, 36000, 172800, 86400, 108000))
    ]
    counts = {"seats_total": 5, "seats_free": 5, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: (items, counts))
    retired = []
    monkeypatch.setattr(pool, "_retire_seat_worktree", lambda *_a, **_k: retired.append(True))
    args = SimpleNamespace(operation_seconds=30, apply=True, warm=2, idle_hours=24, resumable_ok=False)
    refresh._process(root, args, tmp_path / "state", {}, time.monotonic() + args.operation_seconds)
    assert retired == []
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [row for row in events if row["event"] == "retired"]


def test_project_has_one_common_dir_resolution_and_preserves_operation_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _repo(tmp_path)
    original = pool._git_common_dir
    calls = []
    monkeypatch.setattr(pool, "_git_common_dir", lambda *a, **k: (calls.append(1) or original(*a, **k)))
    counts = {"seats_total": 0, "seats_free": 0, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: ([], counts))
    args = SimpleNamespace(operation_seconds=30, apply=False, warm=4, idle_hours=24, resumable_ok=False)
    refresh._process(root, args, tmp_path / "state", {}, time.monotonic() + args.operation_seconds)
    assert len(calls) == 1
    assert refresh._operation_error("pool worktree action lock unavailable: worktree lock directory deadline expired",
                                    float("inf")) == "pool worktree action lock unavailable: worktree lock directory deadline expired"


def test_main_finishes_projects_without_a_wall_clock_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    projects = [tmp_path / f"project-{number}" for number in range(1, 4)]
    for project in projects:
        project.mkdir()
    monkeypatch.setattr(refresh, "_git", lambda project, *_a, **_k: str(project))
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda root, **_k: [root])
    visited: list[Path] = []

    def process(project: Path, *_args, **_kwargs):
        time.sleep(0.2)
        visited.append(project)
        return project, {}, []

    monkeypatch.setattr(refresh, "_process", process)
    assert refresh.main([*(arg for project in projects for arg in ("--project-root", str(project)))]) == 0
    assert visited == projects


def test_main_routes_retirement_through_hard_expiry_and_ignores_warm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = _repo(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "awake-state"))
    monkeypatch.setattr(refresh, "_git", lambda *_a, **_k: str(root))
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root])
    monkeypatch.setattr(refresh, "_process", lambda *_a, **_k: (root, {}, []))
    expiry_calls = []

    def retire(roots, *, apply, idle_hours):
        expiry_calls.append((roots, apply, idle_hours))
        return {"repositories": [], "errors": []}

    monkeypatch.setattr(pool, "retire_expired_pool_seats", retire)

    assert refresh.main([
        "--project-root", str(root), "--idle-hours", "24", "--warm", "-1", "--apply",
    ]) == 0
    assert refresh.main(["--project-root", str(root), "--apply"]) == 0
    assert expiry_calls == [
        ([root], True, 24.0),
        ([root], True, None),
    ]


def test_signal_pause_persists_surveyed_age_and_preserves_unreached_age(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    projects, state_home, (surveyed, unreached) = _interrupted_projects(tmp_path, monkeypatch)
    clock = _awake_clock(monkeypatch)
    state_path = _seed_awake_ages(state_home, {surveyed: 3600.0, unreached: 7200.0})
    clock.update(uptime=4600.0, wall=4600.0)

    result = _run_interrupted_sweep(monkeypatch, projects, surveyed)

    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert result == 1
    assert state["homes"][surveyed] == {"finished_key": surveyed, "awake_seconds": 7200.0}
    assert state["homes"][unreached] == {"finished_key": unreached, "awake_seconds": 7200.0}


def test_idle_seat_crosses_24_hours_across_interrupted_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    projects, state_home, (surveyed, unreached) = _interrupted_projects(tmp_path, monkeypatch)
    clock = _awake_clock(monkeypatch)
    state_path = _seed_awake_ages(
        state_home, {surveyed: 22.5 * 3600, unreached: 0.0},
    )

    for expected_age in (23.5 * 3600, 24.5 * 3600):
        clock["uptime"] += 3600
        clock["wall"] += 3600
        assert _run_interrupted_sweep(monkeypatch, projects, surveyed) == 1
        state = json.loads(state_path.read_text(encoding="utf-8"))
        assert state["homes"][surveyed]["awake_seconds"] == expected_age
        assert state["homes"][unreached]["awake_seconds"] == 0.0


def test_busy_seat_is_not_credited_idle_time_on_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    projects, state_home, (seat_key, _unreached) = _interrupted_projects(tmp_path, monkeypatch)
    clock = _awake_clock(monkeypatch)
    state_path = _seed_awake_ages(state_home, {seat_key: 5 * 3600.0})
    clock.update(uptime=4600.0, wall=4600.0)

    assert _run_interrupted_sweep(monkeypatch, projects, seat_key, busy=True) == 1
    busy_state = json.loads(state_path.read_text(encoding="utf-8"))
    assert busy_state["homes"][seat_key]["awake_seconds"] == 0.0
    assert ":busy:" in busy_state["homes"][seat_key]["finished_key"]

    clock.update(uptime=11800.0, wall=11800.0)
    assert _run_interrupted_sweep(monkeypatch, projects, seat_key, stop=False) == 0
    next_state = json.loads(state_path.read_text(encoding="utf-8"))
    assert next_state["homes"][seat_key] == {"finished_key": seat_key, "awake_seconds": 0.0}


def test_awake_idle_scan_cursor_saves_and_resumes_after_signal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    seat1 = project / "worktrees" / "worker" / "s-1"
    seat2 = project / "worktrees" / "worker" / "s-2"
    state_home, awake_home = tmp_path / "state", tmp_path / "awake-state"
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(awake_home))
    _awake_clock(monkeypatch)
    monkeypatch.setattr(refresh, "_git", lambda root, *_a, **_k: str(root))
    registered_calls = []

    def registered(root: Path, **_kwargs):
        registered_calls.append(root)
        return [root, seat1, seat2]

    monkeypatch.setattr(pool, "_registered_worktree_paths", registered)
    save_cursor = refresh._save_awake_idle_scan_cursor
    pause = {"once": True}

    def save_and_pause(home, projects, **kwargs):
        result = save_cursor(home, projects, **kwargs)
        if (pause["once"] and kwargs.get("current_root") == str(project)
                and refresh._seat_state_key(seat1, project) in kwargs["candidate_ids"]
                and kwargs.get("remaining_paths") == [str(seat2)]):
            pause["once"] = False
            refresh.STOP_REQUESTED = True
        return result

    monkeypatch.setattr(refresh, "_save_awake_idle_scan_cursor", save_and_pause)
    processed_candidates = []

    def process(root, _args, _home, state, _deadline, _progress=None):
        processed_candidates.append(set(state["seats"]))
        return root, {}, []

    monkeypatch.setattr(refresh, "_process", process)
    monkeypatch.setattr(refresh, "_census", lambda *_a, **_k: None)
    arguments = ["--project-root", str(project), "--apply"]

    assert refresh.main(arguments) == 1
    out = capsys.readouterr().out
    assert out.count("INCOMPLETE:") == 1
    cursor = refresh._load_awake_idle_scan_cursor(state_home, [project])
    assert cursor is not None
    assert cursor["current_root"] == str(project)
    assert cursor["remaining_paths"] == [str(seat2)]
    assert cursor["candidate_ids"] == [refresh._seat_state_key(seat1, project)]

    assert refresh.main(arguments) == 0
    assert registered_calls == [project]
    assert processed_candidates == [
        {refresh._seat_state_key(seat1, project), refresh._seat_state_key(seat2, project)},
    ]
    assert refresh._load_awake_idle_scan_cursor(state_home, [project])["candidate_ids"] == []


def test_apply_activity_lock_wait_can_be_interrupted_without_a_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    home = tmp_path / "state"
    home.mkdir(parents=True, exist_ok=True)
    lock_path = home / "seat-refresh-activity.lock"
    holder = lock_path.open("a+")
    refresh.fcntl.flock(holder.fileno(), refresh.fcntl.LOCK_EX | refresh.fcntl.LOCK_NB)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(home))
    project = tmp_path / "unreached-project"
    monkeypatch.setattr(refresh, "_stop_requested", lambda: True)
    try:
        result = refresh.main([
            "--project-root", str(project), "--apply",
        ])
    finally:
        refresh.fcntl.flock(holder.fileno(), refresh.fcntl.LOCK_UN)
        holder.close()

    assert result == 1
    assert "INCOMPLETE: stop requested while waiting for activity lock" in capsys.readouterr().out


def test_apply_does_not_retire_after_a_partial_survey(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    first, second = _seat(root, "s-1"), _seat(root, "s-2")
    _safe_survey(monkeypatch)
    monkeypatch.setattr(refresh, "_git", lambda *_a, **_k: str(root))
    monkeypatch.setattr(pool, "_git_common_dir", lambda *_a, **_k: root)
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, first, second])
    monkeypatch.setattr(pool, "_registered_pool_seat_lock_info", lambda *_a, **_k: (pool.YES, "", None, None))
    monkeypatch.setattr(pool, "read_only_worktree_path_verdict", lambda *_a, **_k: (pool.NO, ""))
    monkeypatch.setattr(pool, "default_seat_base", lambda *_a, **_k: "HEAD")
    monkeypatch.setattr(pool, "_cow_prepare_outside_locks", lambda *_a, **_k: (None, None))
    monkeypatch.setattr(refresh, "_locks", lambda *_a, **_k: (None, SimpleNamespace(), None))
    monkeypatch.setattr(refresh, "_release", lambda *_a: None)
    head = _git(root, "rev-parse", "HEAD")
    monkeypatch.setattr(refresh, "_verify", lambda *_a, **_k: (True, "", [{}, {}], {}, head))
    refresh.STOP_REQUESTED = False

    def stop_after_first_seat(path: Path, *_a, **_k):
        if path == first:
            refresh.STOP_REQUESTED = True
        return 86400, 1

    monkeypatch.setattr(refresh, "_activity", stop_after_first_seat)
    monkeypatch.setattr(
        pool, "_retire_seat_worktree",
        lambda *_a, **_k: pytest.fail("a partial survey must not retire seats"),
    )
    args = SimpleNamespace(apply=True, warm=0, idle_hours=0, resumable_ok=False)
    state = {}

    processed_root, counts, errors = refresh._process(
        root, args, tmp_path / "state", state, time.monotonic() + 30,
    )

    assert processed_root == root
    assert counts["retired"] == 0
    assert errors == ["stop requested"]
    assert state["surveyed_seats"] == {refresh._seat_state_key(first, root)}
    assert state["busy_seats"] == set()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    first_survey = next(event for event in events if event.get("path") == str(first))
    assert first_survey["event"] == "survey" and first_survey["free"]


def test_json_event_is_flushed_before_subprocess_is_killed(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    ready = tmp_path / "event-written"
    output = tmp_path / "seat-refresh.out"
    source = """
import sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import goalflight_seat_refresh as refresh
root = Path(sys.argv[2])
ready = Path(sys.argv[3])
refresh.pool._registered_worktree_paths = lambda project, **kwargs: [project]
def survey(*args, **kwargs):
    refresh._skip(Path('/seat-before-kill'), 'test event')
    ready.touch()
    time.sleep(30)
    return [], {'seats_total': 0, 'seats_free': 0, 'seats_held': 0,
                'private_bytes': None, 'private_bytes_sampled': 0}
refresh._survey = survey
raise SystemExit(refresh.main(['--project-root', str(root)]))
"""
    env = {
        **os.environ,
        "GOALFLIGHT_CODEX_STATE_DIR": str(tmp_path / "state"),
        "GOALFLIGHT_STATE_DIR": str(tmp_path / "awake-state"),
    }
    with output.open("w", encoding="utf-8") as stream:
        process = subprocess.Popen(
            [sys.executable, "-c", source, str(ROOT / "scripts"), str(root), str(ready)],
            stdout=stream, stderr=subprocess.DEVNULL, env=env,
        )
        deadline = time.monotonic() + 10
        try:
            while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            assert ready.exists(), "the subprocess did not reach its pause after writing the event"
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)

    assert json.loads(output.read_text(encoding="utf-8").splitlines()[0]) == {
        "event": "skip", "path": "/seat-before-kill", "reason": "test event",
        "lock": "busy/unknown",
    }


def test_apply_does_not_run_legacy_retirement_actions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    seat = _seat(root)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "awake-state"))
    monkeypatch.setattr(pool, "_registered_worktree_paths", lambda *_a, **_k: [root, seat])
    monkeypatch.setattr(pool, "default_seat_base", lambda *_a, **_k: "HEAD")
    monkeypatch.setattr(pool, "_cow_prepare_outside_locks", lambda *_a, **_k: (None, None))
    monkeypatch.setattr(refresh.goalflight_ledger, "runs_dir", lambda **_k: tmp_path / "ledger")
    monkeypatch.setattr(gc, "ledger_index_for_dir", lambda *_a, **_k: gc.LedgerIndex([], []))
    counts = {"seats_total": 1, "seats_free": 1, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: ([{
        "path": seat, "kind": "writer", "free": True, "oldest": 1,
        "idle": 86400,
    }], counts))

    def fail_locks(*_a, **_k):
        raise OSError("simulated action failure")

    monkeypatch.setattr(refresh, "_locks", fail_locks)
    result = refresh.main([
        "--project-root", str(root),
        "--apply",
    ])

    assert result == 0
    assert seat.is_dir()
    assert "simulated action failure" not in capsys.readouterr().err


def test_loose_checkout_failure_does_not_skip_writer_seats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = _repo(tmp_path)
    writer = root / "worktrees" / "worker" / "s-1"
    loose = tmp_path / "loose-worktree"
    monkeypatch.setattr(pool, "default_seat_base", lambda *_a, **_k: "HEAD")
    monkeypatch.setattr(pool, "_cow_prepare_outside_locks", lambda *_a, **_k: (None, None))
    counts = {"seats_total": 1, "seats_free": 1, "seats_held": 0,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: (
        [{"path": loose, "kind": "loose", "free": False},
         {"path": writer, "kind": "writer", "free": True, "oldest": 1, "idle": 0}],
        counts,
    ))
    monkeypatch.setattr(
        refresh, "_clean",
        lambda path, _deadline: (_ for _ in ()).throw(OSError("git status failed"))
        if path == loose else (True, {}),
    )
    args = SimpleNamespace(operation_seconds=30, apply=True, warm=0, idle_hours=0, resumable_ok=False)
    _root, _counts, errors = refresh._process(
        root, args, tmp_path / "state", {}, time.monotonic() + args.operation_seconds,
    )
    assert errors == []
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert {"event": "loose-skip", "path": str(loose), "reason": "git status failed"} in events


def test_dirty_seat_is_reported_without_pin_or_retirement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _repo(tmp_path)
    seat = root / "worktrees" / "worker" / "s-dirty"
    item = {"path": seat, "kind": "writer", "free": False,
            "reason": 'dirty: {"changed_entries":1}', "metadata": [{}, {}],
            "details": {"changed_entries": 1, "ignored_docs_private": 0, "nested_checkouts": []}}
    counts = {"seats_total": 1, "seats_free": 0, "seats_held": 1,
              "private_bytes": None, "private_bytes_sampled": 0}
    monkeypatch.setattr(pool, "default_seat_base", lambda *_a, **_k: "HEAD")
    monkeypatch.setattr(pool, "_cow_prepare_outside_locks", lambda *_a, **_k: (None, None))
    monkeypatch.setattr(refresh, "_survey", lambda *_a, **_k: ([item], counts))
    monkeypatch.setattr(refresh.gc, "ledger_index_for_dir", lambda *_a, **_k: gc.LedgerIndex([], []))
    monkeypatch.setattr(refresh, "_unmerged", lambda *_a, **_k: 0)
    monkeypatch.setattr(refresh, "_pin", lambda *_a, **_k: pytest.fail("dirty seat must not be pinned"))
    monkeypatch.setattr(pool, "_retire_seat_worktree", lambda *_a, **_k: pytest.fail("dirty seat must not retire"))
    args = SimpleNamespace(operation_seconds=30, apply=True, warm=0, idle_hours=0, resumable_ok=False)
    home = tmp_path / "state"
    refresh._process(root, args, home, {}, time.monotonic() + args.operation_seconds)
    rows = (home / "harvest-ledger" / "pins.tsv").read_text(encoding="utf-8").splitlines()
    assert len(rows) == 2 and "changed_entries" in rows[1]


def test_dry_run_writes_no_state_or_lock_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _repo(tmp_path)
    _seat(root)
    home, awake_home = tmp_path / "state", tmp_path / "awake-state"
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(home))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(awake_home))
    _safe_survey(monkeypatch)
    def tree_state(path: Path):
        if not path.exists():
            return None
        return sorted(
            (str(item.relative_to(path)), item.is_dir(), item.is_symlink(),
             item.lstat().st_mtime_ns,
             item.read_bytes() if item.is_file() else None)
            for item in path.rglob("*")
        )
    before_git, before_state = tree_state(root / ".git"), tree_state(home)
    assert refresh.main(["--project-root", str(root)]) == 0
    assert tree_state(root / ".git") == before_git
    assert tree_state(home) == before_state
    assert not awake_home.exists()


def test_census_warns_after_growth(tmp_path: Path) -> None:
    home, root = tmp_path / "state", tmp_path / "repo"
    root.mkdir()
    old = {"type": "census", "timestamp": (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)).isoformat(),
           "project_root": str(root), "seats_total": 5, "private_bytes": 100,
           "private_bytes_sampled": 5}
    home.mkdir(exist_ok=True)
    (home / "seat-census.jsonl").write_text(json.dumps(old) + "\n", encoding="utf-8")
    refresh._census(home, root, {"seats_total": 7, "seats_free": 4, "seats_held": 3,
                                 "private_bytes": 130, "private_bytes_sampled": 7, "retired": 0})
    rows = [json.loads(line) for line in (home / "seat-census.jsonl").read_text().splitlines()]
    assert any(row["type"] == "warning" and "seats_total" in row["warning"] for row in rows)
