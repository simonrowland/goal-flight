"""Fixture-only tests for Goal Flight's unified retention sweep."""

from __future__ import annotations

import concurrent.futures
import ctypes
import datetime as dt
import errno
import fcntl
import gzip
import inspect
import json
import os
from pathlib import Path
import random
import signal
import shutil
import shlex
import socket
import stat
import subprocess
import sys
import threading
import textwrap
import time
import types
import unicodedata
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_dispatch  # noqa: E402
import goalflight_dispatch_paths  # noqa: E402
import goalflight_ledger  # noqa: E402
import goalflight_reap_dispatch_homes as reaper  # noqa: E402
import goalflight_seat_dedupe as seat_dedupe  # noqa: E402
import goalflight_status  # noqa: E402

_REAL_SCRATCH_PROCESS_GROUP_ALIVE = reaper._scratch_process_group_alive
_REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT = reaper._legacy_scratch_process_snapshot
_REAL_AWAKE_AGE_SWEEP = reaper.goalflight_awake.sweep_home_awake_ages

NOW = dt.datetime(2026, 10, 12, 20, 0, tzinfo=dt.timezone.utc)
SESSION_A = "00000000-0000-4000-8000-000000000034"
SESSION_B = "00000000-0000-4000-8000-000000000025"
_DEFAULT_ENDED_AT = object()


def _awake_age_entry(home_id: str) -> dict:
    awake = reaper.goalflight_awake
    state_dir = Path(os.environ["GOALFLIGHT_STATE_DIR"])
    state_path = (
        awake._dispatch_home_record_path(state_dir, home_id)
        if hasattr(awake, "_dispatch_home_record_path")
        else awake._namespace_paths(state_dir, "dispatch-homes")[0]
    )
    state = awake._read_state(state_path)
    assert state is not None
    return state["homes"][home_id]


def _fixture_awake_ages(
    home_ids: set[str], by_id: dict[str, dict], now: dt.datetime,
) -> dict[str, float | None]:
    ages: dict[str, float | None] = {}
    for home_id in home_ids:
        chain_ids = reaper._resume_chain_ids(home_id, by_id)
        if not chain_ids or any(
            member not in by_id
            or not reaper._codex_home_state_is_finished(by_id[member].get("state"))
            for member in chain_ids
        ):
            ages[home_id] = None
            continue
        ended = [reaper._parse_ended_at(by_id[member]) for member in chain_ids]
        if any(value is None for value in ended):
            ages[home_id] = None
            continue
        ages[home_id] = max(
            0.0,
            now.timestamp() - max(value.timestamp() for value in ended if value is not None),
        )
    return ages


def _fixture_home_age_from_identity(
    home: Path, identity: dict[str, int] | None, now: dt.datetime,
) -> float | None:
    if not isinstance(identity, dict):
        return None
    newest_mtime_ns = identity.get("newest_mtime_ns")
    if (
        isinstance(newest_mtime_ns, bool)
        or not isinstance(newest_mtime_ns, int)
        or newest_mtime_ns < 0
    ):
        return None
    activity = newest_mtime_ns / 1_000_000_000
    current = getattr(reaper, "_codex_home_age_timestamp", None)
    override = getattr(current, "_test_overrides", {}).get(home)
    if (
        isinstance(override, bool)
        or not isinstance(override, (int, float))
    ):
        return None
    activity = max(activity, float(override))
    return max(0.0, now.timestamp() - activity)


def _fixture_tree(tmp_path: Path, monkeypatch) -> tuple[Path, Path, Path, Path]:
    monkeypatch.setattr(
        reaper.goalflight_awake, "sys", SimpleNamespace(platform="linux"),
    )
    home = tmp_path / "home"
    home.mkdir(mode=0o700)
    state = tmp_path / "machine-state"
    codex_state = tmp_path / "codex-state"
    homes = codex_state / "dispatch-homes"
    dispatch = state / "dispatch"
    pidfiles = tmp_path / "pidfiles"
    ledger = state / "runs.d"
    legacy_scratch = tmp_path / "claude-temp-root"
    for path in (homes, dispatch, pidfiles, ledger, legacy_scratch):
        path.mkdir(parents=True)
    codex_state.chmod(0o700)
    homes.chmod(0o700)
    test_project = state / "test-project"
    test_project.mkdir()
    subprocess.run(["git", "init", "--quiet", str(test_project)], check=True)
    monkeypatch.setattr(reaper, "_legacy_claude_scratch_dir", lambda: legacy_scratch)

    def no_recorded_group(record, **kwargs):
        if record.get("worker_pgid") in (None, ""):
            return False
        return _REAL_SCRATCH_PROCESS_GROUP_ALIVE(record, **kwargs)

    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive", no_recorded_group,
    )
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(ledger))
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(codex_state))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(dispatch))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(pidfiles))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")

    def fixture_sweep_awake_ages(
        finished_home_keys, existing_home_ids, *, namespace,
        home_identities=None, **_kwargs,
    ):
        assert namespace == "dispatch-homes"
        records = [
            *reaper._records_from_directory(ledger),
            *reaper.goalflight_ledger._read_archived_records(),
        ]
        by_id, _children = reaper._relationships(records)
        ages = _fixture_awake_ages(set(finished_home_keys), by_id, NOW)
        for home_id in existing_home_ids:
            if home_id in finished_home_keys or home_id in by_id:
                continue
            age = _fixture_home_age_from_identity(
                homes / home_id,
                (home_identities or {}).get(home_id),
                NOW,
            )
            if age is not None:
                ages[home_id] = age
        return ages

    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages", fixture_sweep_awake_ages,
    )
    original_eligibility = reaper._codex_home_eligibility

    def fixture_eligibility(home, **kwargs):
        if kwargs.get("awake_age_by_home") is None:
            by_id = kwargs.get("by_id", {})
            now = kwargs.get("now", NOW)
            dispatch_id = reaper._canonical_home_id(
                kwargs.get("dispatch_id_override") or home.name,
            )
            if dispatch_id in by_id:
                kwargs["awake_age_by_home"] = _fixture_awake_ages(
                    {dispatch_id}, by_id, now,
                )
            else:
                kwargs["awake_age_by_home"] = {}
        return original_eligibility(home, **kwargs)

    monkeypatch.setattr(reaper, "_codex_home_eligibility", fixture_eligibility)
    original_home_maintenance = reaper._run_codex_home_maintenance

    def fixture_home_maintenance(**kwargs):
        if kwargs.get("awake_age_by_home") is None:
            records = [
                *(kwargs.get("records") or []),
                *reaper.goalflight_ledger._read_archived_records(),
            ]
            by_id, _children = reaper._relationships(records)
            now = kwargs.get("now", NOW)
            kwargs["awake_age_by_home"] = _fixture_awake_ages(
                set(by_id), by_id, now,
            )
            homes_dir = kwargs.get("homes_dir")
            if homes_dir is not None and Path(homes_dir).is_dir():
                for home in Path(homes_dir).iterdir():
                    if home.name in by_id:
                        continue
                    try:
                        info = home.lstat()
                    except OSError:
                        continue
                    kwargs["awake_age_by_home"][home.name] = (
                        _fixture_home_age_from_identity(
                            home, {"newest_mtime_ns": info.st_mtime_ns}, now,
                        )
                    )
        return original_home_maintenance(**kwargs)

    monkeypatch.setattr(
        reaper, "_run_codex_home_maintenance", fixture_home_maintenance,
    )
    import goalflight_task

    registry_path = goalflight_task.project_registry_index_path()
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    registry_path.write_text(json.dumps({"projects": []}), encoding="utf-8")
    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    # Most retention tests inject per-path occupancy verdicts. Exercise the
    # system-wide snapshot/cache itself in the dedicated tests below.
    monkeypatch.setattr(
        reaper, "_home_process_snapshot",
        lambda paths, **kwargs: reaper._legacy_scratch_process_snapshot(
            paths, **{key: value for key, value in kwargs.items()
                     if key not in {"process_path_cache", "max_age_seconds"}},
        ),
    )
    monkeypatch.setattr(
        reaper.shutil, "disk_usage", lambda _path: SimpleNamespace(free=100_000_000_000),
    )
    return homes, ledger, dispatch, pidfiles


class _SlowScandir:
    def __init__(self, entries, clock: list[float], scanned_entries: list[str], step: float):
        self.entries = entries
        self.clock = clock
        self.scanned_entries = scanned_entries
        self.step = step

    def __enter__(self):
        self.entries.__enter__()
        return self

    def __exit__(self, *args):
        return self.entries.__exit__(*args)

    def __iter__(self):
        return self

    def __next__(self):
        entry = next(self.entries)
        self.clock[0] += self.step
        self.scanned_entries.append(entry.name)
        return entry


def _write_project_registry(project_roots: list[Path]) -> Path:
    import goalflight_task

    path = goalflight_task.project_registry_index_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"projects": [{"project_root": str(root)} for root in project_roots]}),
        encoding="utf-8",
    )
    return path


def _home(homes: Path, dispatch_id: str) -> Path:
    path = homes / dispatch_id
    path.mkdir(mode=0o700)
    (path / "state.sqlite").write_bytes(b"home state" * 128)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    os.utime(path / "state.sqlite", (old, old))
    os.utime(path, (old, old))
    return path


def _scratch_dir(
    dispatch: Path, dispatch_id: str, *, idle: dt.timedelta = dt.timedelta(hours=7),
    files: dict[str, bytes] | None = None,
) -> Path:
    path = dispatch / f"{reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)}.scratch"
    path.mkdir()
    path.chmod(0o700)
    for name, contents in (files or {}).items():
        child = path / name
        child.parent.mkdir(parents=True, exist_ok=True)
        child.write_bytes(contents)
    timestamp = (NOW - idle).timestamp()
    for directory, directories, filenames in os.walk(path, topdown=False, followlinks=False):
        for name in [*directories, *filenames]:
            os.utime(Path(directory) / name, (timestamp, timestamp), follow_symlinks=False)
        os.utime(directory, (timestamp, timestamp))
    return path


def _scratch_tombstone(
    dispatch: Path, name: str, *, inode_offset: int = 0,
    created_at: dt.datetime = NOW, old_format: bool = False,
) -> Path:
    source = dispatch / f"{name}.scratch"
    source.mkdir(mode=0o700)
    expected_inode = source.lstat().st_ino + inode_offset
    created_ns = int(created_at.timestamp()) * 1_000_000_000 + created_at.microsecond * 1_000
    if old_format:
        tombstone = dispatch / (
            f".{name}.scratch.reaping-{expected_inode}-{created_ns}-123-456"
        )
        source.rename(tombstone)
        return tombstone
    staging_name = (
        f".scratch-staging-{expected_inode}-{created_ns}-123-456--{name}.scratch"
    )
    tombstone = dispatch / (
        f".{staging_name}.reaping-{expected_inode}-{created_ns}-123-456"
    )
    source.rename(tombstone)
    return tombstone


def _record(
    ledger: Path,
    dispatch_id: str,
    *,
    state: str = "complete",
    ended_at: dt.datetime | None | object = _DEFAULT_ENDED_AT,
    **fields: object,
) -> dict:
    if ended_at is _DEFAULT_ENDED_AT:
        ended_at = NOW - dt.timedelta(
            days=8 if fields.get("codex_home") else 2,
        )
    record = {
        "schema": "goalflight.dispatch.v1",
        "dispatch_id": dispatch_id,
        "state": state,
        "hostname": socket.gethostname(),
        "worker_pid": 999_999_991,
        "project_root": str(ledger.parent / "test-project"),
        **fields,
    }
    if ended_at is not None:
        record["ended_at"] = ended_at.isoformat().replace("+00:00", "Z")
    filename = reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)
    (ledger / f"{filename}.json").write_text(json.dumps(record), encoding="utf-8")
    return record


def _mark_managed_seat_reclaimable(
    ledger: Path, project_root: Path, seat: Path, dispatch_id: str,
) -> None:
    import goalflight_worktree_pool

    dead_pid = 2**30
    worker_identity = {"pid": dead_pid, "start_token": "exited-test-worker"}
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        project_root, seat.name,
    )
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=dead_pid, start_token=worker_identity["start_token"])
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()
    _record(
        ledger, dispatch_id, state="complete", worker_pid=dead_pid,
        worker_identity=worker_identity, project_root=str(project_root),
    )


def _dead(_record: dict, **_kwargs) -> tuple[bool, str]:
    return False, "dead"


def _run(
    homes, ledger, dispatch, pidfiles, *, probe=_dead, delete=True,
    dispatch_gc_apply=None, scratch_days=3, tail_days=7, deadline=None,
    include_housekeeping=False,
):
    return reaper._run_dispatch_retention(
        homes_dir=homes,
        ledger_dir=ledger,
        dispatch_dir=dispatch,
        pidfile_dir=pidfiles,
        now=NOW,
        identity_probe=probe,
        delete=delete,
        dispatch_gc_apply=dispatch_gc_apply,
        scratch_days=scratch_days,
        tail_days=tail_days,
        include_housekeeping=include_housekeeping,
        deadline=deadline,
    )


def test_old_terminal_dispatch_scratch_is_deleted_and_reported(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = dispatch / "old-terminal.scratch"
    scratch.mkdir()
    scratch.chmod(0o700)
    (scratch / "payload.bin").write_bytes(b"scratch payload" * 128)
    expected_bytes = reaper.allocated_tree_bytes(scratch)
    _record(ledger, "old-terminal", ended_at=NOW - dt.timedelta(days=2))

    report = _run(homes, ledger, dispatch, pidfiles)

    assert not scratch.exists()
    assert report["deleted_count"] == 1
    assert report["deleted_allocated_bytes"] == expected_bytes


def test_live_dispatch_tree_is_not_deleted_as_an_eligible_scratch_path(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = dispatch / "review.scratch"
    scratch.mkdir()
    payload = scratch / "live-worker"
    payload.write_text("keep", encoding="utf-8")
    _set_tree_mtime(scratch, (NOW - dt.timedelta(days=2)).timestamp())
    _record(ledger, "review")
    _record(ledger, "review.scratch", state="running", ended_at=NOW)

    _run(homes, ledger, dispatch, pidfiles, scratch_days=1)

    assert scratch.is_dir()
    assert payload.read_text(encoding="utf-8") == "keep"


def test_journal_dispatch_id_protects_a_colliding_scratch_path(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = dispatch / "review.scratch"
    scratch.mkdir()
    payload = scratch / "live-worker"
    payload.write_text("keep", encoding="utf-8")
    _set_tree_mtime(scratch, (NOW - dt.timedelta(days=2)).timestamp())
    _record(ledger, "review")

    import goalflight_journal

    project = tmp_path / "journal-project"
    project.mkdir()
    authority = goalflight_journal.open_or_create_journal(project)
    prepared = authority.prepare_attempt("review.scratch")
    assert prepared.committed and prepared.value is not None
    started = authority.start_attempt(
        prepared.value.attempt_id, prepared.value.launch_token,
    )
    assert started.committed and started.value is not None
    running = authority.mark_attempt_running(
        started.value.attempt_id,
        started.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={},
    )
    assert running.committed

    _run(homes, ledger, dispatch, pidfiles, scratch_days=1)

    assert scratch.is_dir()
    assert payload.read_text(encoding="utf-8") == "keep"


def test_record_scratch_retention_never_removes_a_symlink(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    target = tmp_path / "scratch-target"
    target.mkdir()
    payload = target / "keep"
    payload.write_text("keep", encoding="utf-8")
    scratch = dispatch / "linked.scratch"
    scratch.symlink_to(target, target_is_directory=True)
    _record(ledger, "linked")

    _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_symlink()
    assert payload.read_text(encoding="utf-8") == "keep"


@pytest.mark.parametrize(
    ("ended_at", "probe", "reason"),
    [
        (NOW - dt.timedelta(days=2), lambda _record: (True, "live"), "live_worker"),
        (NOW - dt.timedelta(days=2), lambda _record: (False, "unknown"), "liveness_indeterminate"),
        (NOW - dt.timedelta(hours=23), _dead, "inside_minimum_age"),
    ],
)
def test_dispatch_scratch_is_kept_for_live_unknown_or_recent_dispatch(
    tmp_path: Path, monkeypatch, ended_at, probe, reason,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = dispatch / "kept.scratch"
    scratch.mkdir()
    (scratch / "payload.bin").write_bytes(b"scratch payload" * 128)
    _record(ledger, "kept", ended_at=ended_at)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe)

    assert scratch.is_dir()
    assert report["deleted_count"] == 0
    assert report["deleted_allocated_bytes"] == 0
    assert report["kept_reasons"][reason] >= 1


def test_failed_record_scratch_delete_makes_sweep_incomplete_and_cli_nonzero(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = dispatch / "blocked.scratch"
    scratch.mkdir()
    (scratch / "payload.bin").write_bytes(b"cannot delete")
    _record(ledger, "blocked")
    scratch.chmod(0o500)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(reaper, "SWEEP_INTERVAL_S", 0)
    monkeypatch.setattr(
        reaper, "_sweep_identity_snapshot_probe",
        lambda _records, _probe, **_kwargs: _dead,
    )
    monkeypatch.setattr(
        reaper, "_project_roots", lambda *_args, **_kwargs: set(),
    )
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)
    run_retention_sweep = reaper.run_retention_sweep
    observed_sweeps = []

    def capture_sweep(**kwargs):
        result = run_retention_sweep(**kwargs)
        observed_sweeps.append(result)
        return result

    monkeypatch.setattr(reaper, "run_retention_sweep", capture_sweep)
    try:
        result = reaper.main([
            "--delete", "--json", "--homes-dir", str(homes),
            "--ledger-dir", str(ledger),
        ])
        output = capsys.readouterr()

        assert result != 0
        assert "INCOMPLETE" in output.err
        assert "scratch_delete_failed" in output.err
        assert scratch.is_dir()
        assert observed_sweeps[0]["cleanup_errors"]
        assert observed_sweeps[0]["artifacts"]["kept_reasons"][
            "scratch_delete_failed"
        ] == 1
    finally:
        scratch.chmod(0o700)


def test_dispatch_artifact_retention_dry_run_reports_age_based_classes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "old-dispatch", ended_at=NOW - dt.timedelta(days=10))
    scratch = dispatch / "old-dispatch.scratch"
    scratch.mkdir()
    scratch.chmod(0o700)
    (scratch / "marker").write_bytes(b"scratch")
    _set_tree_mtime(scratch, (NOW - dt.timedelta(days=10)).timestamp())
    tail = dispatch / "old-dispatch.tail"
    tail.write_bytes(b"tail output")
    tail_time = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(tail, (tail_time, tail_time))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)
    gc = report["dispatch_gc"]

    assert gc["mode"] == "dry-run"
    assert gc["classes"]["would_remove"] == {
        "count": 1, "bytes": reaper.allocated_tree_bytes(scratch),
    }
    assert gc["classes"]["would_compress"] == {
        "count": 1, "bytes": reaper.allocated_tree_bytes(tail),
    }
    assert gc["pin_strategy"].startswith("explicit dispatch id list")
    assert scratch.is_dir() and tail.is_file()


def test_dispatch_artifact_retention_apply_removes_scratch_and_compresses_tail(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "old-dispatch", ended_at=NOW - dt.timedelta(days=10))
    scratch = _scratch_dir(
        dispatch, "old-dispatch", idle=dt.timedelta(days=10),
        files={"marker": b"scratch"},
    )
    tail = dispatch / "old-dispatch.tail"
    tail.write_bytes(b"tail output")

    report = _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True,
    )
    compressed = Path(str(tail) + ".gz")

    assert not scratch.exists() and not tail.exists()
    assert gzip.decompress(compressed.read_bytes()) == b"tail output"
    assert report["deleted_count"] == 1
    assert report["dispatch_gc"]["removed_count"] == 0
    assert report["dispatch_gc"]["compressed_count"] == 1


def test_dispatch_gc_uses_process_snapshot_for_real_tail(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "snapshot-tail-owner", ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / "snapshot-tail-owner.tail"
    tail.write_bytes(b"tail")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(tail, (old, old))

    report = _run(
        homes, ledger, dispatch, pidfiles,
        delete=False, tail_days=3,
    )

    assert report["dispatch_gc"]["classes"]["would_compress"]["count"] == 1
    assert tail.is_file()


def test_dispatch_artifact_retention_keeps_live_unknown_recent_pinned_and_resumed(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "live-worker", ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, "unknown-state", state="unknown-state", ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, "recent-worker", ended_at=NOW - dt.timedelta(days=1))
    _record(ledger, "pinned-worker", ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, "parent-worker", ended_at=NOW - dt.timedelta(days=10))
    _record(
        ledger, "resume-child", state="running", ended_at=None,
        parent_dispatch_id="parent-worker",
    )
    # Private, aged trees let this test measure liveness/status/pin classes;
    # 0755 scratch roots now correctly fail the uid-scoped lsof coverage gate.
    for dispatch_id in (
        "live-worker", "missing-worker", "unknown-state",
        "recent-worker", "pinned-worker", "parent-worker",
    ):
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=10))
    (dispatch / "pinned-worker.tail").write_bytes(b"pinned")
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text("pinned-worker\n", encoding="utf-8")

    def probe(record):
        return (True, "live") if record["dispatch_id"] == "live-worker" else _dead(record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe, delete=False)
    classes = report["dispatch_gc"]["classes"]
    assert classes["skipped_live"]["count"] == 1
    assert classes["skipped_unknown"]["count"] == 3
    assert classes["skipped_recent"]["count"] == 1
    assert classes["skipped_pinned"]["count"] == 1
    live_reason = report["dispatch_gc"]["skipped_live_by_reason"]["live_worker"]
    assert live_reason["count"] == 1
    assert live_reason["example_dispatch_ids"] == ["live-worker"]


def test_blocked_scratch_is_kept_for_resume_without_worker_probe(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id in ("resumable-live", "resumable-unknown", "resumable-pinned"):
        _record(
            ledger, dispatch_id, state="blocked",
            ended_at=NOW - dt.timedelta(days=10),
        )
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
        "resumable-pinned\n", encoding="utf-8",
    )

    def probe(record):
        dispatch_id = record["dispatch_id"]
        if dispatch_id == "resumable-live":
            return True, "live"
        if dispatch_id == "resumable-unknown":
            return False, "identity_indeterminate"
        return _dead(record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe, delete=False)
    classes = report["dispatch_gc"]["classes"]

    assert classes["skipped_unknown"]["count"] == 3
    assert classes["skipped_live"]["count"] == 0
    assert classes["would_remove"]["count"] == 0
    assert all(
        (dispatch / f"{dispatch_id}.scratch").is_dir()
        for dispatch_id in ("resumable-live", "resumable-unknown", "resumable-pinned")
    )


def test_nonterminal_artifacts_use_worker_identity_before_live_classification(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id in ("orphaned-worker", "unverified-worker", "live-running-worker"):
        _record(
            ledger, dispatch_id, state="running",
            ended_at=NOW - dt.timedelta(days=10),
        )
        # The test's age and spawn-proof cases need a censusable private root.
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=10))

    def probe(record):
        dispatch_id = record["dispatch_id"]
        if dispatch_id == "orphaned-worker":
            return False, "pid_reused_start_token"
        if dispatch_id == "live-running-worker":
            return True, "live"
        return False, "identity_indeterminate"

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe, delete=False)
    classes = report["dispatch_gc"]["classes"]

    assert classes["skipped_live"]["count"] == 0
    assert classes["skipped_unknown"]["count"] == 3


def test_identity_inactive_uses_worker_identity_not_controller_fallback() -> None:
    terminal = {
        "dispatch_id": "terminal-without-worker",
        "state": "failed_worktree",
        "worker_pid": None,
        "controller_pid": 123,
        "controller_identity": {"pid": 123, "start_token": "controller-generation"},
        "claimant_pid": 456,
        "claimant_identity": {"pid": 456, "start_token": "claimant-generation"},
    }
    queued = {**terminal, "dispatch_id": "queued-without-worker", "state": "queued"}

    assert reaper._identity_inactive(terminal, reaper.goalflight_ledger.identity_matches) == (
        False, "liveness_indeterminate",
    )
    assert reaper._identity_inactive(queued, reaper.goalflight_ledger.identity_matches) == (
        False, "liveness_indeterminate",
    )


def test_dispatcher_spawn_proof_controls_terminal_no_pid_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    rows = (
        ("failed-no-worker", "failed_worktree", None),
        ("queued-no-worker", "queued", None),
        ("throttled-dead-worker", "transient_throttle", 123),
        ("breadcrumb-dead-worker", "blocked_task_breadcrumb", 456),
    )
    for dispatch_id, state, worker_pid in rows:
        _record(
            ledger, dispatch_id, state=state,
            ended_at=NOW - dt.timedelta(days=10), worker_pid=worker_pid,
            controller_pid=789,
            controller_identity={"pid": 789, "start_token": "controller-generation"},
            **(
                {"prelaunch_failure": True, "spawn_state": "none"}
                if dispatch_id == "failed-no-worker" else {}
            ),
        )
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=10))
    _record(
        ledger, "spawn-attempted-no-worker", state="complete",
        ended_at=NOW - dt.timedelta(days=10), worker_pid=None,
        prelaunch_failure=True, worker_spawn_attempted=True,
        spawn_state="attempted",
    )
    _scratch_dir(dispatch, "spawn-attempted-no-worker", idle=dt.timedelta(days=10))
    _record(
        ledger, "lineage-parent", state="complete",
        ended_at=NOW - dt.timedelta(days=10), worker_pid=789,
    )
    _record(
        ledger, "lineage-child", state="failed_worktree",
        ended_at=NOW - dt.timedelta(days=10), worker_pid=None,
        parent_dispatch_id="lineage-parent",
        prelaunch_failure=True, spawn_state="none",
    )
    _scratch_dir(dispatch, "lineage-parent", idle=dt.timedelta(days=10))

    def probe(record):
        return (False, "no_pid") if not record.get("worker_pid") else (False, "dead")

    original_group_check = reaper._scratch_process_group_alive

    def group_check(record, **kwargs):
        if record["dispatch_id"] == "queued-no-worker":
            pytest.fail("a queued record without a worker PID is orphaned, not live by PGID")
        return original_group_check(record, **kwargs)

    monkeypatch.setattr(reaper, "_scratch_process_group_alive", group_check)
    report = _run(homes, ledger, dispatch, pidfiles, probe=probe, delete=False)
    classes = report["dispatch_gc"]["classes"]

    assert classes["would_remove"]["count"] == 2
    # Blocked, throttled, queued, and attempted-but-unobserved launches all
    # stay out of the deletion set until their state can be proven disposable.
    assert classes["skipped_unknown"]["count"] == 4
    assert classes["skipped_live"]["count"] == 0


def test_skipped_live_reason_examples_are_capped_at_twenty(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for index in range(25):
        dispatch_id = f"live-{index:02d}"
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=10))

    report = _run(
        homes, ledger, dispatch, pidfiles,
        probe=lambda _record: (True, "live"), delete=False,
    )
    reason = report["dispatch_gc"]["skipped_live_by_reason"]["live_worker"]

    assert reason["count"] == 25
    assert len(reason["example_dispatch_ids"]) == 20
    assert reason["example_dispatch_ids"] == [f"live-{index:02d}" for index in range(20)]


def test_rootless_terminal_resume_chain_reclaims_old_scratch(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "rootless-terminal"
    scratch = _scratch_dir(
        dispatch, dispatch_id, idle=dt.timedelta(days=5),
    )
    record = _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
        worker_pid=123456789, worker_pgid=123456789,
        worker_identity={"pid": 123456789, "start_token": "exited-worker"},
        worker_group_leader_identity={"pid": 123456789, "start_token": "exited-worker"},
        queue_launch_token="rootless-launch",
        producer_group_contract=True,
        producer_group_contract_enforced=True,
    )
    record.pop("project_root")
    record_path = ledger / f"{dispatch_id}.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")
    child = _record(
        ledger, "rootless-terminal-child", parent_dispatch_id=dispatch_id,
        ended_at=NOW - dt.timedelta(days=5),
    )
    child.pop("project_root")
    (ledger / "rootless-terminal-child.json").write_text(
        json.dumps(child), encoding="utf-8",
    )
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])
    monkeypatch.setattr(
        goalflight_dispatch, "enumerate_token_producers",
        lambda *_args, **_kwargs: goalflight_dispatch.ProducerSetResult(
            goalflight_dispatch.ProducerSetState.DEAD,
        ),
    )

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert not scratch.exists()
    assert report["deleted_count"] == 1


def test_scratch_lookup_uses_readable_records_when_signed_inventory_changes(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "scheduled-inventory-churn"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    for index in range(40):
        _record(ledger, f"unrelated-ledger-row-{index}")

    # An unrelated ledger write does not invalidate this owner's records.
    monkeypatch.setattr(
        reaper, "_complete_record_inventory_with_signatures", lambda *_args, **_kwargs: None,
    )
    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert not scratch.exists()
    assert report["scratch_kept_reasons"].get("missing_record", 0) == 0
    assert report["deleted_count"] == 1


def test_scratch_keeps_when_ledger_changes_during_sweep(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "unrelated-ledger-churn-owner"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    published = False

    def publish_unrelated_during_probe(record):
        nonlocal published
        if not published:
            _record(ledger, "unrelated-ledger-churn-row", state="running")
            published = True
        return _dead(record)

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=publish_unrelated_during_probe, delete=True,
    )

    assert published
    assert scratch.is_dir()
    assert report["scratch_deleted_count"] == 0


def test_scratch_keeps_when_own_ledger_record_changes_during_probe(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "own-ledger-churn-owner"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    record = _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
    changed = False

    def rewrite_own_record_during_probe(_record):
        nonlocal changed
        if not changed:
            path.write_text(json.dumps({**record, "reason": "changed"}), encoding="utf-8")
            changed = True
        return _dead(_record)

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=rewrite_own_record_during_probe, delete=True,
    )

    assert changed
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("eligibility_changed", 0) == 1


def test_scratch_keeps_when_own_ledger_record_is_unreadable(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "unreadable-own-ledger-owner"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    real_lstat = Path.lstat

    def unreadable_record_stat(path: Path):
        if path == ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)}.json":
            raise PermissionError("test unreadable record")
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", unreadable_record_stat)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("ledger_unreadable", 0) >= 1


def test_scratch_keeps_possible_unreadable_resume_child(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "unreadable-child-parent"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    (ledger / "malformed-child.json").write_text("{", encoding="utf-8")

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("ledger_unreadable", 0) >= 1


def test_scratch_keeps_unreadable_row_when_chain_has_no_end_times(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "missing-end-time-parent"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=None)
    (ledger / "malformed-child.json").write_text("{", encoding="utf-8")

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("ledger_unreadable", 0) >= 1


def test_scratch_rechecks_only_chain_and_new_rows_after_unrelated_churn(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for index in range(1200):
        _record(ledger, f"inventory-row-{index:04d}")
    owner_ids = [f"bounded-owner-{index}" for index in range(4)]
    scratches = []
    for dispatch_id in owner_ids:
        scratches.append(_scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5)))
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))

    read_text = Path.read_text
    ledger_reads = 0
    churn_written = False

    def count_reads_and_publish(path: Path, *args, **kwargs):
        nonlocal ledger_reads, churn_written
        if path.parent == ledger and path.suffix == ".json":
            ledger_reads += 1
            if not churn_written and path.name == f"{owner_ids[0]}.json":
                _record(ledger, "mid-sweep-unrelated-row", state="running")
                churn_written = True
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", count_reads_and_publish)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert churn_written
    assert report["scratch_would_delete_count"] == len(owner_ids)
    assert report["scratch_deleted_count"] == 0
    assert report["scratch_kept_reasons"].get("ledger_unreadable", 0) == 0
    # Unrelated rows added after the baseline are reconciled without invalidating
    # the completed snapshot; a new reference or lineage is still caught per item.
    assert ledger_reads <= 1200 + len(owner_ids) * 5 + len(owner_ids)
    assert all(scratch.is_dir() for scratch in scratches)


def test_scratch_keeps_in_place_reference_rewrite_while_resume_lock_is_held(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "scheduled-signature-owner"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
        engine="grok", engine_session_id=SESSION_B,
    )
    sibling = _record(ledger, "scheduled-signature-sibling", engine="grok")
    sibling_path = ledger / f"{sibling['dispatch_id']}.json"
    lock_path = goalflight_dispatch_paths.engine_resume_lock_path("grok", SESSION_B)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    real_lock_users = reaper._lock_users
    rewritten = False

    def rewrite_while_lock_held(ids, *args, **kwargs):
        nonlocal rewritten
        if not rewritten and ids == {dispatch_id}:
            current = json.loads(sibling_path.read_text(encoding="utf-8"))
            current.update(state="running", parent_dispatch_id=dispatch_id)
            sibling_path.write_text(json.dumps(current), encoding="utf-8")
            rewritten = True
        return real_lock_users(ids, *args, **kwargs)

    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        monkeypatch.setattr(reaper, "_lock_users", rewrite_while_lock_held)
        _artifacts, report = reaper._run_dispatch_scratch_phase(
            dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
            identity_probe=_dead, delete=True,
        )
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)

    assert rewritten
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("resume_lock_busy", 0) == 1


def test_scratch_signature_checks_are_per_record_for_large_ledger(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    count = 8
    for index in range(2000):
        _record(ledger, f"large-ledger-row-{index}")
    scratches = []
    for index in range(count):
        dispatch_id = f"large-ledger-owner-{index}"
        scratches.append(_scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5)))
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    real_lstat = Path.lstat
    ledger_lstats = 0

    def count_ledger_lstats(path: Path):
        nonlocal ledger_lstats
        if path.parent == ledger and path.suffix == ".json":
            ledger_lstats += 1
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", count_ledger_lstats)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert report["scratch_deleted_count"] == 0
    # One full inventory read plus a constant number of per-owner checks.
    assert ledger_lstats < 2000 + count * 12
    assert all(scratch.is_dir() for scratch in scratches)


@pytest.mark.parametrize("hostname", ["foreign", "missing"])
@pytest.mark.parametrize("artifact", ["scratch", "legacy_scratch", "tail", "home"])
def test_artifact_retention_keeps_records_with_unknown_hostname(
    tmp_path: Path, monkeypatch, hostname: str, artifact: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = f"hostname-{hostname}-{artifact}"
    home = _home(homes, dispatch_id) if artifact == "home" else None
    record = _record(
        ledger, dispatch_id, engine="codex",
        codex_home=str(home) if home else None,
        codex_home_owner_dispatch_id=dispatch_id if home else None,
        hostname="remote-worker" if hostname == "foreign" else None,
    )
    if hostname == "missing":
        record.pop("hostname")
    record_path = ledger / f"{dispatch_id}.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")

    if artifact == "scratch":
        scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    elif artifact == "legacy_scratch":
        scratch = reaper._legacy_claude_scratch_dir() / dispatch_id
        scratch.mkdir()
        (scratch / "marker").write_text("legacy", encoding="utf-8")
        _set_tree_mtime(scratch, (NOW - dt.timedelta(days=5)).timestamp())
    elif artifact == "tail":
        scratch = dispatch / f"{dispatch_id}.tail"
        scratch.write_bytes(b"tail")
        os.utime(scratch, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    else:
        scratch = home

    if artifact == "home":
        inventory = reaper._complete_record_inventory(ledger)
        assert inventory is not None
        records, by_id, _children, _inventory_mtime_ns = inventory
        report = reaper._run_codex_home_maintenance(
            homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
            records_complete=True, now=NOW, identity_probe=_dead, delete=True,
        )
        assert report["deleted_count"] == 0
    else:
        report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert scratch is not None and scratch.exists()


def test_legacy_scratch_keeps_a_live_group_member_outside_the_scratch_tree(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive", _REAL_SCRATCH_PROCESS_GROUP_ALIVE,
    )
    live = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        live_identity = reaper.goalflight_ledger.process_identity(live.pid)
        assert live_identity is not None
        dispatch_id = "legacy-live-group-member"
        dead_pid = 123456789
        _record(
            ledger, dispatch_id,
            worker_pid=dead_pid,
            worker_identity={"pid": dead_pid, "start_token": "exited-worker"},
            worker_pgid=live.pid,
            worker_group_leader_identity=live_identity,
            producer_descendants=[{"pid": live.pid, "identity": live_identity}],
            queue_launch_token="legacy-live-group",
            producer_group_contract=True,
            producer_group_contract_enforced=True,
        )
        scratch = reaper._legacy_claude_scratch_dir() / dispatch_id
        scratch.mkdir()
        (scratch / "marker").write_text("legacy", encoding="utf-8")
        _set_tree_mtime(scratch, (NOW - dt.timedelta(days=5)).timestamp())

        def probe(record):
            if int(record.get("worker_pid") or 0) == live.pid:
                return True, "live"
            return _dead(record)

        report = reaper._run_dispatch_retention(
            homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
            pidfile_dir=pidfiles, now=NOW, identity_probe=probe, delete=True,
        )

        assert Path.cwd().resolve() != scratch.resolve()
        assert scratch.is_dir()
        # Legacy scratch is report-only, independent of its former batch lsof gate.
        assert report["legacy_deleted_count"] == 0
    finally:
        live.terminate()
        live.wait(timeout=10)


def test_scratch_final_gate_keeps_record_changed_during_tree_walk(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "record-changed-before-final-gate"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    record_path = ledger / f"{dispatch_id}.json"
    changed = False

    original_tree_safe = reaper._directory_tree_safe

    def change_during_tree_walk(directory_fd, **kwargs):
        nonlocal changed
        result = original_tree_safe(directory_fd, **kwargs)
        record = json.loads(record_path.read_text(encoding="utf-8"))
        record["state"] = "running"
        record_path.write_text(json.dumps(record), encoding="utf-8")
        changed = True
        return result

    monkeypatch.setattr(reaper, "_directory_tree_safe", change_during_tree_walk)
    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert changed
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("used_by_non_terminal_record", 0) + report["scratch_kept_reasons"].get("eligibility_changed", 0) == 1


def test_scheduled_scratch_keeps_new_child_published_before_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "scheduled-signature-owner"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    changed = False
    original_tree_safe = reaper._directory_tree_safe

    def rewrite_during_tree_walk(directory_fd, **kwargs):
        nonlocal changed
        result = original_tree_safe(directory_fd, **kwargs)
        _record(
            ledger, "scheduled-signature-child", state="running",
            parent_dispatch_id=dispatch_id,
        )
        changed = True
        return result

    monkeypatch.setattr(reaper, "_directory_tree_safe", rewrite_during_tree_walk)
    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert changed
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"].get("used_by_non_terminal_record", 0) + report["scratch_kept_reasons"].get("eligibility_changed", 0) == 1


def test_scratch_final_gate_keeps_record_changed_during_census(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "record-changed-during-census"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    record_path = ledger / f"{dispatch_id}.json"
    tree_walked = False
    census_ran = False
    original_tree_safe = reaper._directory_tree_safe

    def mark_tree_walk(directory_fd, **kwargs):
        nonlocal tree_walked
        result = original_tree_safe(directory_fd, **kwargs)
        tree_walked = True
        return result

    def change_during_census(paths, *, deadline=None, **_kwargs):
        nonlocal census_ran
        assert tree_walked
        record = json.loads(record_path.read_text(encoding="utf-8"))
        record["state"] = "running"
        record_path.write_text(json.dumps(record), encoding="utf-8")
        census_ran = True
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_directory_tree_safe", mark_tree_walk)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", change_during_census)
    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert tree_walked and census_ran
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["eligibility_changed"] == 1


def test_scratch_census_runs_after_slow_liveness_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "opened-during-liveness-gate"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    real_snapshot_probe = reaper._sweep_identity_snapshot_probe
    events = []
    liveness_calls = 0
    opened_during_gate = False

    def slow_liveness_gate(records, probe, *, deadline=None):
        nonlocal liveness_calls, opened_during_gate
        liveness_calls += 1
        if liveness_calls == 1:
            events.append("gate")
            opened_during_gate = True
        return real_snapshot_probe(records, probe, deadline=deadline)

    def census(paths, *, deadline=None, **_kwargs):
        events.append("census")
        assert opened_during_gate
        return {os.path.abspath(path): (False, "lsof_hit") for path in paths}

    monkeypatch.setattr(reaper, "_sweep_identity_snapshot_probe", slow_liveness_gate)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert events == ["gate", "census"]
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_scratch_census_requires_private_owned_root(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "shared-permission-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    scratch.chmod(0o755)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda *_args, **_kwargs: pytest.fail("lsof must not decide shared scratch"),
    )

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["scratch_permissions_unverifiable"] == 1


def test_old_scratch_tombstones_are_recovered_and_recent_ones_are_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    old = _scratch_tombstone(
        dispatch, "interrupted", created_at=NOW - dt.timedelta(minutes=11),
    )
    recent = _scratch_tombstone(
        dispatch, "recent", created_at=NOW - dt.timedelta(minutes=5),
    )
    boundary = _scratch_tombstone(
        dispatch, "boundary", created_at=NOW - dt.timedelta(minutes=10),
    )
    (old / "partial").write_text("partial", encoding="utf-8")
    old_mtime = (NOW - dt.timedelta(minutes=5)).timestamp()
    old_directory_mtime = (NOW - dt.timedelta(minutes=11)).timestamp()
    os.utime(old, (old_mtime, old_mtime))
    os.utime(recent, (old_directory_mtime, old_directory_mtime))
    os.utime(boundary, (old_directory_mtime, old_directory_mtime))
    census_paths = []

    def clear_tombstone_census(paths, *, deadline=None, **_kwargs):
        census_paths.extend(paths)
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", clear_tombstone_census,
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert not old.exists()
    assert old in census_paths
    assert recent.is_dir()
    assert boundary.is_dir()
    assert report["scratch_tombstones_found_count"] == 3
    assert report["scratch_tombstones_would_remove_count"] == 1
    assert report["scratch_tombstones_removed_count"] == 1


def test_scratch_tombstone_recovery_rejects_unverifiable_or_changed_inode(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    changed = _scratch_tombstone(
        dispatch, "changed", inode_offset=1,
        created_at=NOW - dt.timedelta(minutes=11),
    )
    legacy = dispatch / ".legacy.scratch.reaping-123-456"
    legacy.mkdir(mode=0o700)
    old_time = (NOW - dt.timedelta(minutes=11)).timestamp()
    os.utime(changed, (old_time, old_time))
    os.utime(legacy, (old_time, old_time))

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert changed.is_dir() and legacy.is_dir()
    assert report["scratch_tombstones_inode_mismatch_count"] == 1
    assert report["scratch_tombstones_unverifiable_count"] == 1
    assert report["scratch_kept_reasons"]["tombstone_inode_mismatch"] == 1
    assert report["scratch_kept_reasons"]["tombstone_provenance_unverifiable"] == 1
    assert report["scratch_tombstones_would_remove_count"] == 0
    assert report["scratch_tombstones_removed_count"] == 0


def test_new_scratch_tombstone_uses_rename_time_not_tree_mtime(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "interrupted-tree", idle=dt.timedelta(days=5))
    root_info = scratch.lstat()
    monkeypatch.setattr(
        reaper, "_remove_directory_contents", lambda _fd, **_kwargs: False,
    )

    assert not reaper._remove_dispatch_scratch(scratch, dispatch, root_info)
    tombstones = [
        path for path in dispatch.iterdir()
        if path.name.startswith(".") and ".scratch.reaping-" in path.name
    ]
    assert len(tombstones) == 1
    tombstone = tombstones[0]
    assert tombstone.lstat().st_mtime < time.time() - dt.timedelta(minutes=10).total_seconds()

    now = dt.datetime.now(dt.timezone.utc)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=now,
        identity_probe=_dead, delete=True,
    )

    assert tombstone.is_dir()
    assert report["scratch_tombstones_found_count"] == 1
    assert report["scratch_tombstones_would_remove_count"] == 0
    assert report["scratch_tombstones_removed_count"] == 0


def test_scratch_tombstone_recovery_unlinks_symlinks_without_following_them(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    outside = tmp_path / "outside"
    outside.mkdir()
    protected = outside / "keep"
    protected.write_text("safe", encoding="utf-8")
    tombstone = _scratch_tombstone(
        dispatch, "linked", created_at=NOW - dt.timedelta(minutes=11),
    )
    (tombstone / "escape").symlink_to(outside, target_is_directory=True)
    old_time = (NOW - dt.timedelta(minutes=11)).timestamp()
    os.utime(tombstone, (old_time, old_time))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert not tombstone.exists()
    assert protected.read_text(encoding="utf-8") == "safe"
    assert report["scratch_tombstones_would_remove_count"] == 1
    assert report["scratch_tombstones_removed_count"] == 1


def test_aged_tombstone_census_uses_terminal_eligibility_and_keeps_held_stage(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    clear_tombstone = _scratch_tombstone(
        dispatch, "aged-clear", created_at=NOW - dt.timedelta(minutes=11),
    )
    held_tombstone = _scratch_tombstone(
        dispatch, "aged-held", created_at=NOW - dt.timedelta(minutes=11),
    )
    _record(ledger, "aged-clear", ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "aged-held", ended_at=NOW - dt.timedelta(days=5))

    def staged_alias(tombstone: Path) -> Path:
        prefix, _marker, _token = tombstone.name.rpartition(".scratch.reaping-")
        return dispatch / f"{prefix[1:]}.scratch"

    held_stage = staged_alias(held_tombstone)
    census_calls = []

    def census(paths, *, deadline=None, eligible_for_platform_eperm=None, **_kwargs):
        census_calls.append(tuple(paths))
        assert eligible_for_platform_eperm is not None
        assert all(eligible_for_platform_eperm[os.path.abspath(path)] for path in paths)
        return {
            os.path.abspath(path): (
                path != held_stage, "lsof_hit" if path == held_stage else "",
            )
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(census_calls) == 1
    assert held_stage in census_calls[0]
    assert not clear_tombstone.exists()
    assert held_tombstone.is_dir()
    assert report["scratch_tombstones_removed_count"] == 1
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_incomplete_tombstone_lineage_keeps_item_and_continues_sweep(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    incomplete = _scratch_tombstone(
        dispatch, "incomplete-lineage", created_at=NOW - dt.timedelta(minutes=11),
    )
    clear = _scratch_tombstone(
        dispatch, "complete-lineage", created_at=NOW - dt.timedelta(minutes=11),
    )
    _record(
        ledger, "incomplete-lineage", ended_at=NOW - dt.timedelta(days=5),
        parent_dispatch_id="missing-parent",
    )
    _record(ledger, "complete-lineage", ended_at=NOW - dt.timedelta(days=5))
    incomplete_stage = dispatch / (
        f"{incomplete.name.rpartition('.scratch.reaping-')[0][1:]}.scratch"
    )
    incomplete_paths = {
        incomplete, dispatch / "incomplete-lineage.scratch", incomplete_stage,
    }

    def census(paths, *, eligible_for_platform_eperm=None, **_kwargs):
        assert eligible_for_platform_eperm is not None
        for path in paths:
            assert eligible_for_platform_eperm[os.path.abspath(path)] is (
                path not in incomplete_paths
            )
        return {
            os.path.abspath(path): (
                path not in incomplete_paths,
                "lsof_unknown" if path in incomplete_paths else "",
            )
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    dry_report = _run(homes, ledger, dispatch, pidfiles, delete=False)
    assert dry_report["scratch_kept_reasons"]["tombstone_lineage_incomplete"] == 1
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert incomplete.is_dir()
    assert not clear.exists()
    assert report["scratch_tombstones_removed_count"] == 1
    assert report["scratch_kept_reasons"]["tombstone_lineage_incomplete"] == 1


def test_old_format_aged_tombstones_are_censused_and_reclaimed(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    clear = _scratch_tombstone(
        dispatch, "old-format-clear", created_at=NOW - dt.timedelta(minutes=11),
        old_format=True,
    )
    held = _scratch_tombstone(
        dispatch, "old-format-held", created_at=NOW - dt.timedelta(minutes=11),
        old_format=True,
    )
    _record(ledger, "old-format-clear", ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "old-format-held", ended_at=NOW - dt.timedelta(days=5))
    census_paths = []

    def census(paths, *, eligible_for_platform_eperm=None, **_kwargs):
        census_paths.extend(paths)
        assert eligible_for_platform_eperm is not None
        return {
            os.path.abspath(path): (
                path != held, "lsof_hit" if path == held else "",
            )
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert set(census_paths) == {
        clear, dispatch / "old-format-clear.scratch",
        held, dispatch / "old-format-held.scratch",
    }
    assert not clear.exists()
    assert held.is_dir()
    assert report["scratch_tombstones_removed_count"] == 1
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_malformed_staging_tombstone_is_reported_as_unverifiable(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner = "malformed-staging-token"
    source = _scratch_dir(dispatch, owner)
    actual_inode = source.lstat().st_ino
    created_ns = int((NOW - dt.timedelta(minutes=11)).timestamp() * 1_000_000_000)
    _record(ledger, owner, ended_at=NOW - dt.timedelta(days=5))
    malformed_stage = (
        f".scratch-staging-{actual_inode + 1}-{created_ns}-123-456--{owner}.scratch"
    )
    tombstone = dispatch / (
        f".{malformed_stage}.reaping-{actual_inode}-{created_ns}-123-456"
    )
    source.rename(tombstone)

    artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert tombstone.is_dir()
    assert os.path.abspath(tombstone) in artifacts
    assert report["scratch_tombstones_found_count"] == 1
    assert report["scratch_tombstones_unverifiable_count"] == 1
    assert report["scratch_kept_reasons"]["tombstone_provenance_unverifiable"] == 1


def test_non_ascii_tombstone_inode_keeps_item_and_continues_sweep(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner = "non-ascii-tombstone-inode"
    source = _scratch_dir(dispatch, owner)
    actual_inode = source.lstat().st_ino
    created_ns = int((NOW - dt.timedelta(minutes=11)).timestamp() * 1_000_000_000)
    malformed = dispatch / (
        f"..scratch-staging-{actual_inode}-{created_ns}-123-456--{owner}.scratch"
        f".reaping-²-{created_ns}-123-456"
    )
    source.rename(malformed)
    clear = _scratch_tombstone(
        dispatch, "clear-after-non-ascii", created_at=NOW - dt.timedelta(minutes=11),
    )
    _record(ledger, owner, ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "clear-after-non-ascii", ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert malformed.is_dir()
    assert not clear.exists()
    assert report["scratch_tombstones_removed_count"] == 1
    assert report["scratch_kept_reasons"]["tombstone_unparseable:ValueError"] == 1


def test_out_of_range_tombstone_timestamp_keeps_item_and_continues_sweep(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner = "out-of-range-tombstone-time"
    source = _scratch_dir(dispatch, owner)
    actual_inode = source.lstat().st_ino
    stage_ns = int((NOW - dt.timedelta(minutes=11)).timestamp() * 1_000_000_000)
    out_of_range_ns = 10**30
    staging_name = (
        f".scratch-staging-{actual_inode}-{stage_ns}-123-456--{owner}.scratch"
    )
    malformed_time = dispatch / (
        f".{staging_name}.reaping-{actual_inode}-{out_of_range_ns}-123-456"
    )
    source.rename(malformed_time)
    clear = _scratch_tombstone(
        dispatch, "clear-after-bad-time", created_at=NOW - dt.timedelta(minutes=11),
    )
    _record(ledger, owner, ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "clear-after-bad-time", ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert malformed_time.is_dir()
    assert not clear.exists()
    assert report["scratch_tombstones_removed_count"] == 1
    assert report["scratch_kept_reasons"]["tombstone_unparseable:ValueError"] == 1


def test_deployed_scratch_without_group_contract_is_reclaimed(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "deployed-shape-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
        queue_producer_group_contract_enforced=False,
    )
    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive",
        lambda *_args, **_kwargs: pytest.fail("scratch must use local census"),
    )

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert not scratch.exists()
    assert report["deleted_count"] == 1


@pytest.mark.parametrize(
    "fields",
    [
        {"unharvested_work": True},
        {"death_cause": "unharvested_work_dirty"},
        {"reason": "worker_dead_no_terminal_marker:unharvested_work"},
    ],
)
def test_unharvested_scratch_report_is_kept(
    tmp_path: Path, monkeypatch, fields: dict[str, object],
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "unharvested-report"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5), **fields)

    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert scratch.is_dir()
    assert report["scratch_deleted_count"] == 0
    assert report["scratch_kept_reasons"]["unharvested_work"] == 1


@pytest.mark.parametrize("use_cwd", [False, True], ids=["open-file", "cwd"])
def test_scratch_keeps_open_file_or_cwd_from_local_census(
    tmp_path: Path, monkeypatch, use_cwd: bool,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "locally-used-scratch"
    scratch = _scratch_dir(
        dispatch, dispatch_id, idle=dt.timedelta(days=5),
        files={"held": b"output"},
    )
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (False, "lsof_hit") for path in paths
        },
    )

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_scratch_census_failure_keeps_candidate(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "census-failed-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (False, "lsof_error") for path in paths
        },
    )

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["lsof_error"] == 1


def test_scratch_timeout_keeps_unverified_candidate_after_reclaiming_verified_one(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first_id, slow_id = "a-verified-census", "z-slow-census"
    first = _scratch_dir(dispatch, first_id, idle=dt.timedelta(days=5))
    slow = _scratch_dir(dispatch, slow_id, idle=dt.timedelta(days=5))
    _record(ledger, first_id, ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, slow_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(reaper, "_DISPATCH_SCRATCH_DELETE_BATCH_SIZE", 1)
    census_count = 0

    def slow_second_census(paths, *, deadline=None, **_kwargs):
        nonlocal census_count
        census_count += 1
        if census_count == 1:
            return {os.path.abspath(path): (True, "") for path in paths}
        if deadline is not None:
            time.sleep(max(0, deadline - time.monotonic()) + 0.01)
        return {os.path.abspath(path): (False, "lsof_timeout") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", slow_second_census)

    report = _run(
        _homes, ledger, dispatch, _pidfiles, delete=True,
        deadline=time.monotonic() + 2.0,
    )

    assert not first.exists()
    assert slow.is_dir()
    assert report["deleted_count"] == 1
    assert report["scratch_kept_reasons"].get("lsof_timeout", 0) + report["scratch_kept_reasons"].get("sweep_deadline", 0) == 1


def test_delete_liveness_uses_timestamp_from_its_inventory(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "inventory-timestamp-owner"
    baseline = _record(ledger, dispatch_id)
    baseline_by_id = {dispatch_id: baseline}
    real_inventory = reaper._complete_record_inventory
    published = False

    def inventory_then_publish(directory, *, deadline=None, **kwargs):
        nonlocal published
        inventory = real_inventory(directory, deadline=deadline, **kwargs)
        if inventory is not None and not published:
            _record(
                ledger, "new-live-child", state="running",
                parent_dispatch_id=dispatch_id,
            )
            published = True
        return inventory

    monkeypatch.setattr(reaper, "_complete_record_inventory", inventory_then_publish)
    verified, reason, _fresh_by_id = reaper._dispatch_delete_liveness(
        {dispatch_id}, {dispatch_id}, baseline_by_id,
        ledger_dir=ledger, record_names=None, ledger_mtime_ns=None,
        identity_probe=_dead, deadline=None, check_group=False,
    )

    assert published
    assert not verified
    assert reason == "ledger_unreadable"


def test_delete_liveness_keeps_in_place_record_rewrite_during_probes(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "probe-rewrite-owner"
    baseline = _record(ledger, dispatch_id)
    sibling = _record(ledger, "probe-rewrite-sibling", engine="codex")
    sibling_path = ledger / f"{sibling['dispatch_id']}.json"
    names = {path.name for path in ledger.glob("*.json")}
    signatures = {}
    for name in names:
        info = (ledger / name).lstat()
        signatures[name] = (
            info.st_dev, info.st_ino, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns,
        )

    def rewrite_during_probe(_record):
        changed = json.loads(sibling_path.read_text(encoding="utf-8"))
        changed.update(state="running", codex_home="/retained/home")
        sibling_path.write_text(json.dumps(changed), encoding="utf-8")
        return _dead(_record)

    verified, reason, _fresh_by_id = reaper._dispatch_delete_liveness(
        {dispatch_id}, {dispatch_id}, {dispatch_id: baseline},
        ledger_dir=ledger, record_names=names, record_signatures=signatures,
        ledger_mtime_ns=ledger.stat().st_mtime_ns,
        identity_probe=rewrite_during_probe, deadline=None, check_group=False,
    )

    assert not verified
    assert reason == "eligibility_changed"


def test_delete_liveness_keeps_record_published_during_signature_scan(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "signature-scan-owner"
    baseline = _record(ledger, dispatch_id)
    _record(ledger, "signature-scan-sibling", engine="codex")
    names = {path.name for path in ledger.glob("*.json")}
    signatures = {}
    for name in names:
        info = (ledger / name).lstat()
        signatures[name] = (
            info.st_dev, info.st_ino, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns,
        )
    real_lstat = Path.lstat
    calls: dict[str, int] = {}
    published = False

    def publish_after_signature(path: Path):
        nonlocal published
        info = real_lstat(path)
        if path.parent == ledger and path.name in signatures:
            calls[path.name] = calls.get(path.name, 0) + 1
            if calls[path.name] == 2 and not published:
                _record(
                    ledger, "signature-scan-child", state="running",
                    parent_dispatch_id=dispatch_id,
                )
                published = True
        return info

    monkeypatch.setattr(Path, "lstat", publish_after_signature)
    verified, reason, _fresh_by_id = reaper._dispatch_delete_liveness(
        {dispatch_id}, {dispatch_id}, {dispatch_id: baseline},
        ledger_dir=ledger, record_names=names, record_signatures=signatures,
        ledger_mtime_ns=ledger.stat().st_mtime_ns,
        identity_probe=_dead, deadline=None, check_group=False,
    )

    assert published
    assert not verified
    assert reason == "eligibility_changed"


def test_scratch_census_timeout_still_reclaims_fully_verified_candidates(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first_id, slow_id = "a-verified-scratch", "z-slow-scratch"
    first = _scratch_dir(dispatch, first_id, idle=dt.timedelta(days=5))
    slow = _scratch_dir(dispatch, slow_id, idle=dt.timedelta(days=5))
    _record(ledger, first_id, ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, slow_id, ended_at=NOW - dt.timedelta(days=5))
    real_add = reaper._add_artifact

    def add_with_slow_candidate(artifacts, path, *args, **kwargs):
        if path == slow:
            scan_deadline = kwargs.get("deadline")
            if scan_deadline is not None:
                time.sleep(max(0, scan_deadline - time.monotonic()) + 0.01)
        return real_add(artifacts, path, *args, **kwargs)

    monkeypatch.setattr(reaper, "_add_artifact", add_with_slow_candidate)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
        deadline=time.monotonic() + 0.4,
    )

    assert first.is_dir()
    assert slow.is_dir()
    assert report["scratch_deleted_count"] == 0
    assert report["scratch_census_complete"] is False
    assert report["scratch_kept_reasons"]["scratch_census_incomplete"] == 1


@pytest.mark.parametrize("child_liveness", ["live", "unknown"])
def test_live_or_unknown_resume_child_keeps_parent_scratch_and_home(
    tmp_path: Path, monkeypatch, child_liveness: str,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    parent_id = f"chain-parent-{child_liveness}"
    home = _home(homes, parent_id)
    _record(
        ledger, parent_id, engine="codex", codex_home=str(home),
        codex_home_owner_dispatch_id=parent_id,
    )
    child_id = f"chain-child-{child_liveness}"
    _record(ledger, child_id, parent_dispatch_id=parent_id)
    scratch = _scratch_dir(dispatch, parent_id, idle=dt.timedelta(days=5))
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])

    def probe(record):
        if record["dispatch_id"] == child_id:
            return (True, "live") if child_liveness == "live" else (False, "identity_indeterminate")
        return _dead(record)

    _artifacts, scratch_report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=probe, delete=True,
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _inventory_mtime_ns = inventory
    home_report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
        records_complete=True, now=NOW, identity_probe=probe,
        delete=True,
    )

    assert scratch.is_dir()
    assert home.is_dir(), report["codex_home_maintenance"]
    assert scratch_report["scratch_deleted_count"] == 0
    assert home_report["deleted_count"] == 0


def test_scratch_recheck_keeps_pid_reused_after_initial_census(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "pid-reused-after-census"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    record = _record(
        ledger, dispatch_id,
        ended_at=NOW - dt.timedelta(days=5),
        worker_identity={"pid": 12345, "start_token": "old-generation"},
    )
    record_path = ledger / f"{dispatch_id}.json"
    record_path.write_text(json.dumps(record), encoding="utf-8")
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])
    changed = False

    original_tree_safe = reaper._directory_tree_safe

    def change_during_tree_walk(directory_fd, **kwargs):
        nonlocal changed
        result = original_tree_safe(directory_fd, **kwargs)
        if not changed:
            updated = json.loads(record_path.read_text(encoding="utf-8"))
            updated["worker_identity"] = {
                "pid": 12345, "start_token": "reused-generation",
            }
            record_path.write_text(json.dumps(updated), encoding="utf-8")
            changed = True
        return result

    monkeypatch.setattr(reaper, "_directory_tree_safe", change_during_tree_walk)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True,
    )

    assert changed
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["eligibility_changed"] == 1


def test_scratch_does_not_gate_on_process_group_contract(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "group-started-before-delete"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    group_checks = 0

    def group_state(_record, **_kwargs):
        nonlocal group_checks
        group_checks += 1
        return True

    monkeypatch.setattr(reaper, "_scratch_process_group_alive", group_state)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])

    report = _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert group_checks == 0
    assert not scratch.exists()
    assert report["deleted_count"] == 1


def test_tail_recheck_keeps_changed_launch_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "tail-launch-changed"
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10),
        worker_identity={"pid": 999_999_991, "start_token": "old-launch"},
    )
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"retained output")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    record_path = ledger / f"{dispatch_id}.json"
    changed = False

    def change_identity_during_pin_read(*_args, **_kwargs):
        nonlocal changed
        if not changed:
            updated = json.loads(record_path.read_text(encoding="utf-8"))
            updated["worker_identity"] = {
                "pid": 999_999_991, "start_token": "reused-pid",
            }
            record_path.write_text(json.dumps(updated), encoding="utf-8")
            changed = True
        return set(), [], set()

    monkeypatch.setattr(
        reaper, "_dispatch_gc_pins", change_identity_during_pin_read,
    )

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True, tail_days=3,
    )

    assert changed
    assert tail.is_file()
    assert report["dispatch_gc"]["classes"]["skipped_unknown"]["count"] == 1
    assert report["kept_reasons"]["eligibility_changed"] == 1


def test_missing_group_contract_uses_census_for_codex_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive", _REAL_SCRATCH_PROCESS_GROUP_ALIVE,
    )
    monkeypatch.setattr(
        goalflight_dispatch, "_resume_lock_path_info",
        lambda *_args: (None, False),
    )
    live = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        assert os.getpgid(live.pid) == live.pid
        dispatch_id = "legacy-group-contract"
        home = _home(homes, dispatch_id)
        _record(
            ledger, dispatch_id, engine="codex", codex_home=str(home),
            codex_home_owner_dispatch_id=dispatch_id,
            ended_at=NOW - dt.timedelta(days=8),
            worker_pid=123456789, worker_identity={
                "pid": 123456789, "start_token": "previous-worker",
            },
            worker_pgid=live.pid,
        )
        scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
        tail = dispatch / f"{dispatch_id}.tail"
        tail.write_bytes(b"tail")
        os.utime(tail, ((NOW - dt.timedelta(days=8)).timestamp(),) * 2)
        legacy = reaper._legacy_claude_scratch_dir() / dispatch_id
        legacy.mkdir()
        (legacy / "marker").write_text("legacy", encoding="utf-8")
        _set_tree_mtime(legacy, (NOW - dt.timedelta(days=5)).timestamp())

        def held_home_census(paths, **_kwargs):
            result = {os.path.abspath(path): (True, "") for path in paths}
            for path in paths:
                if Path(path).name.startswith(f".reaping-{dispatch_id}-"):
                    result[os.path.abspath(path)] = (False, "lsof_hit")
            return result, ""

        monkeypatch.setattr(reaper, "_final_home_process_snapshot", held_home_census)

        report = reaper._run_dispatch_retention(
            homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
            pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
            delete=True, dispatch_gc_apply=True, include_housekeeping=True,
        )

        assert not scratch.exists()
        assert tail.is_file()
        assert home.is_dir()
        assert legacy.is_dir()
        assert report["deleted_count"] == 1
        assert report["codex_home_maintenance"]["deleted_count"] == 0
        assert report["codex_home_maintenance"]["kept_reasons"]["open_file"] == 1
        # Legacy scratch no longer takes a delete decision from process-group state.
        assert report["legacy_deleted_count"] == 0
    finally:
        live.terminate()
        live.wait(timeout=10)


def test_process_group_check_ignores_reused_pgid_without_dispatcher_contract(
    monkeypatch,
) -> None:
    record = {
        "dispatch_id": "reused-group",
        "worker_pid": 456,
        "worker_pgid": 456,
        "worker_identity": {"pid": 456, "start_token": "old-generation"},
    }
    monkeypatch.setattr(
        goalflight_dispatch, "_queue_claim_identity_status",
        lambda _pid, _identity: ("dead", "pid_reused_start_token"),
    )
    monkeypatch.setattr(
        goalflight_dispatch, "_producer_set_contract_enumerable",
        lambda _record: False,
    )
    monkeypatch.setattr(
        os, "killpg",
        lambda *_args: pytest.fail("bare reused PGID must not be probed as ownership"),
    )
    assert reaper._scratch_process_group_alive(record) is None


def test_process_group_check_keeps_an_identity_matched_worker_live(monkeypatch) -> None:
    record = {
        "dispatch_id": "live-group",
        "worker_pid": 456,
        "worker_pgid": 456,
        "worker_identity": {"pid": 456, "start_token": "old-generation"},
        "worker_group_leader_identity": {"pid": 456, "start_token": "old-generation"},
        "queue_launch_token": "launch-token",
        "producer_group_contract": True,
        "producer_group_contract_enforced": True,
    }
    monkeypatch.setattr(
        goalflight_dispatch, "_queue_claim_identity_status",
        lambda _pid, _identity: ("live", "live"),
    )
    monkeypatch.setattr(
        goalflight_dispatch, "_producer_set_contract_enumerable",
        lambda _record: True,
    )
    assert reaper._scratch_process_group_alive(record) is True


def test_reused_group_contract_is_unknown_not_live(monkeypatch) -> None:
    record = {
        "dispatch_id": "reused-contracted-group",
        "worker_pid": 456,
        "worker_pgid": 456,
        "worker_identity": {"pid": 456, "start_token": "old-generation"},
        "worker_group_leader_identity": {"pid": 456, "start_token": "old-generation"},
        "queue_launch_token": "launch-token",
        "producer_group_contract": True,
        "producer_group_contract_enforced": True,
    }
    monkeypatch.setattr(
        goalflight_dispatch, "_queue_claim_identity_status",
        lambda _pid, _identity: ("dead", "pid_reused_start_token"),
    )
    monkeypatch.setattr(
        goalflight_dispatch, "_producer_set_contract_enumerable",
        lambda _record: True,
    )
    monkeypatch.setattr(
        goalflight_dispatch, "enumerate_token_producers",
        lambda _entry, process_snapshot=None: goalflight_dispatch.ProducerSetResult(
            goalflight_dispatch.ProducerSetState.LIVE,
            reason="group_contains_processes",
        ),
    )

    assert reaper._scratch_process_group_alive(record) is None


def test_dispatch_artifact_retention_keeps_old_resumable_and_salvage_scratch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id, state in (
        ("quota-walled", "quota_exhausted"),
        ("blocked-worker", "blocked"),
        ("salvage-worker", "salvage_needed"),
    ):
        _record(ledger, dispatch_id, state=state, ended_at=NOW - dt.timedelta(days=10))
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))

    resume_checks = []

    def resumable(dispatch_id, **_kwargs):
        resume_checks.append(dispatch_id)
        return {"dispatch_id": dispatch_id}

    monkeypatch.setattr(goalflight_dispatch, "_validate_resume_source", resumable)
    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["would_remove"]["count"] == 0
    assert report["dispatch_gc"]["classes"]["skipped_unknown"]["count"] == 3
    assert resume_checks == []
    assert all((dispatch / f"{dispatch_id}.scratch").is_dir() for dispatch_id in (
        "quota-walled", "blocked-worker", "salvage-worker",
    ))


def test_old_terminal_scratch_apply_removes_only_scratch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "resumable-old", ended_at=NOW - dt.timedelta(days=5))
    scratch = _scratch_dir(
        dispatch, "resumable-old", idle=dt.timedelta(days=5),
        files={"marker": b"scratch"},
    )
    tail = dispatch / "resumable-old.tail"
    tail.write_bytes(b"must retain tail")

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True, dispatch_gc_apply=True,
    )

    assert not scratch.exists()
    assert tail.read_bytes() == b"must retain tail"
    assert report["deleted_count"] == 1
    assert report["dispatch_gc"]["removed_count"] == 0
    assert report["dispatch_gc"]["compressed_count"] == 0


def test_resumability_uses_sweep_snapshot_without_reading_ledger_again(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    record = _record(
        ledger,
        "snapshot-resume-check",
        ended_at=NOW - dt.timedelta(days=5),
        engine="grok",
        engine_session_id="00000000-0000-4000-8000-000000000033",
    )
    (dispatch / "snapshot-resume-check.tail").write_bytes(b"tail")

    reads = {"find": 0, "scan": 0}
    original_find = goalflight_dispatch._find_dispatch_record
    original_read_records = reaper.goalflight_ledger.read_records

    def count_find(dispatch_id: str):
        reads["find"] += 1
        return original_find(dispatch_id)

    def count_read_records():
        reads["scan"] += 1
        return original_read_records()

    monkeypatch.setattr(goalflight_dispatch, "_find_dispatch_record", count_find)
    monkeypatch.setattr(reaper.goalflight_ledger, "read_records", count_read_records)

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["skipped_resumable"]["count"] == 1
    assert reads == {"find": 0, "scan": 0}
    assert record["dispatch_id"] == "snapshot-resume-check"


def test_identity_snapshot_timeout_does_not_fall_back_to_unbounded_probe(
    monkeypatch,
) -> None:
    record = {"dispatch_id": "timed-out-identity", "worker_pid": 12345}
    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_snapshot", lambda *_args, **_kwargs: {},
    )

    def unexpected_probe(*_args, **_kwargs):
        raise AssertionError("timed snapshot used the unbounded identity probe")

    monkeypatch.setattr(reaper.goalflight_ledger, "identity_matches", unexpected_probe)
    probe = reaper._identity_snapshot_probe(
        [record], unexpected_probe, deadline=time.monotonic() + 1,
    )

    assert probe(record) == (False, "identity_indeterminate")


def test_dispatch_artifact_retention_uses_registered_git_keep_refs_and_lineage(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    subprocess.run(["git", "init", "-q", str(project)], check=True)
    subprocess.run(["git", "-C", str(project), "config", "user.name", "Test"], check=True)
    subprocess.run(["git", "-C", str(project), "config", "user.email", "test@example.com"], check=True)
    (project / "tracked.txt").write_text("first\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(project), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(project), "commit", "-qm", "first"], check=True)
    pinned_head = subprocess.run(
        ["git", "-C", str(project), "rev-parse", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    (project / "tracked.txt").write_text("second\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(project), "add", "tracked.txt"], check=True)
    subprocess.run(["git", "-C", str(project), "commit", "-qm", "second"], check=True)
    field_head = subprocess.run(
        ["git", "-C", str(project), "rev-parse", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    subprocess.run(
        ["git", "-C", str(project), "update-ref", "refs/keep/recorded-field", field_head],
        check=True,
    )

    registered = tmp_path / "registered-project"
    subprocess.run(["git", "clone", "-q", str(project), str(registered)], check=True)
    subprocess.run(
        ["git", "-C", str(registered), "update-ref", "refs/keep/registered-head", pinned_head],
        check=True,
    )
    import goalflight_task

    monkeypatch.setattr(
        goalflight_task, "read_project_registry",
        lambda: [{"project_root": str(registered)}],
    )

    _record(
        ledger, "lineage-parent", ended_at=NOW - dt.timedelta(days=10),
        project_root=str(project),
    )
    _record(
        ledger, "head-pinned-child", ended_at=NOW - dt.timedelta(days=10),
        project_root=str(registered), worktree_head=pinned_head,
        parent_dispatch_id="lineage-parent",
    )
    _record(
        ledger, "recorded-ref-pinned", ended_at=NOW - dt.timedelta(days=10),
        project_root=str(project), worktree_keep_ref="refs/keep/recorded-field",
    )
    (dispatch / "lineage-parent.scratch").mkdir()
    (dispatch / "head-pinned-child.tail").write_bytes(b"child tail")
    (dispatch / "recorded-ref-pinned.scratch").mkdir()

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["skipped_pinned"]["count"] == 1


def test_dispatch_artifact_retention_treats_unreadable_git_as_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_dispatch_gc_is_resumable", lambda *_args, **_kwargs: False)
    not_a_repo = tmp_path / "not-a-repo"
    not_a_repo.mkdir()
    _record(
        ledger, "git-unknown", ended_at=NOW - dt.timedelta(days=10),
        project_root=str(not_a_repo), worktree_head="a" * 40,
    )
    (dispatch / "git-unknown.tail").write_bytes(b"tail")

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["skipped_unknown"]["count"] == 1
    assert report["dispatch_gc"]["errors"]


def test_canonical_repo_stat_failure_only_marks_its_records_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    unreadable = tmp_path / "unreadable-repo"
    readable = tmp_path / "readable-repo"
    subprocess.run(["git", "init", "--quiet", str(unreadable)], check=True)
    subprocess.run(["git", "init", "--quiet", str(readable)], check=True)
    import goalflight_task

    monkeypatch.setattr(
        goalflight_task,
        "read_project_registry",
        lambda: [{"project_root": str(unreadable)}, {"project_root": str(readable)}],
    )
    real_stat = Path.stat

    def unreadable_stat(path: Path, *args, **kwargs):
        if path.name == unreadable.name:
            raise PermissionError("repo stat denied")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", unreadable_stat)
    record = {
        "dispatch_id": "keep-ref-in-unreadable-repo",
        "project_root": str(unreadable),
        "worktree_keep_ref": "refs/keep/protected",
    }

    pins, errors, unknown_dispatch_ids = reaper._dispatch_gc_pins(dispatch, [record])

    assert pins == set()
    assert unknown_dispatch_ids == {"keep-ref-in-unreadable-repo"}
    assert any(str(unreadable) in error and "stat failed" in error for error in errors)


def test_dead_project_root_does_not_block_healthy_root_retention(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_dispatch_gc_is_resumable", lambda *_args, **_kwargs: False)
    healthy_root = tmp_path / "healthy-project"
    subprocess.run(["git", "init", "--quiet", str(healthy_root)], check=True)
    dead_root = tmp_path / "removed-project"
    for dispatch_id, fields in (
        ("dead-root-record", {"project_root": str(dead_root)}),
        ("healthy-root-record", {"project_root": str(healthy_root)}),
        ("missing-root-record", {"project_root": None}),
    ):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10), **fields)
        (dispatch / f"{dispatch_id}.tail").write_bytes(b"tail")

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)
    classes = report["dispatch_gc"]["classes"]

    assert classes["would_compress"]["count"] == 1
    assert classes["skipped_unknown"]["count"] == 2


def test_incomplete_pinned_lineage_does_not_block_unrelated_records(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(
        ledger, "incomplete-pinned-record",
        ended_at=NOW - dt.timedelta(days=10), parent_dispatch_id="missing-parent",
    )
    _record(ledger, "independent-record", ended_at=NOW - dt.timedelta(days=10))
    (dispatch / ".dispatch-gc-pins").write_text(
        "incomplete-pinned-record\n", encoding="utf-8",
    )
    # The private roots preserve the intended incomplete-lineage versus
    # unrelated-candidate comparison under the uid-scoped census rule.
    _scratch_dir(dispatch, "incomplete-pinned-record", idle=dt.timedelta(days=10))
    _scratch_dir(dispatch, "independent-record", idle=dt.timedelta(days=10))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)
    classes = report["dispatch_gc"]["classes"]

    assert classes["would_remove"]["count"] == 1
    assert classes["skipped_unknown"]["count"] == 1
    assert (dispatch / "incomplete-pinned-record.scratch").is_dir()
    assert (dispatch / "independent-record.scratch").is_dir()
    assert any("pinned dispatch lineage is incomplete" in error
               for error in report["dispatch_gc"]["errors"])


@pytest.mark.parametrize("with_errors", [False, True])
def test_b1709_apply_reports_item_errors_and_compresses_healthy_tail(
    tmp_path: Path, monkeypatch, capsys, with_errors: bool,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "healthy")  # Two days old, with a newly written tail.
    healthy = dispatch / "healthy.tail"
    healthy.write_bytes(b"healthy output")
    bad_tails = []
    if with_errors:
        unrelated_repo = tmp_path / "unrelated-repo"
        _record(ledger, "historical", project_root=str(unrelated_repo))
        slow_repo = tmp_path / "slow-repo"
        subprocess.run(["git", "init", "--quiet", str(slow_repo)], check=True)
        subprocess.run(["git", "init", "--quiet", str(unrelated_repo)], check=True)
        for dispatch_id, fields in (
            ("incomplete", {"parent_dispatch_id": "missing-parent"}),
            ("missing-root", {"project_root": str(tmp_path / "removed-project")}),
            ("slow-refs", {"project_root": str(slow_repo)}),
        ):
            _record(ledger, dispatch_id, **fields)
            tail = dispatch / f"{dispatch_id}.tail"
            tail.write_bytes(b"keep this output")
            bad_tails.append(tail)
        real_run = reaper.goalflight_subprocess.run_with_deadline
        slow_probes = []

        def time_out_keep_refs(command, **kwargs):
            assert str(unrelated_repo) not in command
            if str(slow_repo) in command and "for-each-ref" in command:
                slow_probes.append(command)
                raise subprocess.TimeoutExpired(command, 30)
            return real_run(command, **kwargs)

        monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", time_out_keep_refs)

    def run_fixture_sweep(*, dispatch_gc_apply, scratch_days, tail_days, **_kwargs):
        report = _run(
            homes, ledger, dispatch, pidfiles, dispatch_gc_apply=dispatch_gc_apply,
            scratch_days=scratch_days, tail_days=tail_days,
        )
        return {
            "ran": True, "artifacts": report, "cleanup_errors": [],
            "trace_buckets": 0, "snapshots": 0, "worktree_gc": 0,
            "worktree_gc_removals": [], "read_only_pools": 0,
            "copy_on_write": {"seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0},
        }

    monkeypatch.setattr(reaper, "run_retention_sweep", run_fixture_sweep)

    assert reaper.main(["--apply", "--json"]) == int(with_errors)
    output = capsys.readouterr()
    report = json.loads(output.out)["dispatch_gc"]
    assert report["tail_days"] == 1
    assert report["compressed_count"] == 1
    assert not healthy.exists()
    assert gzip.decompress(healthy.with_suffix(".tail.gz").read_bytes()) == b"healthy output"
    assert all(tail.read_bytes() == b"keep this output" for tail in bad_tails)
    if with_errors:
        assert len(slow_probes) == 1
        assert report["classes"]["skipped_unknown"]["count"] == 3
        summary = next(
            line.removeprefix("retention errors by reason: ")
            for line in output.err.splitlines()
            if line.startswith("retention errors by reason: ")
        )
        assert json.loads(summary) == {
            "keep_refs_unreadable": 1, "missing_lineage": 1, "project_root_missing": 1,
        }
    else:
        assert "retention errors by reason" not in output.err


def test_dispatch_artifact_retention_checks_process_groups_for_tail_scratch_and_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id in ("group-tail", "group-scratch"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    (dispatch / "group-tail.tail").write_bytes(b"tail")
    _scratch_dir(dispatch, "group-scratch", idle=dt.timedelta(days=5))
    group_home = _home(homes, "group-home")
    _record(
        ledger, "group-home", ended_at=NOW - dt.timedelta(days=10),
        worker_pgid=4242,
        worker_identity={"pid": 4242, "start_token": "test-group"},
    )
    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive",
        lambda record, **_kwargs: record["dispatch_id"].startswith("group-"),
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["skipped_live"]["count"] == 1
    live_reason = report["dispatch_gc"]["skipped_live_by_reason"]["worker_process_group_alive"]
    assert live_reason["count"] == 1
    assert live_reason["example_dispatch_ids"] == ["group-tail"]
    assert report["kept_reasons"]["worker_process_group_alive"] == 1
    assert report["dispatch_gc"]["classes"]["would_remove"]["count"] == 1
    assert report["dispatch_gc"]["classes"]["would_compress"]["count"] == 0


@pytest.mark.parametrize(
    "kind", ["rollout", "grok_session", "pidfile", "prompt", "log"],
)
def test_recorded_artifact_delete_requires_final_process_group_gate(
    tmp_path: Path, monkeypatch, kind: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = f"group-gated-{kind}"
    identity = {"pid": 4242, "start_token": "exited-worker"}
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=2),
        worker_pid=4242, worker_identity=identity, worker_pgid=4242,
        worker_group_leader_identity=identity,
        queue_producer_group_contract_enforced=False,
    )
    if kind == "grok_session":
        path = dispatch / f"{dispatch_id}.session"
        path.mkdir()
        (path / "data").write_bytes(b"session")
    elif kind == "pidfile":
        path = pidfiles / f"{dispatch_id}.bashtail.test.jsonl"
        path.write_bytes(b"pidfile")
    else:
        path = dispatch / f"{dispatch_id}.{kind}"
        path.write_bytes(b"artifact")
    key = os.path.abspath(path)
    item = {
        "path": path, "kind": kind, "refs": {dispatch_id},
        "bytes": reaper.allocated_tree_bytes(path), "deletable": True,
        "budgeted": True,
    }
    def complete_artifact_scan(*_args, scan_status=None, **_kwargs):
        if scan_status is not None:
            scan_status["complete"] = True
        return {key: item}, {dispatch_id: (None, False)}

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", complete_artifact_scan)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert path.exists()
    assert report["kept_reasons"]["process_group_liveness_indeterminate"] == 1


def test_interrupted_tail_compression_recovers_published_archive(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "interrupted-tail", ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / "interrupted-tail.tail"
    tail.write_bytes(b"retained output before interruption")
    archive = Path(str(tail) + ".gz")
    real_replace = os.replace

    class SimulatedCrash(BaseException):
        pass

    def publish_then_crash(source, destination, **kwargs):
        result = real_replace(source, destination, **kwargs)
        if source == f"{tail.name}.gz.tmp" and destination == f"{tail.name}.gz":
            raise SimulatedCrash("interrupted after archive publication")
        return result

    monkeypatch.setattr(reaper.os, "replace", publish_then_crash)
    with pytest.raises(SimulatedCrash, match="after archive publication"):
        reaper._compress_dispatch_tail(tail, dispatch)

    monkeypatch.setattr(reaper.os, "replace", real_replace)
    assert tail.is_file()
    assert gzip.decompress(archive.read_bytes()) == tail.read_bytes()

    report = _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True, tail_days=0,
    )

    assert not tail.exists()
    assert gzip.decompress(archive.read_bytes()) == b"retained output before interruption"
    assert report["dispatch_gc"]["compressed_count"] == 1


@pytest.mark.parametrize("fail_at", ["archive", "directory"])
def test_tail_recovery_syncs_archive_and_directory_before_unlink(
    tmp_path: Path, monkeypatch, fail_at: str,
) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    tail = dispatch / "recovery-durability.tail"
    payload = b"durable recovery output"
    tail.write_bytes(payload)
    archive = Path(f"{tail}.gz")
    archive.write_bytes(gzip.compress(payload))
    archive_inode = archive.stat().st_ino
    real_fsync = os.fsync
    events = []

    def fail_before_unlink(fd: int) -> None:
        info = os.fstat(fd)
        if info.st_ino == archive_inode:
            events.append("archive")
            if fail_at == "archive":
                raise OSError("archive fsync failed")
        elif stat.S_ISDIR(info.st_mode):
            events.append("directory")
            if fail_at == "directory":
                raise OSError("directory fsync failed")
        real_fsync(fd)

    monkeypatch.setattr(reaper.os, "fsync", fail_before_unlink)
    with pytest.raises(OSError, match="fsync failed"):
        reaper._compress_dispatch_tail(tail, dispatch)

    expected_events = ["archive"]
    if fail_at == "directory":
        expected_events.append("directory")
    assert events == expected_events
    assert tail.read_bytes() == payload
    assert gzip.decompress(archive.read_bytes()) == payload


@pytest.mark.parametrize("archive_kind", ["zero", "memberless", "bad_crc"])
def test_tail_recovery_rejects_incomplete_or_invalid_gzip_members(
    tmp_path: Path, archive_kind: str,
) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    tail = dispatch / "invalid-recovery.tail"
    payload = (
        b"" if archive_kind == "zero"
        else b"source bytes survive invalid archive"
    )
    tail.write_bytes(payload)
    archive = Path(f"{tail}.gz")
    if archive_kind == "zero":
        archive.write_bytes(b"")
    elif archive_kind == "memberless":
        archive.write_bytes(b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03")
    else:
        corrupted = bytearray(gzip.compress(payload))
        corrupted[-8] ^= 1
        archive.write_bytes(corrupted)

    with pytest.raises(OSError):
        reaper._compress_dispatch_tail(tail, dispatch)

    assert tail.is_file()
    assert tail.read_bytes() == payload
    assert archive.is_file()


@pytest.mark.parametrize("archive_kind", ["fifo", "symlink"])
def test_tail_recovery_reports_nonregular_archive_without_opening_it(
    tmp_path: Path, monkeypatch, archive_kind: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "nonregular-archive", ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / "nonregular-archive.tail"
    tail.write_bytes(b"keep this output")
    archive = Path(f"{tail}.gz")
    if archive_kind == "fifo":
        os.mkfifo(archive)
    else:
        target = dispatch / "archive-target"
        target.write_bytes(gzip.compress(b"keep this output"))
        archive.symlink_to(target)
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda *_args, **_kwargs: False,
    )

    report = _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True, tail_days=0,
    )

    assert tail.read_bytes() == b"keep this output"
    assert any(
        "published tail archive is not a regular file" in error
        for error in report["dispatch_gc"]["errors"]
    )


def test_recorded_tail_archive_log_waits_for_pair_reconciliation(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "recorded-tail-archive"
    tail = dispatch / f"{dispatch_id}.tail"
    payload = bytes(range(256)) * 16
    tail.write_bytes(payload)
    archive = Path(f"{tail}.gz")
    archive.write_bytes(gzip.compress(payload, compresslevel=0))
    assert reaper.allocated_tree_bytes(archive) > reaper.allocated_tree_bytes(tail)
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10),
        stderr_path=str(archive),
    )
    assert reaper._tail_compression_pair_pending(tail)
    assert reaper._tail_compression_pair_pending(archive)
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda *_args, **_kwargs: False,
    )
    archive_at_recovery = []
    real_compress = reaper._compress_dispatch_tail

    def observe_archive(path, *args, **kwargs):
        archive_at_recovery.append(archive.is_file())
        return real_compress(path, *args, **kwargs)

    monkeypatch.setattr(reaper, "_compress_dispatch_tail", observe_archive)
    report = _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True, tail_days=0,
    )

    assert archive_at_recovery == [True]
    assert not tail.exists()
    assert gzip.decompress(archive.read_bytes()) == payload
    assert report["kept_reasons"]["unreconciled_tail_compression_pair"] == 1


def test_tail_append_after_archive_publish_keeps_original_and_removes_archive(
    tmp_path: Path, monkeypatch,
) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    tail = dispatch / "race.tail"
    tail.write_bytes(b"initial")
    original_replace = os.replace

    def append_after_publish(*args, **kwargs):
        result = original_replace(*args, **kwargs)
        with tail.open("ab") as source:
            source.write(b"late append")
        return result

    monkeypatch.setattr(os, "replace", append_after_publish)
    with pytest.raises(OSError, match="tail changed before source unlink"):
        reaper._compress_dispatch_tail(tail, dispatch)

    assert tail.read_bytes() == b"initiallate append"
    assert not Path(str(tail) + ".gz").exists()
    assert not Path(str(tail) + ".gz.tmp").exists()


def test_tail_fsync_failure_after_source_unlink_keeps_published_archive(
    tmp_path: Path, monkeypatch,
) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    tail = dispatch / "fsync-failure.tail"
    tail.write_bytes(b"retained output")
    real_fsync = os.fsync
    real_unlink = os.unlink
    source_unlinked = False

    def record_source_unlink(path, *args, **kwargs):
        nonlocal source_unlinked
        result = real_unlink(path, *args, **kwargs)
        if path == tail.name:
            source_unlinked = True
        return result

    def fail_final_directory_fsync(fd: int) -> None:
        if source_unlinked and stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("final directory fsync failed")
        real_fsync(fd)

    monkeypatch.setattr(reaper.os, "unlink", record_source_unlink)
    monkeypatch.setattr(reaper.os, "fsync", fail_final_directory_fsync)
    with pytest.raises(OSError, match="final directory fsync failed"):
        reaper._compress_dispatch_tail(tail, dispatch)

    archive = Path(str(tail) + ".gz")
    assert not tail.exists()
    assert gzip.decompress(archive.read_bytes()) == b"retained output"
    assert not Path(str(tail) + ".gz.tmp").exists()


def test_tail_compression_skips_when_producer_flock_is_held(tmp_path: Path) -> None:
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    tail = dispatch / "locked.tail"
    tail.write_bytes(b"producer output")
    with tail.open("ab") as producer:
        fcntl.flock(producer.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with pytest.raises(OSError, match="tail_locked"):
                reaper._compress_dispatch_tail(tail, dispatch)
        finally:
            fcntl.flock(producer.fileno(), fcntl.LOCK_UN)

    assert tail.read_bytes() == b"producer output"
    assert not Path(str(tail) + ".gz").exists()


def test_tail_flock_busy_is_reported_as_live_and_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda _record, _cache, **_kwargs: False,
    )
    _record(ledger, "locked-tail", ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / "locked-tail.tail"
    tail.write_bytes(b"still being produced")

    with tail.open("ab") as producer:
        fcntl.flock(producer.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            report = _run(
                homes, ledger, dispatch, pidfiles,
                delete=True, dispatch_gc_apply=True,
            )
        finally:
            fcntl.flock(producer.fileno(), fcntl.LOCK_UN)

    assert tail.read_bytes() == b"still being produced"
    assert report["dispatch_gc"]["classes"]["skipped_live"]["count"] == 1
    assert report["kept_reasons"]["tail_locked"] == 1


def test_dispatch_artifact_retention_reports_mtime_fallback_only_without_ended_at(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "legacy-worker", ended_at=None)
    scratch = dispatch / "legacy-worker.scratch"
    scratch.mkdir()
    (scratch / "marker").write_bytes(b"old scratch content")
    old = (NOW - dt.timedelta(days=5)).timestamp()
    os.utime(scratch / "marker", (old, old))
    os.utime(scratch, (old, old))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert report["dispatch_gc"]["classes"]["would_remove"]["count"] == 1
    assert report["dispatch_gc"]["mtime_fallback_count"] == 1


def test_terminal_scratch_with_missing_ended_at_is_queued_by_tree_mtime(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "tree-mtime-apply", ended_at=None)
    scratch = dispatch / "tree-mtime-apply.scratch"
    scratch.mkdir(mode=0o700)
    (scratch / "old-output").write_text("old", encoding="utf-8")
    old = (NOW - dt.timedelta(days=5)).timestamp()
    os.utime(scratch / "old-output", (old, old))
    os.utime(scratch, (old, old))

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True,
    )

    assert not scratch.exists()
    assert report["scratch_deleted_count"] == 1
    assert report["dispatch_gc"]["mtime_fallback_count"] == 1


def test_resumable_scratch_with_missing_ended_at_is_kept_as_unknown_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "legacy-resumable", state="salvage_needed", ended_at=None)
    scratch = dispatch / "legacy-resumable.scratch"
    scratch.mkdir()
    nested_file = scratch / "output.log"
    nested_file.write_text("initial", encoding="utf-8")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(scratch, (old, old))
    nested_file.write_text("recent update", encoding="utf-8")
    assert scratch.stat().st_mtime < (NOW - dt.timedelta(days=3)).timestamp()

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert scratch.is_dir()
    assert report["dispatch_gc"]["classes"]["skipped_unknown"]["count"] == 1
    assert report["dispatch_gc"]["mtime_fallback_count"] == 0


def test_dispatch_scratch_deletes_internal_symlinks_without_following_them(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "root-link", ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, "nested-link", ended_at=NOW - dt.timedelta(days=10))
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = tmp_path / "outside-file"
    original_contents = {"keep": b"keep\x00contents", "nested/data": b"nested bytes"}
    (outside / "keep").write_bytes(original_contents["keep"])
    (outside / "nested").mkdir()
    (outside / "nested/data").write_bytes(original_contents["nested/data"])
    outside_file.write_bytes(b"outside file bytes")
    original_file = outside_file.read_bytes()
    (dispatch / "root-link.scratch").symlink_to(outside, target_is_directory=True)
    nested = dispatch / "nested-link.scratch"
    nested.mkdir()
    nested.chmod(0o700)
    (nested / "outside-directory").symlink_to(outside, target_is_directory=True)
    (nested / "outside-file").symlink_to(outside_file)
    (nested / "dangling").symlink_to(tmp_path / "missing-target")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    for link in (nested / "outside-directory", nested / "outside-file", nested / "dangling"):
        os.utime(link, (old, old), follow_symlinks=False)
    os.utime(nested, (old, old))

    dry_run = _run(homes, ledger, dispatch, pidfiles, delete=False, dispatch_gc_apply=False)
    assert dry_run["scratch_eligible_count"] == 1
    assert dry_run["scratch_would_delete_count"] == 1
    assert nested.is_dir()
    assert (outside / "keep").read_bytes() == original_contents["keep"]
    assert (outside / "nested/data").read_bytes() == original_contents["nested/data"]
    assert outside_file.read_bytes() == original_file

    applied = _run(homes, ledger, dispatch, pidfiles, delete=True, dispatch_gc_apply=True)
    assert applied["deleted_count"] == 1
    assert not nested.exists()
    assert (outside / "keep").read_bytes() == original_contents["keep"]
    assert (outside / "nested/data").read_bytes() == original_contents["nested/data"]
    assert outside_file.read_bytes() == original_file


def test_dispatch_scratch_root_symlink_is_refused(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "root-link", ended_at=NOW - dt.timedelta(days=10))
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "keep"
    marker.write_bytes(b"target survives")
    (dispatch / "root-link.scratch").symlink_to(outside, target_is_directory=True)

    dry_run = _run(homes, ledger, dispatch, pidfiles, delete=False, dispatch_gc_apply=False)
    assert dry_run["scratch_deleted_count"] == 0

    applied = _run(homes, ledger, dispatch, pidfiles, delete=True, dispatch_gc_apply=True)
    assert applied["scratch_deleted_count"] == 0
    assert (dispatch / "root-link.scratch").is_symlink()
    assert marker.read_bytes() == b"target survives"


def test_scratch_removal_rejects_dispatch_root_swap_after_safety_check(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "ancestor-race", ended_at=NOW - dt.timedelta(days=10))
    scratch = dispatch / "ancestor-race.scratch"
    scratch.mkdir()
    (scratch / "marker").write_text("inside", encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    escaped = outside / scratch.name
    escaped.mkdir()
    (escaped / "marker").write_text("outside", encoding="utf-8")
    original_safe = reaper._directory_tree_safe
    checks = 0

    def swap_after_final_check(directory_fd, **kwargs):
        nonlocal checks
        result = original_safe(directory_fd, **kwargs)
        if result[0]:
            checks += 1
            if checks == 1:
                saved = dispatch.with_name(dispatch.name + ".saved")
                dispatch.rename(saved)
                dispatch.symlink_to(outside, target_is_directory=True)
        return result

    monkeypatch.setattr(reaper, "_directory_tree_safe", swap_after_final_check)
    _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True,
    )

    assert checks >= 1
    saved = dispatch.with_name(dispatch.name + ".saved")
    assert (saved / scratch.name / "marker").read_text(encoding="utf-8") == "inside"
    assert (escaped / "marker").read_text(encoding="utf-8") == "outside"


def test_compressed_dispatch_tail_readers_degrade_explicitly(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    tail = dispatch / "compressed-worker.tail"
    compressed = Path(str(tail) + ".gz")
    with gzip.open(compressed, "wb") as stream:
        stream.write(b"final response\n!COMPLETE: compressed-worker - done\n")
    _record(ledger, "compressed-worker", stdout_path=str(tail), worker_still_alive=False)

    assert goalflight_dispatch.main(["final", "compressed-worker"]) != 0
    assert "gzip-compressed" in capsys.readouterr().err
    assert goalflight_status._tail_path_from_record(
        {"stdout_path": str(tail)},
    ) == compressed
    assert goalflight_status._wait_tail_activity_counts(str(compressed))["compressed"] is True
    watch = subprocess.run(
        [
            "bash", str(ROOT / "scripts/watch-dispatch-tail.sh"),
            "--pid", "1", "--tail", str(compressed),
            "--controller-pid", "1", "--agent", "codex", "--session-id", "test",
        ],
        cwd=ROOT, env=os.environ.copy(), capture_output=True, text=True, check=False,
    )
    assert watch.returncode == 0
    assert "gzip-compressed" in watch.stderr


def test_periodic_dispatch_cleanup_requires_explicit_local_flag(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    _homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    calls = []
    monkeypatch.setattr(
        reaper,
        "run_retention_sweep",
        lambda **kwargs: calls.append(kwargs) or {"ran": False, "skipped": "recent_sweep"},
    )

    assert reaper.main(["--delete"]) == 0
    assert calls[-1]["dispatch_gc_apply"] is False
    assert calls[-1]["force"] is False
    config = Path.home() / ".goal-flight" / "capacity.local.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(json.dumps({"dispatch_gc_enabled": True}), encoding="utf-8")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", str(config))

    assert reaper.main(["--delete"]) == 0
    assert calls[-1]["dispatch_gc_apply"] is True
    assert calls[-1]["force"] is False
    assert "dispatch artifact retention" not in capsys.readouterr().err

    assert reaper.main(["--apply"]) == 0
    assert calls[-1]["dispatch_gc_apply"] is True
    assert calls[-1]["force"] is True


def test_reaper_cli_defaults_to_dispatch_gc_dry_run(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _record(ledger, "cli-worker", ended_at=NOW - dt.timedelta(days=5))
    scratch = _scratch_dir(dispatch, "cli-worker", idle=dt.timedelta(days=5))
    monkeypatch.setattr(reaper.goalflight_ledger, "identity_matches", _dead)
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda _record, _cache, **_kwargs: False,
    )

    assert reaper.main(["--dry-run"]) == 0
    output = capsys.readouterr()
    assert "dispatch artifact retention (dry-run)" in output.err
    assert "would-remove: count=1" in output.err, output.err
    assert scratch.is_dir()


def test_sweep_preserves_other_cleanup_when_legacy_group_is_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    source = subprocess.check_output(
        ["git", "show", "aa130f1b:scripts/goalflight_reap_dispatch_homes.py"],
        cwd=ROOT, text=True,
    )
    baseline: dict[str, object] = {"__name__": "goalflight_reaper_deployed_base"}
    exec(compile(source, "goalflight_reaper_deployed_base.py", "exec"), baseline)
    revised: dict[str, object] = {"__name__": "goalflight_reaper_revised"}
    revised_source = Path(reaper.__file__).read_text(encoding="utf-8")
    exec(compile(revised_source, "goalflight_reaper_revised.py", "exec"), revised)

    dead_worker = subprocess.Popen(
        [sys.executable, "-c", "pass"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    dead_pid = dead_worker.pid
    dead_worker.wait(timeout=10)
    live_worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(120)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        time.sleep(0.05)
        live_identity = reaper.goalflight_ledger.process_identity(live_worker.pid)
        assert live_identity is not None
    except BaseException:
        live_worker.terminate()
        live_worker.wait(timeout=10)
        raise

    def stable_identity(record: dict) -> tuple[bool, str]:
        if record.get("worker_pid") == live_worker.pid:
            return True, "live"
        return False, "dead"

    def fixture(root: Path):
        homes = root / "codex-state" / "dispatch-homes"
        ledger = root / "state" / "runs.d"
        dispatch = root / "state" / "dispatch"
        pidfiles = root / "pidfiles"
        legacy = root / "legacy"
        task_store = root / "task-store"
        project_roots = (root / "project-a", root / "project-b")
        for path in (homes, ledger, dispatch, pidfiles, legacy, task_store):
            path.mkdir(parents=True)
        homes.parent.chmod(0o700)
        homes.chmod(0o700)
        for project_root in project_roots:
            project_root.mkdir()
            _cow_git("init", "--quiet", "-b", "main", cwd=project_root)
            _cow_git("config", "user.name", "Goal Flight Test", cwd=project_root)
            _cow_git("config", "user.email", "test@example.invalid", cwd=project_root)
            _cow_git("commit", "--quiet", "--allow-empty", "-m", "base", cwd=project_root)
        import goalflight_worktree_pool

        def add_managed_worktree(project_root: Path, dispatch_id: str) -> Path:
            lease = goalflight_worktree_pool.acquire_worktree_seat(
                project_root, dispatch_id,
            )
            path = lease.path
            lease.release()
            return path

        removable = add_managed_worktree(project_roots[0], "gc-removable")
        late_owned = add_managed_worktree(project_roots[0], "gc-late-owned")
        _mark_managed_seat_reclaimable(
            ledger, project_roots[0], removable, "gc-removable",
        )
        _mark_managed_seat_reclaimable(
            ledger, project_roots[0], late_owned, "gc-late-owned",
        )
        live_owned = add_managed_worktree(project_roots[1], "gc-live-owner")
        fixtures = (
            ("old", dt.timedelta(days=5), dead_pid, None, project_roots[0]),
            ("recent", dt.timedelta(hours=1), dead_pid, None, project_roots[1]),
            ("live", dt.timedelta(days=5), live_worker.pid, live_identity, project_roots[1]),
        )
        # Codex-home cleanup has its own tests; this comparison isolates other artifacts.
        for dispatch_id, age, worker_pid, worker_identity, project_root in fixtures:
            record = {
                "schema": "goalflight.dispatch.v1", "dispatch_id": dispatch_id,
                "state": "complete", "ended_at": (NOW - age).isoformat().replace("+00:00", "Z"),
                "hostname": socket.gethostname(),
                "worker_pid": worker_pid,
                "project_root": str(project_root),
            }
            if worker_identity is not None:
                record["worker_identity"] = worker_identity
            filename = reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)
            (ledger / f"{filename}.json").write_text(json.dumps(record), encoding="utf-8")
            (dispatch / f"{dispatch_id}.tail").write_text("tail", encoding="utf-8")
            scratch = dispatch / f"{dispatch_id}.scratch"
            scratch.mkdir()
            scratch_time = (NOW - age).timestamp()
            os.utime(scratch, (scratch_time, scratch_time))
        owner = {
            "schema": "goalflight.dispatch.v1",
            "dispatch_id": "gc-live-owner",
            "state": "running",
            "hostname": socket.gethostname(),
            "worker_pid": live_worker.pid,
            "worker_identity": live_identity,
            "worker_cwd": str(live_owned),
            "project_root": str(project_roots[1]),
        }
        owner_name = reaper.goalflight_compat.safe_dispatch_filename("gc-live-owner")
        (ledger / f"{owner_name}.json").write_text(json.dumps(owner), encoding="utf-8")
        (legacy / "old").mkdir()
        (legacy / "old" / "scratch.dat").write_bytes(b"legacy scratch")
        return (
            homes, ledger, dispatch, pidfiles, legacy, root,
            removable, live_owned, late_owned, project_roots,
        )

    def run(module_globals: dict[str, object], root: Path):
        calls: list[str] = []
        gc_ledger_reads: list[Path] = []
        gc_reports: list[dict[str, object]] = []
        module_globals["DISPATCH_ARTIFACT_BUDGET_BYTES"] = 0
        delete = module_globals["_delete_artifact"]

        def recording_delete(path, kind):
            calls.append(Path(path).relative_to(relative_root).as_posix())
            return delete(path, kind)

        module_globals["_delete_artifact"] = recording_delete
        real_remint_prune = "_prune_remint_archive_fleet" in module_globals
        if not real_remint_prune:
            # The deployed aa130f1b exec predates fleet pruning and has no call site.
            module_globals["_prune_remint_archive_fleet"] = (
                lambda *_args, **_kwargs: 0
            )
        import goalflight_worktree_gc
        import goalflight_worktree_pool
        import goalflight_seat_dedupe
        import goalflight_task

        with monkeypatch.context() as isolated:
            isolated.setenv("GOALFLIGHT_STATE_DIR", str(root / "state"))
            isolated.setenv("GOALFLIGHT_DISPATCH_DIR", str(root / "state" / "dispatch"))
            isolated.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(root / "codex-state"))
            isolated.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(root / "pidfiles"))
            isolated.setenv("GOALFLIGHT_PIDFILE_DIR", str(root / "pidfiles"))
            isolated.setenv("GOALFLIGHT_TASK_STORE_DIR", str(root / "task-store"))
            isolated.setenv("HOME", str(root / "home"))
            Path(root / "home").mkdir(parents=True)
            homes, ledger, dispatch, pidfiles, legacy, relative_root, removable, live_owned, late_owned, project_roots = fixture(root)
            archive_slot = goalflight_worktree_pool._remint_archive_slot_root(
                project_roots[1], live_owned,
            )
            older_archive = archive_slot / "20260930T000000.000000Z"
            kept_archive = archive_slot / "20261011T000000.000000Z"
            _seed_remint_archive(older_archive, project_roots[1], live_owned)
            _seed_remint_archive(kept_archive, project_roots[1], live_owned)
            late_owner_added = False
            original_index = goalflight_worktree_gc.ledger_index_for_dir

            def count_ledger_read(path, *args, **kwargs):
                nonlocal late_owner_added
                index = original_index(path, *args, **kwargs)
                gc_ledger_reads.append(Path(path))
                if not late_owner_added:
                    owner = {
                        "schema": "goalflight.dispatch.v1",
                        "dispatch_id": "gc-late-owner",
                        "state": "running",
                        "worker_pid": live_worker.pid,
                        "worker_identity": live_identity,
                        "worker_cwd": str(late_owned),
                        "project_root": str(project_roots[0]),
                    }
                    owner_name = reaper.goalflight_compat.safe_dispatch_filename(
                        "gc-late-owner"
                    )
                    (ledger / f"{owner_name}.json").write_text(
                        json.dumps(owner), encoding="utf-8",
                    )
                    late_owner_added = True
                return index

            def capture_gc_report(*args, **kwargs):
                result = original_gc_main(*args, **kwargs)
                try:
                    gc_reports.append(json.loads(sys.stdout.getvalue()))
                except (AttributeError, json.JSONDecodeError):
                    pass
                return result

            module_globals["_legacy_claude_scratch_dir"] = lambda: legacy
            module_globals["_legacy_scratch_process_gate"] = lambda _path: (True, "")
            module_globals["_home_process_snapshot"] = lambda paths, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            }
            module_globals["_legacy_scratch_process_snapshot"] = lambda paths, *, deadline=None, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            }
            original_gc_main = goalflight_worktree_gc.main
            isolated.setattr(
                goalflight_worktree_pool, "_process_cwd_snapshot",
                lambda *, timeout_s, deadline=None: [],
            )
            isolated.setattr(goalflight_worktree_gc, "ledger_index_for_dir", count_ledger_read)
            isolated.setattr(goalflight_worktree_gc, "main", capture_gc_report)
            isolated.setattr(
                goalflight_worktree_pool, "reap_read_only_worktrees",
                lambda _root, *, deadline=None: None,
            )
            isolated.setattr(goalflight_task, "read_project_registry", lambda: [])
            isolated.setattr(
                goalflight_task, "resolve_state_base_dir", lambda: root / "task-store"
            )
            isolated.setattr(
                goalflight_seat_dedupe, "_dedupe_pools",
                lambda roots, **_kwargs: {
                    "seats_scanned": 0, "files_cloned": 0,
                    "bytes_shared": 0, "errors": [],
                },
            )
            isolated.setattr(
                goalflight_seat_dedupe, "_seat_has_open_handles",
                lambda *_args, **_kwargs: False,
            )
            sweep_body = module_globals["_run_sweep_body"]
            sweep_kwargs = {
                "homes_dir": homes,
                "ledger_dir": ledger,
                "now": NOW,
                "identity_probe": stable_identity,
            }
            if "DISPATCH_GC_SCRATCH_DAYS" in module_globals:
                sweep_kwargs["dispatch_gc_apply"] = True
            report = sweep_body(**sweep_kwargs)
            if real_remint_prune:
                assert report["remint_archives_pruned"] == 1, report["cleanup_errors"]
                assert not older_archive.exists()
            else:
                assert older_archive.is_dir()
            assert kept_archive.is_dir()
        artifacts = report["artifacts"]
        # Dispatch GC changes are in scope; compare the shared sweep and the
        # unaffected legacy and budget paths against the deployed base.
        accounting = {
            key: artifacts[key] for key in (
                "budget_measurable", "legacy_eligible_count",
                "legacy_eligible_bytes", "legacy_deleted_count",
                "legacy_deleted_bytes", "legacy_would_delete_count",
                "legacy_would_delete_bytes", "legacy_kept_reasons",
            )
        }
        gc_entries = []
        for gc_report in gc_reports:
            for entry in gc_report.get("entries", []):
                path = Path(entry["path"])
                conditions = entry.get("conditions", {})
                unowned = conditions.get("unowned", {})
                gc_entries.append({
                    "path": path.relative_to(relative_root).as_posix(),
                    "decision": entry.get("decision"),
                    "reason": str(entry.get("reason", "")).replace(
                        str(relative_root), "<root>"
                    ),
                    "outcome": entry.get("outcome"),
                    "unowned_verdict": unowned.get("verdict"),
                    "unowned_reason": str(unowned.get("reason", "")).replace(
                        str(relative_root), "<root>"
                    ),
                })
        sweep = {
            "worktree_gc": report["worktree_gc"],
            "worktree_gc_removals": sorted(
                Path(path).relative_to(relative_root).as_posix()
                for path in report["worktree_gc_removals"]
            ),
            "worktree_gc_entries": sorted(gc_entries, key=lambda entry: entry["path"]),
            "cleanup_errors": report["cleanup_errors"],
        }
        expected_worktrees = {
            name: path.relative_to(relative_root).as_posix()
            for name, path in (
                ("removable", removable),
                ("live_owned", live_owned),
                ("late_owned", late_owned),
            )
        }
        outside_dispatch_gc = [path for path in calls if not path.startswith("state/dispatch/")]
        return sorted(outside_dispatch_gc), accounting, sweep, gc_ledger_reads, expected_worktrees

    try:
        deployed = run(baseline, tmp_path / "deployed")
        actual = run(revised, tmp_path / "revised")
    finally:
        live_worker.terminate()
        live_worker.wait(timeout=10)
    assert deployed[0] == ["legacy/old"]
    assert actual[0] == []
    assert actual[2]["worktree_gc"] == deployed[2]["worktree_gc"]
    assert actual[2]["cleanup_errors"] == deployed[2]["cleanup_errors"]
    assert actual[2]["worktree_gc_removals"] == []
    assert actual[2]["worktree_gc_entries"] == []
    assert actual[1]["legacy_deleted_count"] == 0
    assert actual[1]["legacy_would_delete_count"] == 0
    assert actual[1]["legacy_deleted_count"] == 0
    assert {
        key: actual[1][key]
        for key in ("budget_measurable", "legacy_eligible_count", "legacy_eligible_bytes")
    } == {
        key: deployed[1][key]
        for key in ("budget_measurable", "legacy_eligible_count", "legacy_eligible_bytes")
    }
    # The t-547 apply path performs the required final evaluate_seat pass
    # under its action locks, adding two fresh ledger snapshots to both
    # reaper implementations. The revised sweep still saves one initial read.
    assert len(deployed[3]) == 6
    assert len(actual[3]) == 5
    assert all(path == tmp_path / "deployed" / "state" / "runs.d" for path in deployed[3])
    assert all(path == tmp_path / "revised" / "state" / "runs.d" for path in actual[3])
    assert deployed[4] == actual[4]


def test_identity_snapshot_uses_one_ps_and_preserves_pid_start_token_checks(
    monkeypatch,
) -> None:
    ledger = reaper.goalflight_ledger
    calls = []
    events = []
    monkeypatch.setattr(ledger.goalflight_compat, "pid_liveness", lambda _pid: True)
    monkeypatch.setattr(
        ledger.goalflight_compat,
        "process_start_identity",
        lambda pid: events.append(("token", pid))
        or {"pid": pid, "start_token": f"generation:{pid}"},
    )

    def ps_output(args, **kwargs):
        calls.append((args, kwargs))
        events.append(("ps", tuple(args[-1:])))
        return subprocess.CompletedProcess(
            args, 0,
            "123 1 1 Mon Oct 12 20:00:00 2026 python python worker-123\n"
            "456 1 1 Mon Oct 12 20:00:01 2026 python python worker-456\n",
            "",
        )

    monkeypatch.setattr(ledger.subprocess, "run", ps_output)
    identities = ledger._process_identity_snapshot([456, 123])

    assert len(calls) == 1
    assert calls[0][0][-2:] == ["-p", "123,456"]
    assert identities[123]["start_token"] == "generation:123"
    assert identities[456]["start_token"] == "generation:456"
    assert events == [("ps", ("123,456",)), ("token", 123), ("token", 456)]
    assert ledger.identity_matches(
        {"worker_pid": 123, "worker_identity": {"start_token": "generation:123"}},
        current_identity=identities[123],
    ) == (True, "live")
    assert ledger.identity_matches(
        {"worker_pid": 456, "worker_identity": {"start_token": "old-generation"}},
        current_identity=identities[456],
    ) == (False, "pid_reused_start_token")


def test_deletion_uses_a_fresh_lineage_identity_snapshot_immediately_before_remove(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "fresh-check")
    _record(
        ledger, "fresh-check", worker_pid=999_999_991,
        worker_identity={"pid": 999_999_991, "start_token": "generation:123"},
    )
    snapshots = []

    def process_snapshot(pids, *, deadline=None):
        snapshots.append(tuple(pids))
        if len(snapshots) < 2:
            return {999_999_991: None}
        return {999_999_991: {
            "pid": 999_999_991,
            "identity_probe_error": True,
            "identity_available": False,
        }}

    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_snapshot", process_snapshot,
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes,
        ledger_dir=ledger,
        dispatch_dir=dispatch,
        pidfile_dir=pidfiles,
        now=NOW,
        identity_probe=reaper.goalflight_ledger.identity_matches,
    )

    # Scratch no longer takes an unrelated batch snapshot before candidate filtering;
    # the home path still takes its own final identity snapshot.
    assert snapshots == [(999_999_991,)]
    assert home.is_dir()
    assert report["deleted_count"] == 0
    # Home deletion is report-only, so it no longer runs a destructive final gate.
    assert report["kept_reasons"]["home_report_only"] == 1


def test_unmapped_home_is_sized_but_not_locked(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "size-before-lock")
    _record(ledger, "size-before-lock")
    events = []
    real_snapshot = reaper._tree_snapshot
    real_lock_users = reaper._lock_users

    def record_size(path, **kwargs):
        if Path(path) == home:
            events.append("size")
        return real_snapshot(path, **kwargs)

    def record_lock_users(ids, *args, **kwargs):
        if ids == {"size-before-lock"}:
            events.append("lock")
        return real_lock_users(ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", record_size)
    monkeypatch.setattr(reaper, "_lock_users", record_lock_users)

    report = _run(homes, ledger, dispatch, pidfiles)

    # An unclassified home is only measured by the general artifact scan.
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert events == ["size"]


def test_seat_liveness_takes_one_snapshot_for_only_relevant_records(
    tmp_path: Path,
) -> None:
    seat = tmp_path / "seat"
    seat.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    records = [
        {"dispatch_id": "inside", "worker_pid": 123, "worker_cwd": str(seat)},
        {"dispatch_id": "outside", "worker_pid": 456, "worker_cwd": str(other)},
        {"dispatch_id": "pathless", "worker_pid": 789},
    ]
    snapshot_calls = []

    def snapshot(rows, deadline):
        snapshot_calls.append(([row["dispatch_id"] for row in rows], deadline))
        return lambda _record: (False, "dead")

    def inactive(record, probe):
        return reaper._identity_inactive(record, probe)

    live, reason = seat_dedupe._seat_has_live_worker(
        seat,
        records,
        lambda _record, _deadline: (False, "dead"),
        inactive,
        time.monotonic() + 5,
        snapshot,
    )

    assert (live, reason) == (False, None)
    assert len(snapshot_calls) == 1
    assert snapshot_calls[0][0] == ["inside", "pathless"]


def test_sweep_reports_wall_and_process_cpu_for_each_phase(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: set())

    result = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
    )

    phases = {
        "dispatch_artifacts_scan", "legacy_scratch", "deletion", "gc",
        "read_only", "dedupe", "traces", "snapshots",
    }
    assert phases.issubset(result["timings"])
    assert phases.issubset(result["timings"]["cpu"])
    assert all(result["timings"][name] >= 0 for name in phases)
    assert all(result["timings"]["cpu"][name] >= 0 for name in phases)
    measurements = result["_measurements"]
    assert measurements["second_ledger_read"]["calls"] == 1
    assert measurements["second_ledger_read"]["wall_seconds"] >= 0
    assert measurements["project_root_discovery"]["calls"] == 1
    assert measurements["project_root_discovery"]["roots"] == 0
    assert set(measurements["external_commands"]) == {"ps", "lsof", "git"}
    assert measurements["children_cpu_seconds"] is None or measurements[
        "children_cpu_seconds"
    ] >= 0


def test_external_command_measurement_counts_ps_lsof_and_git(monkeypatch) -> None:
    calls = []
    ledger = reaper.goalflight_ledger

    def fake_run(args, **_kwargs):
        calls.append(args[0])
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(reaper.subprocess, "run", fake_run)
    monkeypatch.setattr(ledger.goalflight_compat, "pid_liveness", lambda _pid: True)
    monkeypatch.setattr(
        ledger.goalflight_compat, "process_start_identity",
        lambda pid: {"pid": pid, "start_token": f"generation:{pid}"},
    )
    with reaper._measure_external_commands() as commands:
        for name in ("lsof", "git"):
            subprocess.run([name, "--version"], check=False)
        identities = ledger._process_identity_snapshot([123])

    assert identities[123]["start_token"] == "generation:123"
    assert calls == ["lsof", "git", "ps"]
    assert {name: stats["calls"] for name, stats in commands.items()} == {
        "ps": 1, "lsof": 1, "git": 1,
    }
    assert all(stats["wall_seconds"] >= 0 for stats in commands.values())


def test_production_retention_constants_are_pinned() -> None:
    assert reaper.DISPATCH_ARTIFACT_BUDGET_BYTES == 40_000_000_000
    assert reaper.DISPATCH_ARTIFACT_MINIMUM_AGE == dt.timedelta(hours=24)
    assert reaper.DISPATCH_SCRATCH_MINIMUM_AGE == dt.timedelta(hours=6)
    assert reaper.CODEX_HOME_RETENTION_WINDOW == dt.timedelta(hours=6)


def test_sweep_canonicalizes_root_aliases_before_reaping(
    tmp_path: Path, monkeypatch
) -> None:
    project = tmp_path / "SampleTool"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    git_env = os.environ.copy()
    git_env["GIT_OPTIONAL_LOCKS"] = "0"
    canonical_proc = subprocess.run(
        [
            "git", "-C", str(project), "-c", "core.fsmonitor=false",
            "rev-parse", "--path-format=absolute", "--show-toplevel",
        ],
        capture_output=True,
        text=True,
        env=git_env,
        check=True,
    )
    canonical = Path(canonical_proc.stdout.strip())
    lowercase = canonical.with_name(canonical.name.lower())
    data_alias = Path("/System/Volumes/Data") / canonical.relative_to("/")
    if not all(
        alias.is_dir() and os.path.samefile(canonical, alias)
        for alias in (lowercase, data_alias)
    ):
        pytest.skip("fixture filesystem does not expose both root aliases")

    import goalflight_task
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setattr(
        goalflight_task,
        "read_project_registry",
        lambda: [
            {"project_root": str(data_alias)},
            {"project_root": str(canonical)},
        ],
    )
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(
        goalflight_task,
        "read_project_registry",
        lambda: [
            {"project_root": str(data_alias)},
            {"project_root": str(canonical)},
        ],
    )
    monkeypatch.setattr(reaper, "_run_dispatch_retention", lambda **_kwargs: {})
    calls = []
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "reap_read_only_worktrees",
        lambda root, *, deadline=None: calls.append(("read-only", root)),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "main",
        lambda argv, **_kwargs: calls.append(("gc", argv)) or 0,
    )

    reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert calls == [
        ("read-only", canonical),
        (
            "gc",
            [
                str(canonical), "--ledger-dir", str(ledger), "--apply", "--json",
            ],
        ),
    ]


def test_non_git_project_roots_are_skipped_with_one_counted_reason(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    projects = [tmp_path / f"not-a-repo-{index}" for index in range(3)]
    for project in projects:
        project.mkdir()
    tails = []
    for index, project in enumerate(projects):
        dispatch_id = f"dispatch-{index}"
        _record(ledger, dispatch_id, project_root=str(project))
        tail = dispatch / f"{dispatch_id}.tail"
        tail.write_text("must remain protected", encoding="utf-8")
        old = (NOW - dt.timedelta(days=10)).timestamp()
        os.utime(tail, (old, old))
        tails.append(tail)
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    calls = []
    real_subprocess_run = subprocess.run

    def unexpected_git(args, **_kwargs):
        calls.append(args)
        raise AssertionError("known non-git project roots must not invoke Git")

    monkeypatch.setattr(reaper.subprocess, "run", unexpected_git)
    errors = []
    root_error_dispatch_ids = set()

    roots = reaper._project_roots(
        [{"dispatch_id": f"dispatch-{index}", "project_root": str(project)}
         for index, project in enumerate(projects)],
        errors,
        root_error_dispatch_ids=root_error_dispatch_ids,
    )

    assert roots == set()
    assert calls == []
    assert errors == ["non_git_project_roots:3"]
    assert root_error_dispatch_ids == {f"dispatch-{index}" for index in range(3)}

    # The same roots remain unknown during an applying retention sweep, so
    # their aged dispatch artifacts must not be compressed or removed.
    monkeypatch.setattr(reaper.subprocess, "run", real_subprocess_run)
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])
    _run(
        homes, ledger, dispatch, pidfiles,
        delete=True, dispatch_gc_apply=True, tail_days=0,
    )
    assert all(tail.is_file() for tail in tails)


def test_project_root_aliases_share_one_git_identity_probe(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = ledger.parent / "test-project"
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    calls = []

    def git_probe(args, **_kwargs):
        calls.append(args)
        return SimpleNamespace(
            returncode=0, stdout=f"{project.resolve()}\n", stderr="",
        )

    monkeypatch.setattr(reaper.subprocess, "run", git_probe)
    errors = []
    roots = reaper._project_roots(
        [
            {"dispatch_id": "one", "project_root": str(project)},
            {"dispatch_id": "two", "project_root": str(project / ".")},
        ],
        errors,
    )

    assert roots == {project.resolve()}
    assert len(calls) == 1
    assert errors == []


def test_project_root_git_timeout_is_skipped_and_logged(
    tmp_path: Path, monkeypatch
) -> None:
    project = tmp_path / "slow-repo"
    project.mkdir()
    (project / ".git").mkdir()
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    calls = []

    def timeout_git(args, **kwargs):
        calls.append((args, kwargs.get("timeout")))
        raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))

    monkeypatch.setattr(reaper.subprocess, "run", timeout_git)
    errors = []

    roots = reaper._project_roots([{"project_root": str(project)}], errors)

    assert roots == set()
    assert calls == [(
        [
            "git", "-C", str(project), "-c", "core.fsmonitor=false",
            "rev-parse", "--path-format=absolute", "--show-toplevel",
        ],
        reaper._PROJECT_ROOT_GIT_TIMEOUT_SECONDS,
    )]
    assert len(errors) == 1
    assert str(project) in errors[0]
    assert "TimeoutExpired" in errors[0]


def test_missing_project_root_is_skipped_without_git_call(
    tmp_path: Path, monkeypatch
) -> None:
    project = tmp_path / "removed-project"
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    calls = []

    def unexpected_git(args, **_kwargs):
        calls.append(args)
        raise AssertionError("missing project roots must not invoke Git")

    monkeypatch.setattr(reaper.subprocess, "run", unexpected_git)
    errors = []

    roots = reaper._project_roots([{"project_root": str(project)}], errors)

    assert roots == set()
    assert calls == []
    assert errors == [f"{project}: project root is missing"]


def test_foreign_seat_under_another_projects_worktrees_is_not_attributed(
    tmp_path: Path, monkeypatch,
) -> None:
    project = tmp_path / "registered-project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    seat = project / "worktrees" / "foreign-seat"
    seat.mkdir(parents=True)
    other_project = tmp_path / "actual-project"
    other_project.mkdir()
    import goalflight_task

    monkeypatch.setattr(
        goalflight_task, "read_project_registry",
        lambda: [{"project_root": str(project)}],
    )
    records_by_root = {}
    roots = reaper._project_roots(
        [{
            "dispatch_id": "foreign-dispatch",
            "worktree_seat": str(seat),
            "worktree_path": str(other_project / "worktrees" / "foreign-seat"),
        }],
        [], records_by_root=records_by_root,
    )

    assert roots == {project}
    assert records_by_root[project] == set()


def test_unreadable_parent_project_root_is_passed_to_git_and_logged(
    tmp_path: Path, monkeypatch
) -> None:
    parent = tmp_path / "unreadable-parent"
    parent.mkdir()
    project = parent / "project"
    import goalflight_fs
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    real_lstat = os.lstat

    def unreadable_lstat(path, *args, **kwargs):
        if Path(path) == project:
            raise PermissionError("parent is not searchable")
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_fs.os, "lstat", unreadable_lstat)
    assert goalflight_fs.path_presence(project) == "unknown"
    calls = []

    def failed_git(args, **_kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 128, "", "permission denied")

    monkeypatch.setattr(reaper.subprocess, "run", failed_git)
    errors = []

    roots = reaper._project_roots([{"project_root": str(project)}], errors)

    assert roots == set()
    assert calls and calls[0][2] == str(project)
    assert errors == [
        f"{project}: project root canonicalization failed: permission denied"
    ]


def test_regular_file_project_root_is_passed_to_git_and_logged(
    tmp_path: Path, monkeypatch
) -> None:
    project = tmp_path / "project-file"
    project.write_text("not a directory", encoding="utf-8")
    import goalflight_task

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    errors = []

    roots = reaper._project_roots([{"project_root": str(project)}], errors)

    assert roots == set()
    assert len(errors) == 1
    assert errors[0].startswith(
        f"{project}: project root canonicalization failed:"
    )


def test_old_dispatch_reaps_home_tail_pid_rollout_and_grok_session_but_keeps_status(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)

    codex_id = "old-codex"
    codex_home = _home(homes, codex_id)
    status = dispatch / f"{codex_id}.status.json"
    _record(
        ledger,
        codex_id,
        agent="codex",
        engine="codex",
        account="seat-a",
        effective_account="seat-a",
        codex_session_id=SESSION_A,
        codex_home=str(codex_home),
        codex_home_owner_dispatch_id=codex_id,
        status_path=str(status),
        ended_at=NOW - dt.timedelta(days=2),
    )
    _set_tree_mtime(codex_home, (NOW - dt.timedelta(days=2)).timestamp())
    codex_account = Path.home() / ".goal-flight" / "accounts" / "seat-a" / "codex"
    rollout = codex_account / "sessions" / f"rollout-2026-10-01T00-00-00-{SESSION_A}.jsonl"
    rollout.parent.mkdir(parents=True)
    rollout.write_bytes(b"rollout" * 128)
    tail = dispatch / f"{codex_id}.tail"
    tail.write_bytes(b"tail" * 128)
    status.write_text("{}", encoding="utf-8")
    pidfile = pidfiles / "123.bashtail.456.jsonl"
    pidfile.write_text(json.dumps({"session_id": codex_id}), encoding="utf-8")

    grok_id = "old-grok"
    _home(homes, grok_id)
    _record(
        ledger,
        grok_id,
        agent="grok",
        engine="grok",
        account="seat-g",
        effective_account="seat-g",
        engine_session_id=SESSION_B,
        worker_cwd="/project/grok",
    )
    grok_session = goalflight_dispatch._seat_session_dir(
        "seat-g", "grok", "/project/grok", SESSION_B
    )
    assert grok_session is not None
    grok_session.mkdir(parents=True)
    (grok_session / "summary.json").write_text("{}", encoding="utf-8")
    (grok_session / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")

    report = _run(homes, ledger, dispatch, pidfiles)

    # The non-Codex home is now report-only; its Grok session still expires.
    assert report["deleted_count"] >= 3
    # Codex and non-Codex whole-home deletion are both report-only.
    assert (homes / codex_id).is_dir()
    assert tail.is_file() and status.exists() and not pidfile.exists()
    assert not rollout.exists()
    # Non-Codex homes are report-only until they have the same final gate.
    assert (homes / grok_id).is_dir()
    assert not grok_session.exists()
    assert report["total_allocated_bytes"] == (
        reaper.allocated_tree_bytes(tail)
        + reaper.allocated_tree_bytes(homes / codex_id)
        + reaper.allocated_tree_bytes(homes / grok_id)
    )


def test_eligible_dispatch_scratch_is_reaped_after_one_day(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "old:worker"
    scratch = _scratch_dir(
        dispatch, dispatch_id, files={"checkout-marker": b"scratch" * 256},
    )
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=2))

    report = _run(homes, ledger, dispatch, pidfiles)

    assert not scratch.exists()
    assert report["deleted_count"] == 1
    assert report["deleted_allocated_bytes"] > 0
    assert report["scratch_deleted_count"] == 0
    # The record-based retention pass applies its 24-hour eligibility rule
    # independently of the lower-level age-based scratch GC.
    assert report["total_allocated_bytes"] == 0


def test_scratch_uses_short_minimum_age_while_home_and_tail_are_kept(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "seven-hour-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail")
    home = _home(homes, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(hours=7))

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert home.is_dir() and tail.is_file()
    assert report["scratch_deleted_count"] == 0


def test_scratch_inside_six_hour_minimum_age_is_kept(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "five-hour-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(hours=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=2))

    report = _run(homes, ledger, dispatch, pidfiles)

    # The 24-hour terminal-record policy supersedes the lower-level idle floor.
    assert not scratch.exists()
    assert report["deleted_count"] == 1
    assert report["scratch_deleted_count"] == 0


def test_scratch_idle_age_includes_root_mtime_after_file_is_moved_in(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "root-mtime-records-moved-file"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=4))
    moved = tmp_path / "old-file"
    moved.write_bytes(b"old content")
    old_mtime = (NOW - dt.timedelta(days=4)).timestamp()
    os.utime(moved, (old_mtime, old_mtime))
    moved.rename(scratch / moved.name)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=4))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["inside_minimum_age"] == 1


def test_old_empty_scratch_is_eligible_from_root_mtime(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "old-empty-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=4))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=4))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert list(scratch.iterdir()) == []
    assert report["scratch_eligible_count"] == 1
    assert report["scratch_would_delete_count"] == 1


def test_fresh_empty_scratch_is_kept_by_root_mtime(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "fresh-empty-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=4))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=4))
    recent = (NOW - dt.timedelta(hours=1)).timestamp()
    os.utime(scratch, (recent, recent))

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert list(scratch.iterdir()) == []
    assert report["scratch_eligible_count"] == 1
    assert report["scratch_would_delete_count"] == 0
    assert report["scratch_kept_reasons"]["inside_minimum_age"] == 1


def test_dispatch_scratch_is_not_deleted_by_the_bounded_artifact_budget(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "locked-seven-hour-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail")
    home = _home(homes, dispatch_id)
    record_path = ledger / f"{dispatch_id}.json"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(hours=12))
    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert home.is_dir() and tail.is_file()
    assert report["scratch_deleted_count"] == 0


def test_terminal_scratch_uses_tree_mtime_without_budget_pressure(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "tree-mtime-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(minutes=5))

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_minimum_idle_seconds"] == 6 * 3600
    # A five-minute-old terminal record fails the cheap three-day check before
    # its otherwise-idle tree is walked.
    assert report["scratch_eligible_count"] == 0
    assert report["scratch_would_delete_count"] == 0
    assert report["scratch_would_delete_bytes"] == 0
    assert report["scratch_deleted_count"] == 0
    assert report["scratch_kept_reasons"]["inside_minimum_age"] == 1


def test_terminal_scratch_keeps_nonterminal_dispatch(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "running-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, state="running")

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["non_terminal"] == 1


def test_cheap_scratch_rejections_skip_final_gate_and_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id, state, fields in (
        ("cheap-running", "running", {}),
        ("cheap-unharvested", "complete", {"unharvested_work": True}),
        ("cheap-recent", "complete", {}),
    ):
        _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
        _record(
            ledger, dispatch_id, state=state,
            ended_at=NOW - dt.timedelta(days=5 if dispatch_id != "cheap-recent" else 1),
            **fields,
        )

    def forbidden(*_args, **_kwargs):
        pytest.fail("cheap-rejected scratch reached an expensive gate")

    monkeypatch.setattr(reaper, "_dispatch_delete_liveness", forbidden)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", forbidden)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert report["scratch_kept_reasons"]["non_terminal"] == 1
    assert report["scratch_kept_reasons"]["unharvested_work"] == 1
    assert report["scratch_kept_reasons"]["inside_minimum_age"] == 1


def test_scratch_name_with_multiple_dispatch_owners_is_rejected_cheaply(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner_a = "owner-a"
    owner_b = "owner-b"
    monkeypatch.setattr(
        reaper.goalflight_compat, "safe_dispatch_filename",
        lambda _dispatch_id: "shared-name",
    )
    records = [
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
        for dispatch_id in (owner_a, owner_b)
    ]
    scratch = dispatch / "shared-name.scratch"
    scratch.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=5)).timestamp()
    os.utime(scratch, (old, old))

    by_id, _children = reaper._relationships(records)
    artifacts, complete = reaper._scan_dispatch_scratch_artifacts(
        by_id, dispatch_dir=dispatch,
    )
    names, signatures, ledger_mtime_ns = reaper._capture_record_signatures(
        ledger, deadline=None,
    )
    assert complete and names == {"shared-name.json"}
    assert set(next(iter(artifacts.values()))["refs"]) == {owner_a, owner_b}

    def forbidden(*_args, **_kwargs):
        pytest.fail("multiply-owned scratch reached an expensive gate")

    monkeypatch.setattr(reaper, "_dispatch_delete_liveness", forbidden)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", forbidden)
    report = reaper._run_dispatch_scratch_retention(
        artifacts, {}, records, records_complete=True,
        record_names=names, record_signatures=signatures,
        ledger_mtime_ns=ledger_mtime_ns, now=NOW,
        identity_probe=lambda _record: (False, "gone"),
        delete=True, perform_delete=True,
        ledger_dir=ledger, dispatch_dir=dispatch,
    )

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["multiple_owners"] == 1


def test_scratch_size_cache_orders_next_sweep_largest_first(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    estimated_sizes = {
        "scratch-newer": 100,
        "scratch-middle": 50,
        "scratch-oldest": 10,
    }
    for dispatch_id, age_days in (
        ("scratch-newer", 4), ("scratch-middle", 6), ("scratch-oldest", 8),
    ):
        path = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=age_days))
        estimated_sizes[path.name] = estimated_sizes.pop(dispatch_id)
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=age_days))
    observed = []
    root_sizes = {
        path.lstat().st_ino: estimated_sizes[path.name]
        for path in dispatch.glob("*.scratch")
    }
    original_tree_safe = reaper._directory_tree_safe

    def measure_size(directory_fd, **kwargs):
        safe, reason = original_tree_safe(directory_fd, **kwargs)
        if safe and kwargs.get("allocated_bytes") is not None:
            kwargs["allocated_bytes"][:] = [root_sizes[os.fstat(directory_fd).st_ino]]
        return safe, reason

    original = reaper._dispatch_delete_liveness

    def record_order(ids, dispatch_ids, *args, **kwargs):
        observed.append(next(iter(dispatch_ids)))
        return original(ids, dispatch_ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_directory_tree_safe", measure_size)
    monkeypatch.setattr(reaper, "_dispatch_delete_liveness", record_order)
    _run(homes, ledger, dispatch, pidfiles, delete=False)
    unknown = _scratch_dir(dispatch, "scratch-unknown", idle=dt.timedelta(days=5))
    root_sizes[unknown.lstat().st_ino] = 1_000
    _record(ledger, "scratch-unknown", ended_at=NOW - dt.timedelta(days=5))
    cursor_path = tmp_path / "machine-state" / "dispatch-scratch-retention.cursor"
    cursor_path.write_text("\n", encoding="utf-8")
    observed.clear()
    _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert observed == [
        "scratch-newer", "scratch-middle", "scratch-oldest", "scratch-unknown",
    ]
    observed.clear()
    cursor_path.write_text("scratch-newer.scratch\n", encoding="utf-8")
    _run(homes, ledger, dispatch, pidfiles, delete=False)
    assert observed == [
        "scratch-middle", "scratch-oldest", "scratch-unknown", "scratch-newer",
    ]
    (ledger / "scratch-middle.json").unlink()
    _run(homes, ledger, dispatch, pidfiles, delete=False)
    cached_sizes = json.loads(
        (tmp_path / "machine-state" / "dispatch-scratch-retention.sizes.json").read_text(
            encoding="utf-8",
        ),
    )["sizes"]
    assert set(cached_sizes) == {
        "scratch-newer.scratch", "scratch-oldest.scratch", "scratch-unknown.scratch",
    }


def test_scratch_batch_reuses_one_identity_snapshot_within_age_bound(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    pids = {"snapshot-one": 999_991, "snapshot-two": 999_992}
    for dispatch_id, pid in pids.items():
        _scratch_dir(dispatch, dispatch_id)
        _record(
            ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
            worker_pid=pid, worker_identity={"pid": pid, "start_token": f"token:{pid}"},
        )
    snapshots = []

    def process_snapshot(requested, *, deadline=None):
        snapshots.append(tuple(requested))
        return {pid: None for pid in requested}

    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_snapshot", process_snapshot,
    )
    inventory = reaper._complete_record_inventory_with_signatures(
        ledger, deadline=None,
    )
    assert inventory is not None
    records, _by_id, _children, ledger_mtime_ns, names, signatures = inventory
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=reaper.goalflight_ledger.identity_matches, delete=True,
        records=records, records_complete=True, record_names=names,
        record_signatures=signatures, ledger_mtime_ns=ledger_mtime_ns,
    )

    assert snapshots == [tuple(sorted(pids.values()))]
    assert report["scratch_step_timings"]["identity_snapshot"]["count"] == 1


def test_scratch_batch_refreshes_stale_identity_snapshot(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    pids = {"snapshot-stale-one": 999_993, "snapshot-stale-two": 999_994}
    for dispatch_id, pid in pids.items():
        _scratch_dir(dispatch, dispatch_id)
        _record(
            ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
            worker_pid=pid, worker_identity={"pid": pid, "start_token": f"token:{pid}"},
        )
    clock = [10.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    snapshots = []

    def process_snapshot(requested, *, deadline=None):
        snapshots.append(tuple(requested))
        return {pid: None for pid in requested}

    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_snapshot", process_snapshot,
    )
    original = reaper._dispatch_delete_liveness
    checked = []

    def age_snapshot_after_first_candidate(*args, **kwargs):
        checked.append(True)
        result = original(*args, **kwargs)
        if len(checked) == 1:
            clock[0] += reaper._DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS + 1
        return result

    monkeypatch.setattr(
        reaper, "_dispatch_delete_liveness", age_snapshot_after_first_candidate,
    )
    inventory = reaper._complete_record_inventory_with_signatures(
        ledger, deadline=None,
    )
    assert inventory is not None
    records, _by_id, _children, ledger_mtime_ns, names, signatures = inventory
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=reaper.goalflight_ledger.identity_matches, delete=True,
        records=records, records_complete=True, record_names=names,
        record_signatures=signatures, ledger_mtime_ns=ledger_mtime_ns,
    )

    assert snapshots == [tuple(sorted(pids.values())), (max(pids.values()),)]
    assert report["scratch_step_timings"]["identity_snapshot"]["count"] == 2
    assert report["scratch_step_timings"]["batch_evidence_refresh"]["count"] == 2


def test_terminal_scratch_keeps_live_worker_pid(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "live-pid-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))

    report = _run(homes, ledger, dispatch, pidfiles, probe=lambda _row: (True, "live"))

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["live_worker"] == 1


@pytest.mark.parametrize("reference_field", ["parent_dispatch_id", "codex_home_owner_dispatch_id"])
def test_terminal_scratch_keeps_nonterminal_references(
    tmp_path: Path, monkeypatch, reference_field: str
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "referenced-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id)
    _record(
        ledger, "live-child", state="running", **{reference_field: dispatch_id},
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["used_by_non_terminal_record"] == 1


def test_terminal_scratch_keeps_open_file(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "open-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (False, "lsof_hit") for path in paths},
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_terminal_scratch_lsof_timeout_fails_closed(
    tmp_path: Path, monkeypatch
) -> None:
    process_snapshot = reaper._legacy_scratch_process_snapshot
    real_run = reaper.subprocess.run
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "timeout-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", process_snapshot)
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)

    def timeout_lsof(args, **kwargs):
        if args[0] != "lsof":
            return real_run(args, **kwargs)
        assert args[0] == "lsof"
        assert kwargs["timeout"] == reaper._LEGACY_SCRATCH_LSOF_TIMEOUT_SECONDS
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    monkeypatch.setattr(reaper.subprocess, "run", timeout_lsof)
    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["lsof_timeout"] == 1


def test_terminal_scratch_never_follows_a_symlinked_root(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "linked-scratch"
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "keep.txt"
    marker.write_text("keep", encoding="utf-8")
    scratch = dispatch / f"{dispatch_id}.scratch"
    scratch.symlink_to(outside, target_is_directory=True)
    _record(ledger, dispatch_id)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_symlink()
    assert marker.read_text(encoding="utf-8") == "keep"
    assert report["scratch_kept_reasons"]["not_a_real_directory"] == 1


def test_scratch_batch_uses_one_lsof_census_for_multiple_candidates(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    paths = []
    for dispatch_id in ("batch-open", "batch-clear"):
        paths.append(_scratch_dir(dispatch, dispatch_id))
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    calls = []

    def census(batch, *, deadline=None, **_kwargs):
        calls.append(tuple(batch))
        assert len(batch) == len(paths) * 2
        staged = [path for path in batch if path.name.startswith(".scratch-staging-")]
        originals = [
            path for path in batch
            if not path.name.startswith(".scratch-staging-")
            and path.name.endswith(".scratch")
        ]
        assert len(staged) == len(originals) == len(paths)
        assert all(
            not (dispatch / path.name.partition("--")[2]).exists()
            for path in staged
        )
        return {
            os.path.abspath(path): (
                path.name.endswith("batch-clear.scratch")
                or path.name.endswith("--batch-clear.scratch"),
                "" if (
                    path.name.endswith("batch-clear.scratch")
                    or path.name.endswith("--batch-clear.scratch")
                ) else "lsof_hit",
            )
            for path in batch
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(calls) == 1
    assert len(calls[0]) == len(paths) * 2
    assert paths[0].is_dir()
    assert not paths[1].exists()
    assert report["scratch_kept_reasons"]["open_file"] == 1
    assert report["deleted_count"] == 1
    census_timing = report["scratch_step_timings"]["census_refresh"]
    assert census_timing["count"] == 1
    assert census_timing["seconds"] >= 0
    summary = reaper._format_scratch_summary(report)
    assert "steps=census:1/" in summary
    assert "identity:" in summary
    assert "ledger-signature:" in summary
    assert "locks:" in summary
    assert "tree-walk:" in summary
    assert "removal:" in summary


def test_fresh_run_restores_interrupted_scratch_staging_without_deleting(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "interrupted-staging")
    _record(ledger, "interrupted-staging", ended_at=NOW - dt.timedelta(days=10))
    root = scratch.lstat()
    staged = dispatch / (
        f".scratch-staging-{root.st_ino}-{time.time_ns()}-{os.getpid()}-"
        f"{time.monotonic_ns()}--{scratch.name}"
    )
    scratch.rename(staged)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert scratch.is_dir()
    assert not staged.exists()
    assert report["scratch_deleted_count"] == 0
    assert report["scratch_kept_reasons"]["staging_recovered"] == 1


def test_scratch_dry_run_reports_staging_restore_without_renaming(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "dry-run-staging")
    _record(ledger, "dry-run-staging", ended_at=NOW - dt.timedelta(days=10))
    root = scratch.lstat()
    staged = dispatch / (
        f".scratch-staging-{root.st_ino}-{time.time_ns()}-{os.getpid()}-"
        f"{time.monotonic_ns()}--{scratch.name}"
    )
    scratch.rename(staged)

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert staged.is_dir()
    assert not scratch.exists()
    assert os.fspath(scratch) in report["scratch_staging_would_restore_paths"]


def test_scratch_restore_does_not_replace_racing_empty_directory(
    tmp_path: Path, monkeypatch,
) -> None:
    import goalflight_worktree_gc

    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "restore-empty-race")
    _record(ledger, "restore-empty-race", ended_at=NOW - dt.timedelta(days=10))
    root = scratch.lstat()
    staged = dispatch / (
        f".scratch-staging-{root.st_ino}-{time.time_ns()}-{os.getpid()}-"
        f"{time.monotonic_ns()}--{scratch.name}"
    )
    (scratch / "original-payload").write_text("preserve staged data", encoding="utf-8")
    scratch.rename(staged)
    real_rename_exclusive = goalflight_worktree_gc._rename_exclusive

    def create_empty_collision(source: Path, destination: Path) -> None:
        if source == staged and destination == scratch:
            scratch.mkdir(mode=0o700)
        real_rename_exclusive(source, destination)

    monkeypatch.setattr(
        goalflight_worktree_gc, "_rename_exclusive", create_empty_collision,
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert scratch.is_dir()
    assert list(scratch.iterdir()) == []
    assert staged.is_dir()
    assert (staged / "original-payload").read_text(encoding="utf-8") == "preserve staged data"
    assert any(os.fspath(staged) in error for error in report["dispatch_gc"]["errors"])


def test_scratch_census_kept_item_is_restored_before_lock_release(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "census-kept-before-unlock"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10),
        engine="grok", engine_session_id=SESSION_B,
    )
    real_lock_users = reaper._lock_users
    real_release_locks = reaper._release_locks
    lock_fds: set[int] = set()
    restored_before_release = []
    census_completed = False

    def track_lock_users(ids, *args, **kwargs):
        result = real_lock_users(ids, *args, **kwargs)
        if ids == {dispatch_id} and result is not None:
            lock_fds.update(result[0])
        return result

    def check_restore_before_release(fds):
        if census_completed and lock_fds.intersection(fds):
            restored_before_release.append(scratch.is_dir())
            assert scratch.is_dir()
            assert not list(dispatch.glob(".scratch-staging-*"))
        return real_release_locks(fds)

    def keep_open(paths, *, deadline=None, **_kwargs):
        nonlocal census_completed
        census_completed = True
        return {
            os.path.abspath(path): (False, "lsof_hit") for path in paths
        }

    monkeypatch.setattr(reaper, "_lock_users", track_lock_users)
    monkeypatch.setattr(reaper, "_release_locks", check_restore_before_release)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", keep_open)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert restored_before_release
    assert all(restored_before_release)
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_stale_census_at_promote_keeps_only_that_item_and_preserves_batch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    stale = _scratch_dir(dispatch, "stale-census-at-promote")
    fresh = _scratch_dir(dispatch, "fresh-census-in-same-batch")
    _record(ledger, stale.name.removesuffix(".scratch"), ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, fresh.name.removesuffix(".scratch"), ended_at=NOW - dt.timedelta(days=10))
    census_calls: list[tuple[Path, ...]] = []

    def clear_census(paths, *, deadline=None, **_kwargs):
        census_calls.append(tuple(map(Path, paths)))
        return {os.path.abspath(path): (True, "") for path in paths}

    real_remove = reaper._remove_dispatch_scratch
    promotion_results: list[bool] = []
    original_max_age = reaper._DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS

    def stale_one_promotion(path, *args, **kwargs):
        if path.name.endswith(f"--{stale.name}"):
            monkeypatch.setattr(
                reaper, "_DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS", 0.0,
            )
            try:
                promotion_results.append(kwargs["before_tombstone"]())
            finally:
                monkeypatch.setattr(
                    reaper, "_DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS",
                    original_max_age,
                )
            return False
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", clear_census)
    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", stale_one_promotion)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert promotion_results == [False]
    assert stale.is_dir()
    assert not fresh.exists()
    assert len(census_calls) == 1
    assert report["scratch_kept_reasons"]["census_stale_at_promote"] == 1
    assert report["deleted_count"] == 1


@pytest.mark.parametrize("restore_site", ["inode_mismatch", "staged_stat_error"])
def test_early_staging_restores_are_exclusive_and_report_conflicts(
    tmp_path: Path, monkeypatch, restore_site: str,
) -> None:
    import goalflight_worktree_gc

    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, f"restore-{restore_site}")
    _record(
        ledger, scratch.name.removesuffix(".scratch"),
        ended_at=NOW - dt.timedelta(days=10),
    )
    (scratch / "payload").write_text("keep", encoding="utf-8")
    _set_tree_mtime(scratch, (NOW - dt.timedelta(hours=7)).timestamp())
    real_stat = os.stat
    staged_stat_calls = 0

    def inject_stage_failure(path, *args, **kwargs):
        nonlocal staged_stat_calls
        staged_path = (
            isinstance(path, str)
            and path.startswith(".scratch-staging-")
            and kwargs.get("dir_fd") is not None
        )
        if not staged_path:
            return real_stat(path, *args, **kwargs)
        staged_stat_calls += 1
        result = real_stat(path, *args, **kwargs)
        if staged_stat_calls != 2:
            return result
        if restore_site == "staged_stat_error":
            raise OSError("injected staged stat error")
        return type("ChangedStat", (), {
            "st_dev": result.st_dev,
            "st_ino": result.st_ino + 1,
        })()

    def collide_with_empty_directory(_source: Path, destination: Path) -> None:
        destination.mkdir(mode=0o700)
        raise FileExistsError(os.fspath(destination))

    monkeypatch.setattr(reaper.os, "stat", inject_stage_failure)
    monkeypatch.setattr(
        goalflight_worktree_gc, "_rename_exclusive", collide_with_empty_directory,
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    staged_paths = list(dispatch.glob(".scratch-staging-*"))
    assert len(staged_paths) == 1
    staged = staged_paths[0]
    assert scratch.is_dir()
    assert list(scratch.iterdir()) == []
    assert (staged / "payload").read_text(encoding="utf-8") == "keep"
    assert any(os.fspath(staged) in error for error in report["dispatch_gc"]["errors"])
    assert report["scratch_kept_reasons"]["changed_before_delete"] == 1
    assert sum(report["scratch_kept_reasons"].values()) == 1


def test_staging_recovery_import_error_keeps_and_reports(
    tmp_path: Path, monkeypatch,
) -> None:
    import builtins

    _homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "staging-import-error"
    scratch = _scratch_dir(dispatch, dispatch_id)
    root = scratch.lstat()
    staged = dispatch / (
        f".scratch-staging-{root.st_ino}-{time.time_ns()}-{os.getpid()}-"
        f"{time.monotonic_ns()}--{scratch.name}"
    )
    scratch.rename(staged)
    real_import = builtins.__import__

    def unavailable_helper(name, *args, **kwargs):
        if name == "goalflight_worktree_gc":
            raise ImportError("injected helper import failure")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", unavailable_helper)
    monkeypatch.setattr(reaper, "_lock_users", lambda *_args, **_kwargs: (set(), set()))
    monkeypatch.setattr(reaper, "_release_locks", lambda _fds: None)

    restored, conflicts, would_restore = reaper._recover_dispatch_scratch_staging(
        dispatch, {dispatch_id: {}}, deadline=None, apply=True,
    )

    assert not restored
    assert conflicts == [os.fspath(staged)]
    assert not would_restore
    assert staged.is_dir()
    assert not scratch.exists()


def test_batch_staging_import_error_keeps_and_reports(
    tmp_path: Path, monkeypatch,
) -> None:
    import builtins

    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "batch-staging-import-error"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    real_import = builtins.__import__
    import_failed = False

    def unavailable_helper_during_restore(name, *args, **kwargs):
        nonlocal import_failed
        if (
            name == "goalflight_worktree_gc"
            and not import_failed
            and any(dispatch.glob(".scratch-staging-*"))
        ):
            import_failed = True
            raise ImportError("injected helper import failure")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", unavailable_helper_during_restore)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (False, "lsof_hit") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    staged_paths = list(dispatch.glob(".scratch-staging-*"))
    assert import_failed
    assert len(staged_paths) == 1
    assert staged_paths[0].is_dir()
    assert not scratch.exists()
    assert any(
        os.fspath(staged_paths[0]) in error for error in report["dispatch_gc"]["errors"]
    )
    assert report["scratch_kept_reasons"]["open_file"] == 1
    assert sum(report["scratch_kept_reasons"].values()) == 1


def test_unverified_tombstone_restore_is_exclusive_and_reported(
    tmp_path: Path, monkeypatch,
) -> None:
    import goalflight_worktree_gc

    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    scratch = _scratch_dir(dispatch, "unverified-restore")
    (scratch / "payload").write_text("keep", encoding="utf-8")
    root = scratch.lstat()
    real_stat = os.stat
    fake_renamed_stat = False

    def mismatch_first_tombstone_stat(path, *args, **kwargs):
        nonlocal fake_renamed_stat
        result = real_stat(path, *args, **kwargs)
        if (
            not fake_renamed_stat
            and isinstance(path, str)
            and path.startswith(f".{scratch.name}.reaping-")
            and kwargs.get("dir_fd") is not None
        ):
            fake_renamed_stat = True
            return type("ChangedStat", (), {
                "st_dev": result.st_dev,
                "st_ino": result.st_ino + 1,
            })()
        return result

    def collide_with_empty_directory(_source: Path, destination: Path) -> None:
        destination.mkdir(mode=0o700)
        raise FileExistsError(os.fspath(destination))

    monkeypatch.setattr(reaper.os, "stat", mismatch_first_tombstone_stat)
    monkeypatch.setattr(
        goalflight_worktree_gc, "_rename_exclusive", collide_with_empty_directory,
    )

    removed = reaper._remove_dispatch_scratch(
        scratch, dispatch, root,
    )

    tombstones = list(dispatch.glob(f".{scratch.name}.reaping-*"))
    assert not removed
    assert fake_renamed_stat
    assert scratch.is_dir() and list(scratch.iterdir()) == []
    assert len(tombstones) == 1
    assert (tombstones[0] / "payload").read_text(encoding="utf-8") == "keep"


def test_production_staging_alias_is_censused_before_aged_tombstone_delete(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(
        dispatch, "failed-tombstone-restore", files={"payload": b"keep"},
    )
    _record(ledger, "failed-tombstone-restore", ended_at=NOW - dt.timedelta(days=10))
    created_ns = int(
        (NOW - dt.timedelta(minutes=11)).timestamp() * 1_000_000_000
    )
    monkeypatch.setattr(reaper.time, "time_ns", lambda: created_ns)
    monkeypatch.setattr(reaper, "_remove_directory_contents", lambda *_args, **_kwargs: False)
    real_remove = reaper._remove_dispatch_scratch
    staging_paths: list[Path] = []
    held_files = []

    def stop_after_production_promotion(path, *args, **kwargs):
        if path.name.startswith(".scratch-staging-"):
            staging_paths.append(path)
            held_files.append((path / "payload").open("rb"))
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", stop_after_production_promotion)
    first_report = _run(homes, ledger, dispatch, pidfiles, delete=True)
    tombstones = [path for path in dispatch.iterdir() if ".scratch.reaping-" in path.name]
    assert len(tombstones) == 1
    assert first_report["scratch_deleted_count"] == 0
    assert staging_paths and not staging_paths[0].exists()
    assert held_files[0].read() == b"keep"

    census_paths = []

    def open_tombstone(paths, *, deadline=None, eligible_for_platform_eperm=None, **_kwargs):
        census_paths.extend(paths)
        assert staging_paths[0] in paths
        assert eligible_for_platform_eperm is not None
        assert eligible_for_platform_eperm[os.path.abspath(staging_paths[0])] is True
        return {
            os.path.abspath(path): (
                path != staging_paths[0], "lsof_hit" if path == staging_paths[0] else "",
            )
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", open_tombstone)
    try:
        report = _run(homes, ledger, dispatch, pidfiles, delete=True)

        assert tombstones[0] in census_paths
        assert scratch in census_paths
        assert staging_paths[0] in census_paths
        assert tombstones[0].is_dir()
        assert (tombstones[0] / "payload").read_text(encoding="utf-8") == "keep"
        assert report["scratch_kept_reasons"]["open_file"] == 1
    finally:
        held_files[0].close()


def test_scratch_staging_conflict_is_reported_and_never_removed(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(
        dispatch, "staging-conflict", idle=dt.timedelta(hours=1),
    )
    _record(ledger, "staging-conflict", ended_at=NOW - dt.timedelta(days=10))
    root = scratch.lstat()
    staged = dispatch / (
        f".scratch-staging-{root.st_ino}-{time.time_ns()}-{os.getpid()}-"
        f"{time.monotonic_ns()}--{scratch.name}"
    )
    scratch.rename(staged)
    scratch.mkdir(mode=0o700)
    (scratch / "newer").write_bytes(b"keep original")
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert staged.is_dir()
    assert scratch.is_dir()
    assert any(
        os.fspath(staged) in error for error in report["dispatch_gc"]["errors"]
    )
    assert report["scratch_kept_reasons"]["staging_restore_conflict"] == 1


def test_scratch_restore_collision_during_batch_is_reported_and_preserved(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "batch-staging-conflict"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))

    def create_original_during_census(paths, *, deadline=None, **_kwargs):
        if any(path.name.startswith(".scratch-staging-") for path in paths):
            scratch.mkdir(mode=0o700)
            (scratch / "newer").write_bytes(b"keep original")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", create_original_during_census,
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    staged = list(dispatch.glob(".scratch-staging-*"))
    assert len(staged) == 1
    assert staged[0].is_dir()
    assert scratch.is_dir()
    assert any(os.fspath(staged[0]) in error for error in report["dispatch_gc"]["errors"])
    assert report["scratch_kept_reasons"]["changed_before_delete"] == 1
    assert sum(report["scratch_kept_reasons"].values()) == 1


def test_scratch_census_matches_open_original_path_after_staging(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "open-original-path"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    census_paths = []

    def original_path_open(paths, *, deadline=None, **_kwargs):
        census_paths.extend(paths)
        return {
            os.path.abspath(path): (
                path != scratch, "lsof_hit" if path == scratch else "",
            )
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", original_path_open)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert scratch in census_paths
    assert any(path.name.startswith(".scratch-staging-") for path in census_paths)
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1


def test_scratch_census_aged_during_lock_refresh_keeps_before_tombstone(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "census-aged-under-lock-refresh"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    real_monotonic = reaper.time.monotonic
    clock_offset = [0.0]
    monkeypatch.setattr(
        reaper.time, "monotonic", lambda: real_monotonic() + clock_offset[0],
    )
    real_lock_snapshot = reaper._resume_lock_path_snapshot
    lock_snapshot_calls = 0

    def age_census_during_final_lock_refresh(records_by_id, ids, **kwargs):
        nonlocal lock_snapshot_calls
        if ids == {dispatch_id}:
            lock_snapshot_calls += 1
        result = real_lock_snapshot(records_by_id, ids, **kwargs)
        if ids == {dispatch_id} and lock_snapshot_calls in {1, 2}:
            # The staging census runs after the first snapshot. Keep that
            # snapshot just old enough to trigger a final refresh, then make
            # the refresh itself consume the remaining census freshness.
            if lock_snapshot_calls == 1:
                clock_offset[0] += 0.2
                snapshot, captured_at = result
                return snapshot, captured_at - 0.2
            clock_offset[0] += 0.5
        return result

    census_calls = []

    def census(paths, *, deadline=None, **_kwargs):
        batch = tuple(paths)
        if any(path.name.startswith(".scratch-staging-") for path in batch):
            census_calls.append(batch)
            if len(census_calls) == 1:
                clock_offset[0] += (
                    reaper._DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS - 0.3
                )
                os.utime(ledger, None)
        return {os.path.abspath(path): (True, "") for path in batch}

    monkeypatch.setattr(reaper, "_resume_lock_path_snapshot", age_census_during_final_lock_refresh)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(census_calls) == 1, {
        "lock_snapshot_calls": lock_snapshot_calls,
        "scratch_kept_reasons": report["scratch_kept_reasons"],
        "scratch_deleted_count": report["scratch_deleted_count"],
    }
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["census_stale_at_promote"] == 1


def test_pin_added_after_shared_scan_keeps_tail_before_unlink(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "late-pinned-tail"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(tail, (old, old))
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda *_args, **_kwargs: False,
    )

    def pin_before_unlink(
        path, _dispatch_dir, *, before_compress=None, before_unlink,
        before_delete=None,
    ):
        if before_compress is not None:
            before_compress()
        (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
            f"{dispatch_id}\n", encoding="utf-8",
        )
        before_unlink()
        if before_delete is not None:
            before_delete()
        path.unlink()
        return 0

    monkeypatch.setattr(reaper, "_compress_dispatch_tail", pin_before_unlink)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True, tail_days=0)

    assert tail.is_file()
    assert report["dispatch_gc"]["classes"]["skipped_pinned"]["count"] == 1
    assert report["kept_reasons"]["keep_ref_or_pin_file"] == 1


def test_pin_repo_unreadable_during_delete_refresh_keeps_artifact(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "pin-repo-unreadable-during-refresh"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    artifact = dispatch / f"{dispatch_id}.log"
    artifact.write_bytes(b"protected artifact")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(artifact, (old, old))
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    pin_scan_calls = 0

    def pin_repo_readable_then_unreadable(_dispatch_dir, records, **_kwargs):
        nonlocal pin_scan_calls
        pin_scan_calls += 1
        if pin_scan_calls == 1:
            return set(), [], set()
        return set(), ["project root stat failed during pin refresh"], {dispatch_id}

    monkeypatch.setattr(reaper, "_dispatch_gc_pins", pin_repo_readable_then_unreadable)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert pin_scan_calls >= 2
    assert artifact.is_file()
    assert report["kept_reasons"]["project_root_unreadable"] == 1


def test_apply_deletes_scratch_and_home_candidates_with_per_home_censuses(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch_paths = []
    home_paths = []
    for index in range(35):
        dispatch_id = f"throughput-scratch-{index:02d}"
        scratch_paths.append(_scratch_dir(dispatch, dispatch_id))
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    for index in range(17):
        home = _home(homes, f"throughput-home-{index:02d}")
        home_paths.append(home)
        _record(
            ledger, home.name, engine="codex",
            codex_session_id=f"00000000-0000-0000-0000-{index:012d}",
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
        _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())

    scratch_censuses = []
    home_censuses = []

    def census(paths, *, deadline=None, **_kwargs):
        batch = tuple(paths)
        if any(path.name.startswith(".scratch-staging-") for path in batch):
            staged = [path for path in batch if path.name.startswith(".scratch-staging-")]
            scratch_censuses.append(tuple(staged))
            assert staged
            for path in staged:
                assert not (dispatch / path.name.partition("--")[2]).exists()
        return {os.path.abspath(path): (True, "") for path in paths}

    def home_census(paths, **_kwargs):
        batch = tuple(Path(path) for path in paths)
        home_censuses.append(batch)
        return {os.path.abspath(path): (True, "") for path in batch}

    def final_home_census(paths, **_kwargs):
        batch = tuple(Path(path) for path in paths)
        home_censuses.append(batch)
        quarantined = [path for path in batch if path.name.startswith(".reaping-")]
        assert quarantined
        assert len(quarantined) == len(batch) // 2
        for quarantine in quarantined:
            original = next(
                home for home in home_paths
                if quarantine.name.startswith(f".reaping-{home.name}-")
            )
            assert quarantine.is_dir()
            assert not original.exists()
        return {os.path.abspath(path): (True, "") for path in batch}, ""

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(reaper, "_home_process_snapshot", home_census)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", final_home_census)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead, delete=True,
        dispatch_gc_apply=True, deadline=time.monotonic() + 900.0,
        include_housekeeping=True,
        phase_slices={"home": 300.0, "deletion": 50.0},
    )

    assert report["deleted_count"] == (
        len(scratch_paths) + report["codex_home_maintenance"]["deleted_count"]
    )
    assert all(not path.exists() for path in scratch_paths)
    assert report["codex_home_maintenance"]["deleted_count"] == len(home_paths)
    assert all(not path.exists() for path in home_paths)
    assert [len(batch) for batch in scratch_censuses] == [32, 3]
    home_classifications = [
        batch for batch in home_censuses
        if all(not path.name.startswith(".") for path in batch)
    ]
    home_final_censuses = [
        batch for batch in home_censuses
        if any(path.name.startswith(".") for path in batch)
    ]
    assert [len(batch) for batch in home_classifications] == [1] * len(home_paths)
    assert [len(batch) for batch in home_final_censuses] == [2] * len(home_paths)


def test_deletion_snapshots_are_shared_until_freshness_expires(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    log_paths = []
    tail_paths = []
    old = (NOW - dt.timedelta(days=8)).timestamp()
    for index in range(4):
        dispatch_id = f"snapshot-batch-owner-{index}"
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=8))
        log_path = dispatch / f"{dispatch_id}.log"
        log_path.write_bytes(b"log-data")
        os.utime(log_path, (old, old))
        log_paths.append(log_path)
        tail_path = dispatch / f"{dispatch_id}.tail"
        tail_path.write_bytes(b"tail-data")
        os.utime(tail_path, (old, old))
        tail_paths.append(tail_path)

    identity_calls = []
    process_calls = []
    pin_calls = []
    real_identity_snapshot = reaper._sweep_identity_snapshot_probe

    def count_identity(records, probe, **kwargs):
        identity_calls.append(tuple(row.get("dispatch_id") for row in records))
        return real_identity_snapshot(records, probe, **kwargs)

    monkeypatch.setattr(reaper, "_sweep_identity_snapshot_probe", count_identity)
    monkeypatch.setattr(
        reaper, "_dispatch_process_snapshot",
        lambda records: process_calls.append(tuple(row.get("dispatch_id") for row in records)) or [],
    )
    monkeypatch.setattr(
        reaper, "_dispatch_gc_pins",
        lambda _dispatch, _records, **_kwargs: pin_calls.append(True) or (set(), [], set()),
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=True, tail_days=0)

    assert all(not path.exists() for path in log_paths + tail_paths), (
        report["deletion_stop_reason"], report["kept_reasons"],
        report["dispatch_gc"]["classes"], report["dispatch_gc"]["errors"],
    )
    assert report["deletion_stop_reason"] == "queue_empty"
    # Identity/process snapshots are shared; pins refresh at each delete gate.
    assert len(identity_calls) == 2
    assert len(process_calls) == 2
    assert len(pin_calls) == 9


def test_deletion_deadline_reports_remaining_count_and_bytes(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "deadline-remaining-log"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=8))
    artifact = dispatch / f"{dispatch_id}.log"
    artifact.write_bytes(b"remains until deletion phase")
    old = (NOW - dt.timedelta(days=8)).timestamp()
    os.utime(artifact, (old, old))

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead, delete=True,
        dispatch_gc_apply=True, deadline=time.monotonic() + 900.0,
        phase_slices={"deletion": 0.0},
    )

    assert report["deletion_stop_reason"] == "deadline"
    assert report["deletion_remaining_count"] == 1
    assert report["deletion_remaining_bytes"] > 0
    assert artifact.is_file()

    monkeypatch.setattr(
        reaper, "run_retention_sweep",
        lambda **_kwargs: {
            "ran": True, "artifacts": report, "trace_buckets": 0,
            "snapshots": 0, "worktree_gc": 0,
            "worktree_gc_removals": [], "read_only_pools": 0,
            "copy_on_write": {
                "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
            },
            "copy_on_write_reasons": {}, "cleanup_errors": [],
        },
    )
    assert reaper.main(["--apply", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["deletion_stop_reason"] == "deadline"
    assert payload["deletion_remaining_count"] == 1
    assert payload["deletion_remaining_bytes"] > 0


def test_scratch_refreshes_and_deletes_later_item_when_census_is_clear(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-slow-delete")
    later = _scratch_dir(dispatch, "b-opens-later")
    _record(ledger, "a-slow-delete", ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "b-opens-later", ended_at=NOW - dt.timedelta(days=5))
    clock = [10.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    calls = []

    def census(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        return {os.path.abspath(path): (True, "") for path in paths}

    remove = reaper._remove_dispatch_scratch

    def slow_remove(path, *args, **kwargs):
        removed = remove(path, *args, **kwargs)
        if path.name.startswith(".scratch-staging-") and path.name.endswith(
            "--a-slow-delete.scratch",
        ):
            clock[0] += 20.1
        return removed

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", slow_remove)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert [len(batch) for batch in calls] == [4, 2]
    assert not first.exists()
    assert not later.exists()
    assert report["deleted_count"] == 2


def test_scratch_deadline_after_between_item_refresh_restores_remaining_batch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-deadline-first")
    later = _scratch_dir(dispatch, "b-deadline-after-refresh")
    for dispatch_id in ("a-deadline-first", "b-deadline-after-refresh"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    clock = [1.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    census_calls = []

    def census(paths, *, deadline=None, **_kwargs):
        census_calls.append(tuple(paths))
        if len(census_calls) == 2:
            clock[0] = 41.0
        return {os.path.abspath(path): (True, "") for path in paths}

    remove = reaper._remove_dispatch_scratch

    def slow_first_remove(path, *args, **kwargs):
        removed = remove(path, *args, **kwargs)
        if path.name.startswith(".scratch-staging-") and path.name.endswith(
            "--a-deadline-first.scratch",
        ):
            clock[0] = 22.0
        return removed

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", slow_first_remove)
    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True, deadline=40.0,
    )

    assert [len(batch) for batch in census_calls] == [4, 2]
    assert not first.exists()
    assert later.is_dir()
    assert not list(dispatch.glob(".scratch-staging-*"))
    assert report["deleted_count"] == 1
    assert report["scratch_kept_reasons"]["sweep_deadline"] == 1


def test_scratch_revalidates_each_candidate_after_batch_evidence_refresh(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-first-prepared")
    second = _scratch_dir(dispatch, "b-second-prepared")
    for dispatch_id in ("a-first-prepared", "b-second-prepared"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    census_calls = []

    def publish_child_during_lsof(paths, *, deadline=None, **_kwargs):
        census_calls.append(tuple(paths))
        _record(
            ledger, "child-of-second-prepared", state="complete",
            parent_dispatch_id="b-second-prepared",
        )
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", publish_child_during_lsof,
    )
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(census_calls) == 1
    assert {
        path.name.partition("--")[2] if path.name.startswith(".scratch-staging-")
        else path.name
        for path in census_calls[0]
    } == {first.name, second.name}
    assert not first.exists()
    assert second.is_dir()
    assert report["scratch_kept_reasons"]["eligibility_changed"] == 1
    assert report["scratch_step_timings"]["identity_snapshot"]["count"] == 2


def test_scratch_keeps_candidate_when_evidence_refresh_ages_lsof_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "slow-evidence-refresh")
    _record(ledger, "slow-evidence-refresh", ended_at=NOW - dt.timedelta(days=5))
    clock = [10.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    census_calls = []
    capture = reaper._capture_scratch_batch_evidence
    capture_calls = []

    def publish_unrelated_record(paths, *, deadline=None, **_kwargs):
        census_calls.append(tuple(paths))
        clock[0] += 15.0
        _record(ledger, "unrelated-during-census", ended_at=NOW - dt.timedelta(days=5))
        return {os.path.abspath(path): (True, "") for path in paths}

    def slow_second_capture(*args, **kwargs):
        result = capture(*args, **kwargs)
        capture_calls.append(True)
        if len(capture_calls) == 2:
            clock[0] += 6.0
        return result

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", publish_unrelated_record,
    )
    monkeypatch.setattr(reaper, "_capture_scratch_batch_evidence", slow_second_capture)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(census_calls) == 1
    assert any(
        path.name.startswith(".scratch-staging-")
        and path.name.endswith("--slow-evidence-refresh.scratch")
        for path in census_calls[0]
    )
    assert len(capture_calls) == 2
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["lsof_timeout"] == 1


def test_scratch_keeps_candidate_when_fresh_lsof_census_takes_over_twenty_seconds(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "slow-census")
    _record(ledger, "slow-census", ended_at=NOW - dt.timedelta(days=5))
    clock = [10.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    calls = []

    def slow_census(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        clock[0] += 21.0
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", slow_census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(calls) == 1
    assert any(
        path.name.startswith(".scratch-staging-")
        and path.name.endswith("--slow-census.scratch")
        for path in calls[0]
    )
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["lsof_timeout"] == 1


def test_slow_scratch_census_fails_only_its_batch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-slow-batch")
    later = _scratch_dir(dispatch, "b-later-batch")
    for dispatch_id in ("a-slow-batch", "b-later-batch"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(reaper, "_DISPATCH_SCRATCH_DELETE_BATCH_SIZE", 1)
    clock = [10.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    calls = []

    def census(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        if any(
            path.name.startswith(".scratch-staging-")
            and path.name.endswith("--a-slow-batch.scratch")
            for path in paths
        ):
            clock[0] += reaper._DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS + 1
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(calls) == 2
    assert any(
        path.name.startswith(".scratch-staging-")
        and path.name.endswith("--b-later-batch.scratch")
        for path in calls[1]
    )
    assert first.is_dir()
    assert not later.exists()
    assert report["scratch_kept_reasons"]["lsof_timeout"] == 1


def test_scratch_refresh_open_file_keeps_later_item(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-first-delete")
    later = _scratch_dir(dispatch, "b-open-on-refresh")
    for dispatch_id in ("a-first-delete", "b-open-on-refresh"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    clock = [1.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    calls = []

    def census(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        clear = len(calls) == 1
        return {
            os.path.abspath(path): (clear, "" if clear else "lsof_hit")
            for path in paths
        }

    remove = reaper._remove_dispatch_scratch

    def slow_remove(path, *args, **kwargs):
        removed = remove(path, *args, **kwargs)
        if path.name.startswith(".scratch-staging-") and path.name.endswith(
            "--a-first-delete.scratch",
        ):
            clock[0] = 22.0
        return removed

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", slow_remove)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert [len(batch) for batch in calls] == [4, 2]
    assert any(
        path.name.startswith(".scratch-staging-")
        and path.name.endswith("--b-open-on-refresh.scratch")
        for path in calls[1]
    )
    assert not first.exists()
    assert later.is_dir()
    assert report["scratch_kept_reasons"]["open_file"] == 1
    assert report["deleted_count"] == 1


def test_preparation_exception_releases_previously_prepared_locks(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id in ("a-prepared-before-error", "b-error-during-prepare"):
        _scratch_dir(dispatch, dispatch_id)
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    acquired_fds = []
    released_fds = []
    release_locks = reaper._release_locks
    real_liveness = reaper._dispatch_delete_liveness

    def lock_users(_ids, _locks, _held=None):
        fd = os.open(os.devnull, os.O_RDONLY)
        acquired_fds.append(fd)
        return [fd], set()

    def track_release(fds):
        released_fds.extend(fds)
        release_locks(fds)

    def liveness(ids, *args, **kwargs):
        if "b-error-during-prepare" in ids:
            raise RuntimeError("preparation failed")
        return real_liveness(ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_lock_users", lock_users)
    monkeypatch.setattr(reaper, "_release_locks", track_release)
    monkeypatch.setattr(reaper, "_dispatch_delete_liveness", liveness)
    with pytest.raises(RuntimeError, match="preparation failed"):
        _run(_homes, ledger, dispatch, _pidfiles, delete=True)

    assert sorted(released_fds) == sorted(acquired_fds)


def test_scratch_sweep_reaches_eligible_candidates_after_blocked_head(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for index in range(3_000):
        dispatch_id = f"throughput-{index:04d}"
        _scratch_dir(dispatch, dispatch_id)
        fields = {"unharvested_work": True} if index < 1_000 else {}
        _record(
            ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5),
            **fields,
        )
    census_calls = []

    def census(batch, *, deadline=None, **_kwargs):
        census_calls.append(tuple(batch))
        return {os.path.abspath(path): (True, "") for path in batch}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert report["deleted_count"] == 2_000
    assert sum(len(batch) for batch in census_calls) == 4_000
    assert len(census_calls) == 63
    assert (dispatch / "throughput-0000.scratch").is_dir()
    assert not (dispatch / "throughput-2999.scratch").exists()
    # These fixtures are empty directories with no allocated payload blocks.
    assert report["deleted_allocated_bytes"] == 0


def test_scratch_without_hostname_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, "hostname-missing")
    record = _record(ledger, "hostname-missing", ended_at=NOW - dt.timedelta(days=5))
    record.pop("hostname")
    (ledger / "hostname-missing.json").write_text(json.dumps(record), encoding="utf-8")

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["hostname_unknown"] == 1


@pytest.mark.parametrize("cursor_error", ["unicode", "parse"])
def test_corrupt_cursor_restarts_at_first_candidate(
    tmp_path: Path, monkeypatch, cursor_error: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    first = _scratch_dir(dispatch, "a-cursor-first")
    second = _scratch_dir(dispatch, "b-cursor-second")
    for dispatch_id in ("a-cursor-first", "b-cursor-second"):
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    cursor_path = tmp_path / "machine-state" / "dispatch-scratch-retention.cursor"
    cursor_path.write_bytes(b"\xff")
    read_text = Path.read_text

    def read_cursor(path, *args, **kwargs):
        if path == cursor_path:
            if cursor_error == "unicode":
                raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid byte")
            raise ValueError("invalid cursor")
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_cursor)
    monkeypatch.setattr(reaper, "_DISPATCH_SCRATCH_DELETE_BATCH_SIZE", 1)
    calls = []

    def keep_open(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        return {os.path.abspath(path): (False, "lsof_hit") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", keep_open)
    _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert len(calls[0]) == 2
    assert any(
        path.name.startswith(".scratch-staging-")
        and path.name.endswith("--a-cursor-first.scratch")
        for path in calls[0]
    )
    assert first.is_dir() and second.is_dir()


@pytest.mark.parametrize("exit_mode", ["deadline", "exception"])
def test_prepared_batch_releases_every_lock_on_exit(
    tmp_path: Path, monkeypatch, exit_mode: str,
) -> None:
    _homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for dispatch_id in ("a-prepared", "b-prepared"):
        _scratch_dir(dispatch, dispatch_id)
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    clock = [1.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    acquired_fds = []
    released_fds = []
    release_locks = reaper._release_locks

    def lock_users(_ids, _locks, _held=None):
        fd = os.open(os.devnull, os.O_RDONLY)
        acquired_fds.append(fd)
        return [fd], set()

    def track_release(fds):
        released_fds.extend(fds)
        release_locks(fds)

    def census(_paths, *, deadline=None, **_kwargs):
        if exit_mode == "exception":
            raise RuntimeError("census failed")
        clock[0] = 6.0
        return {}

    monkeypatch.setattr(reaper, "_lock_users", lock_users)
    monkeypatch.setattr(reaper, "_release_locks", track_release)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    if exit_mode == "exception":
        with pytest.raises(RuntimeError, match="census failed"):
            _run(_homes, ledger, dispatch, _pidfiles, delete=True)
    else:
        report = _run(_homes, ledger, dispatch, _pidfiles, delete=True, deadline=5.0)
        assert report["scratch_kept_reasons"]["sweep_deadline"] == 1

    assert sorted(released_fds) == sorted(acquired_fds)


@pytest.mark.parametrize(
    ("free_bytes", "eligible", "idle_seconds"),
    [
        (reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES - 1, True, 3600),
        (reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES + 1, False, 6 * 3600),
    ],
)
def test_terminal_scratch_floor_selects_idle_threshold(
    tmp_path: Path, monkeypatch, free_bytes: int, eligible: bool, idle_seconds: int
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "floor-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(hours=2))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(
        reaper.shutil, "disk_usage", lambda _path: SimpleNamespace(free=free_bytes),
    )

    report = _run(homes, ledger, dispatch, pidfiles, delete=False, scratch_days=0)

    assert scratch.is_dir()
    assert report["scratch_low_space"] is eligible
    assert report["scratch_minimum_idle_seconds"] == idle_seconds
    assert report["scratch_eligible_count"] == 1
    assert report["scratch_would_delete_count"] == int(eligible)
    assert report["scratch_deleted_count"] == 0


def test_scratch_retention_floor_exceeds_dispatch_pause_floor() -> None:
    assert (
        reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES
        == reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
    )
    assert (
        reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
        == 50_000_000_000
    )
    assert goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES == 10_000_000_000
    assert (
        reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
        >= goalflight_dispatch.DISK_FREE_SPACE_FLOOR_BYTES
    )


def test_terminal_scratch_size_warning_does_not_block_deletion(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "large-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, files={"marker": b"larger than warning"})
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(reaper, "DISPATCH_SCRATCH_SIZE_WARNING_BYTES", 1)

    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert scratch.is_dir()
    assert report["scratch_size_warnings"][dispatch_id] > 1
    assert report["scratch_eligible_count"] == 1
    assert report["scratch_would_delete_count"] == 1
    assert report["scratch_deleted_count"] == 0


def test_terminal_scratch_rechecks_references_after_lsof(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "reference-added-during-lsof"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))

    def lsof(paths, *, deadline=None, **_kwargs):
        _record(ledger, "new-running-child", state="running", parent_dispatch_id=dispatch_id)
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", lsof)
    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["eligibility_changed"] == 1


def test_terminal_scratch_final_liveness_gate_keeps_live_worker(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "worker-live-during-lsof"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    def becomes_live(_record):
        return True, "live"

    report = _run(homes, ledger, dispatch, pidfiles, probe=becomes_live)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["live_worker"] == 1


def test_terminal_scratch_rechecks_references_after_identity_probe(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "reference-added-during-identity-probe"
    scratch = _scratch_dir(dispatch, dispatch_id)
    parent = _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    assert "engine" not in parent
    probe_calls = 0
    original_probe = reaper._identity_snapshot_probe

    def lsof(paths, *, deadline=None, **_kwargs):
        return {os.path.abspath(path): (True, "") for path in paths}

    def publish_during_probe(records, probe, *, deadline=None):
        nonlocal probe_calls
        probe_calls += 1
        result = original_probe(records, probe, deadline=deadline)
        if probe_calls == 1:
            _record(
                ledger, "probe-running-child", state="running",
                parent_dispatch_id=dispatch_id,
            )
        return result

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", lsof)
    monkeypatch.setattr(reaper, "_identity_snapshot_probe", publish_during_probe)
    report = _run(homes, ledger, dispatch, pidfiles)

    assert probe_calls >= 2
    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["eligibility_changed"] == 1


def test_terminal_scratch_identity_probe_timeout_keeps_candidate(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "identity-probe-timeout"
    scratch = _scratch_dir(dispatch, dispatch_id)
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    def time_out_probe(*_args, **_kwargs):
        raise subprocess.TimeoutExpired(["ps"], 30)

    monkeypatch.setattr(reaper, "_identity_snapshot_probe", time_out_probe)
    _artifacts, report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW,
        identity_probe=reaper.goalflight_ledger.identity_matches, delete=True,
    )

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"]["identity_probe_timeout"] == 1


def test_unreadable_post_lsof_ledger_keeps_candidates_and_continues_sweep(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    scratch_dirs = []
    for dispatch_id in ("partial-ledger-one", "partial-ledger-two"):
        scratch_dirs.append(_scratch_dir(dispatch, dispatch_id))
        _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    tail = dispatch / "tail-owner.tail"
    tail.write_text("tail", encoding="utf-8")
    _record(ledger, "tail-owner", ended_at=NOW - dt.timedelta(days=2))

    def lsof(paths, *, deadline=None, **_kwargs):
        (ledger / "partial.json").write_text("{", encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", lsof)
    report = _run(homes, ledger, dispatch, pidfiles)

    assert all(path.is_dir() for path in scratch_dirs)
    assert report["scratch_kept_reasons"].get("eligibility_changed", 0) + report["scratch_kept_reasons"].get("ledger_unreadable", 0) == 2
    assert report["mode"] == "delete"
    assert tail.is_file()
    # The two aged scratch rows reach the final gate; only the two-day tail is
    # classified recent by the separate dispatch artifact age policy.
    assert report["dispatch_gc"]["classes"]["skipped_recent"]["count"] == 1


@pytest.mark.parametrize(
    ("limit_name", "limit_value", "reason"),
    [
        ("DISPATCH_SCRATCH_WALK_MAX_ENTRIES", 1, "walk_entry_limit"),
        ("DISPATCH_SCRATCH_WALK_TIMEOUT_SECONDS", 0, "walk_timeout"),
    ],
)
def test_terminal_scratch_keeps_directory_when_scan_limit_is_reached(
    tmp_path: Path, monkeypatch, limit_name: str, limit_value: int | float,
    reason: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "bounded-walk-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, files={"marker": b"file"})
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    monkeypatch.setattr(reaper, limit_name, limit_value)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert report["scratch_kept_reasons"][reason] == 1


def test_terminal_scratch_tree_is_walked_once_per_sweep(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "single-walk-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(hours=5))
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    original_walk = reaper._directory_tree_safe
    scratch_walks = []

    def observe_walk(directory_fd, **kwargs):
        scratch_walks.append(directory_fd)
        return original_walk(directory_fd, **kwargs)

    monkeypatch.setattr(reaper, "_directory_tree_safe", observe_walk)
    report = _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert scratch.is_dir()
    assert report["scratch_eligible_count"] == 1
    assert report["scratch_would_delete_count"] == 0
    assert report["scratch_deleted_count"] == 0
    assert len(scratch_walks) == 1


@pytest.mark.parametrize("probe_error", [None, PermissionError("probe denied")])
def test_dispatch_scratch_is_kept_while_worker_group_may_be_alive(
    tmp_path: Path, monkeypatch, probe_error: Exception | None
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "live-scratch-worker"
    scratch = _scratch_dir(
        dispatch, dispatch_id, files={"browser-profile": b"still in use"},
    )
    _record(ledger, dispatch_id, worker_pgid=4343)
    killpg_calls = []

    def group_alive(pgid, sig):
        killpg_calls.append((pgid, sig))
        if probe_error is not None:
            raise probe_error

    monkeypatch.setattr(reaper.os, "killpg", group_alive)

    _run(homes, ledger, dispatch, pidfiles)

    assert scratch.is_dir()
    assert killpg_calls == []


def test_legacy_claude_scratch_requires_one_old_owner_and_clear_lsof(
    tmp_path: Path, monkeypatch
) -> None:
    process_snapshot = reaper._legacy_scratch_process_snapshot
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", process_snapshot)
    legacy_root = reaper._legacy_claude_scratch_dir()
    old = legacy_root / "task-old-owner"
    old.mkdir()
    (old / "checkout-marker").write_bytes(b"old" * 256)
    old_bytes = reaper.allocated_tree_bytes(old)
    _record(ledger, "old-owner")

    young = legacy_root / "task-young-owner"
    young.mkdir()
    _record(ledger, "young-owner", ended_at=NOW - dt.timedelta(hours=23))
    live = legacy_root / "task-live-owner"
    live.mkdir()
    _record(ledger, "live-owner")

    ambiguous = legacy_root / "prefix-double-owner"
    ambiguous.mkdir()
    _record(ledger, "double-owner")
    _record(ledger, "prefix-double-owner")

    unmapped = legacy_root / "unmapped-scratch"
    unmapped.mkdir()
    project_bucket = legacy_root / "-Users-project-path"
    project_bucket.mkdir()
    file_path = legacy_root / "file-owner"
    file_path.write_text("not a directory", encoding="utf-8")
    _record(ledger, "file-owner")
    lsof_hit = legacy_root / "task-lsof-owner"
    lsof_hit.mkdir()
    _record(ledger, "lsof-owner")

    real_run = reaper.subprocess.run
    lsof_calls = []
    lsof_timeouts = []

    def fixture_lsof(argv, **kwargs):
        if argv[0] == "lsof":
            lsof_calls.append(argv)
            lsof_timeouts.append(kwargs.get("timeout"))
            output = f"p123\0cPython\0\nfcwd\0tDIR\0n{lsof_hit}\0\n"
            return subprocess.CompletedProcess(argv, 0, output, "")
        return real_run(argv, **kwargs)

    monkeypatch.setattr(reaper.subprocess, "run", fixture_lsof)

    def probe(record):
        return (True, "live") if record["dispatch_id"] == "live-owner" else _dead(record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe)

    # Legacy scratch is report-only until its census is gated per candidate.
    assert old.is_dir()
    assert report["legacy_deleted_count"] == 0
    assert report["legacy_would_delete_count"] == 2
    assert report["legacy_would_delete_bytes"] == (
        old_bytes + reaper.allocated_tree_bytes(lsof_hit)
    )
    assert young.is_dir() and live.is_dir() and ambiguous.is_dir()
    assert unmapped.is_dir() and project_bucket.is_dir() and file_path.is_file()
    assert lsof_hit.is_dir()
    for reason in (
        "inside_minimum_age", "live_worker", "multiple_owners", "unmapped",
        "project_path_bucket", "not_directory",
    ):
        assert report["legacy_kept_reasons"][reason] == 1
    assert lsof_calls == []
    assert lsof_timeouts == []


def test_legacy_scratch_keeps_unharvested_work_from_final_record(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-unharvested-owner"
    legacy.mkdir()
    (legacy / "checkout-marker").write_text("unreported work", encoding="utf-8")
    _record(
        ledger, "unharvested-owner", ended_at=NOW - dt.timedelta(days=5),
        unharvested_work=True,
    )
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_deleted_count"] == 0
    assert report["legacy_would_delete_count"] == 0
    assert report["legacy_kept_reasons"]["unharvested_work"] == 1


def test_sweep_keeps_live_recent_and_unknown_and_deletes_terminal_old(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    live = _home(homes, "live-owner")
    recent = _home(homes, "recent-owner")
    old = _home(homes, "old-owner")
    unknown = _home(homes, "unknown-owner")
    _record(ledger, "live-owner")
    _record(ledger, "recent-owner", ended_at=NOW - dt.timedelta(hours=1))
    _record(ledger, "old-owner")
    old_scratch = reaper._legacy_claude_scratch_dir() / "old-owner"
    old_scratch.mkdir()
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    def probe(record):
        return (True, "live") if record["dispatch_id"] == "live-owner" else _dead(record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe)

    assert live.is_dir() and recent.is_dir() and unknown.is_dir()
    assert old.is_dir() and old_scratch.is_dir()
    assert report["eligible_count"] == 1
    assert report["deleted_count"] == 0
    assert report["legacy_eligible_count"] == 1
    assert report["legacy_deleted_count"] == 0
    assert report["legacy_would_delete_count"] == 1
    assert report["kept_reasons"]["live_worker"] == 1
    assert report["kept_reasons"]["inside_minimum_age"] == 1


@pytest.mark.parametrize(
    "output",
    [
        pytest.param("p123\0cPython\0\nf0\0tREG\0n/tmp/file\0", id="truncated"),
        pytest.param(
            "p123\0cPython\0\nf0\0n/tmp/file\0tREG\0\n",
            id="malformed-field-order",
        ),
        pytest.param(
            "p123\0cPython\0\nfNOFD\0tNOFD\0n/proc/123/fd: Permission denied\0\n",
            id="nofd-permission-denied",
        ),
        pytest.param(
            "p123\0cPython\0\nf0\0nPermission denied\0\n",
            id="unresolved-permission-denied",
        ),
        pytest.param(
            "p123\0cPython\0\nf0\0tVNODE\0nno more information\0\n",
            id="vnode-no-more-information",
        ),
        pytest.param(
            "p123\0cPython\0\nf0\0tVNODE\0nvnode: Input/output error\0\n",
            id="vnode-io-error",
        ),
        pytest.param(
            "p123\0cPython\0\nf0\0tVNODE\0nunknown diagnostic\0\n",
            id="unknown-diagnostic",
        ),
        pytest.param(
            "p123\0cPython\0\nf0\0tUNKNOWN\0nopaque object\0\n",
            id="unknown-type-nonpath",
        ),
        pytest.param("garbage\0\n", id="unparsable"),
        pytest.param("", id="empty-while-processes-exist"),
        pytest.param(None, id="timeout"),
    ],
)
def test_legacy_scratch_is_kept_when_batched_lsof_snapshot_is_invalid(
    tmp_path: Path, monkeypatch,
    output: str | None,
) -> None:
    process_snapshot = reaper._legacy_scratch_process_snapshot
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", process_snapshot)
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    legacy_root = reaper._legacy_claude_scratch_dir()
    paths = [legacy_root / f"old-owner-{index}" for index in range(2)]
    for index, path in enumerate(paths):
        path.mkdir()
        _record(ledger, f"old-owner-{index}")

    real_run = reaper.subprocess.run
    lsof_calls = []

    def malformed_lsof(argv, **kwargs):
        if argv[0] == "lsof":
            lsof_calls.append((argv, kwargs.get("timeout")))
            if output is None:
                raise subprocess.TimeoutExpired(argv, kwargs.get("timeout"))
            return subprocess.CompletedProcess(argv, 0, output, "")
        return real_run(argv, **kwargs)

    monkeypatch.setattr(reaper.subprocess, "run", malformed_lsof)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert all(path.is_dir() for path in paths)
    assert report["legacy_would_delete_count"] == len(paths)
    assert report["legacy_kept_reasons"]["report_only"] == len(paths)
    assert lsof_calls == []


@pytest.mark.parametrize(
    ("filename", "fields"),
    [
        ("open-file", "f0\0n{path}\0"),
        ("Permission denied", "f0\0tREG\0n{path}\0"),
    ],
)
def test_legacy_lsof_matches_absolute_path_without_requiring_type(
    tmp_path: Path, monkeypatch, filename: str, fields: str,
) -> None:
    candidate = tmp_path / filename
    candidate.mkdir()
    output = f"p123\0cPython\0\n{fields.format(path=candidate)}\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0, output, ""),
    )

    assert reaper._legacy_scratch_process_snapshot([candidate]) == {
        os.path.abspath(candidate): (False, "lsof_hit")
    }


def test_legacy_lsof_canonicalizes_reported_path_before_matching(
    tmp_path: Path, monkeypatch,
) -> None:
    real_root = tmp_path / "real"
    real_root.mkdir()
    alias_root = tmp_path / "alias"
    alias_root.symlink_to(real_root, target_is_directory=True)
    candidate = real_root / "old-candidate"
    candidate.mkdir()
    reported_path = alias_root / candidate.name / "state.sqlite"
    output = f"p123\0cPython\0\nf0\0n{reported_path}\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0, output, ""),
    )

    assert reaper._legacy_scratch_process_snapshot([candidate]) == {
        os.path.abspath(candidate): (False, "lsof_hit")
    }


@pytest.mark.parametrize(
    "diagnostic",
    [
        "vnode: FD unavailable", "vnode: process unavailable",
        "NEXUS: FD unavailable",
    ],
)
def test_legacy_lsof_keeps_when_vnode_or_fd_is_unavailable(
    tmp_path: Path, monkeypatch, diagnostic: str,
) -> None:
    candidate = tmp_path / "old-candidate"
    candidate.mkdir()
    output = f"p123\0cPython\0\nf0\0n{diagnostic}\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0, output, ""),
    )

    assert reaper._legacy_scratch_process_snapshot([candidate]) == {
        os.path.abspath(candidate): (False, "lsof_unknown")
    }


def test_legacy_lsof_reprobes_unavailable_process_and_reports_remaining_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    candidate = tmp_path / "old-candidate"
    candidate.mkdir()
    initial = "p123\0cPython\0\nf0\0nNEXUS: FD unavailable\0\n"
    calls = []
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)

    def lsof(argv, **kwargs):
        calls.append(argv)
        if "-u" in argv:
            return subprocess.CompletedProcess(argv, 0, initial, "")
        return subprocess.CompletedProcess(
            argv, 0, "p123\0cPython\0\nf0\0nNEXUS: FD unavailable\0\n", "",
        )

    monkeypatch.setattr(reaper.subprocess, "run", lsof)
    unknown = []
    assert reaper._legacy_scratch_process_snapshot(
        [candidate], unavailable_processes=unknown,
    ) == {os.path.abspath(candidate): (False, "lsof_unknown")}
    assert calls == [
        ["lsof", "-a", "-u", str(os.getuid()), "-Fpcfnt0"],
        ["lsof", "-a", "-p", "123", "-Fpcfnt0"],
    ]
    assert unknown == [{"pid": "123", "command": "Python"}]


def test_legacy_lsof_unavailable_process_that_exited_during_scan_is_resolved(
    tmp_path: Path, monkeypatch,
) -> None:
    candidate = tmp_path / "old-candidate"
    candidate.mkdir()
    initial = "p123\0cPython\0\nf0\0nNEXUS: FD unavailable\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)

    def lsof(argv, **kwargs):
        if "-u" in argv:
            return subprocess.CompletedProcess(argv, 0, initial, "")
        return subprocess.CompletedProcess(argv, 1, "", "lsof: status error on 123: No such process\n")

    monkeypatch.setattr(reaper.subprocess, "run", lsof)

    def process_gone(_pid, _signal):
        raise ProcessLookupError(123)

    monkeypatch.setattr(reaper.os, "kill", process_gone)
    unknown = []
    assert reaper._legacy_scratch_process_snapshot(
        [candidate], unavailable_processes=unknown,
    ) == {os.path.abspath(candidate): (True, "")}
    assert unknown == []


def test_legacy_lsof_missing_file_diagnostic_keeps_process_not_proven_gone(
    tmp_path: Path, monkeypatch,
) -> None:
    candidate = tmp_path / "old-candidate"
    candidate.mkdir()
    initial = "p123\0cPython\0\nf0\0nNEXUS: FD unavailable\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)

    def lsof(argv, **kwargs):
        if "-u" in argv:
            return subprocess.CompletedProcess(argv, 0, initial, "")
        return subprocess.CompletedProcess(
            argv, 1, "", "lsof: status error on 123: No such file or directory\n",
        )

    monkeypatch.setattr(reaper.subprocess, "run", lsof)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _sig: None)
    unknown = []
    assert reaper._legacy_scratch_process_snapshot(
        [candidate], unavailable_processes=unknown,
    ) == {os.path.abspath(candidate): (False, "lsof_unknown")}
    assert unknown == [{"pid": "123", "command": "Python"}]


@pytest.mark.parametrize(
    ("file_type", "name"),
    [
        ("IPv4", "*:443"),
        ("PIPE", "->0x1234"),
        ("CHAN", "00000000-0000-4000-8000-000000000032[1]"),
        ("NEXUS", ""),
    ],
)
def test_legacy_lsof_ignores_recognized_non_file_records(
    tmp_path: Path, monkeypatch, file_type: str, name: str,
) -> None:
    candidate = tmp_path / "old-candidate"
    candidate.mkdir()
    output = f"p123\0cPython\0\nf0\0t{file_type}\0n{name}\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0, output, ""),
    )

    assert reaper._legacy_scratch_process_snapshot([candidate]) == {
        os.path.abspath(candidate): (True, "")
    }


def test_legacy_scratch_is_kept_while_background_child_holds_file(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-owner"
    legacy.mkdir()
    held_file = legacy / "held-open"
    child = subprocess.Popen(
        [
            sys.executable, "-c",
            "import sys,time; f=open(sys.argv[1], 'w'); f.write('ready'); f.flush(); time.sleep(60)",
            str(held_file),
        ],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if held_file.exists() and held_file.read_text(encoding="utf-8") == "ready":
                break
            time.sleep(0.01)
        assert held_file.read_text(encoding="utf-8") == "ready"
        _record(ledger, "owner", worker_pgid=os.getpgid(child.pid))
        snapshot_calls = []
        monkeypatch.setattr(
            reaper, "_legacy_scratch_process_snapshot",
            lambda paths, *, deadline=None, **_kwargs: snapshot_calls.extend(paths) or {
                os.path.abspath(path): (False, "lsof_hit") for path in paths
            },
        )

        report = _run(homes, ledger, dispatch, pidfiles)

        assert child.poll() is None
        assert legacy.is_dir()
        assert report["legacy_deleted_count"] == 0
        assert snapshot_calls == []
    finally:
        child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=5)


def test_legacy_scratch_requires_both_lsof_snapshots_to_be_clear(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-owner"
    legacy.mkdir()
    _record(ledger, "owner")
    snapshots = []

    def snapshot(paths, *, deadline=None, **_kwargs):
        snapshots.append(list(paths))
        clear = len(snapshots) == 1
        return {
            os.path.abspath(path): (clear, "" if clear else "lsof_hit")
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", snapshot)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_deleted_count"] == 0
    assert report["legacy_would_delete_count"] == 1
    assert report["legacy_kept_reasons"]["report_only"] == 1
    assert snapshots == []


def test_legacy_owner_is_rechecked_against_locked_ledger(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "prefix-owner"
    legacy.mkdir()
    _record(ledger, "owner")
    lock_users = reaper._lock_users
    published = False

    def publish_ambiguous_owner(ids, lock_index, held=None):
        nonlocal published
        if not published:
            _record(ledger, "prefix-owner")
            published = True
        return lock_users(ids, lock_index, held)

    monkeypatch.setattr(reaper, "_lock_users", publish_ambiguous_owner)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_kept_reasons"]["multiple_owners"] == 1


@pytest.mark.parametrize("change", ["child_unreadable", "owner_running", "owner_young"])
def test_legacy_scratch_rechecks_owner_and_lineage_in_final_locked_snapshot(
    tmp_path: Path, monkeypatch, change: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-owner"
    legacy.mkdir()
    owner = _record(ledger, "owner")
    if change == "child_unreadable":
        _record(ledger, "child", parent_dispatch_id="owner")
    owner_path = ledger / "owner.json"
    child_path = ledger / "child.json"
    lock_users = reaper._lock_users
    records_from_directory = reaper._records_from_directory
    locked = False
    changed = False
    lsof_calls = []

    def mark_locks_acquired(ids, lock_index, held=None):
        nonlocal locked
        acquired = lock_users(ids, lock_index, held)
        locked = acquired is not None
        return acquired

    def change_final_snapshot(
        ledger_dir, *, dispatch_ids=None, record_names=None,
        unreadable_record_times=None, deadline=None,
    ):
        nonlocal changed
        if locked and dispatch_ids is None and not changed:
            changed = True
            if change == "child_unreadable":
                child_path.write_text("{broken", encoding="utf-8")
            else:
                current_owner = json.loads(owner_path.read_text(encoding="utf-8"))
                if change == "owner_running":
                    current_owner["state"] = "running"
                else:
                    current_owner["ended_at"] = (NOW - dt.timedelta(hours=1)).isoformat()
                owner_path.write_text(json.dumps(current_owner), encoding="utf-8")
        return records_from_directory(
            ledger_dir, dispatch_ids=dispatch_ids, record_names=record_names,
            unreadable_record_times=unreadable_record_times,
            deadline=deadline,
        )

    monkeypatch.setattr(reaper, "_lock_users", mark_locks_acquired)
    monkeypatch.setattr(reaper, "_records_from_directory", change_final_snapshot)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: lsof_calls.extend(paths) or {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert owner["dispatch_id"] == "owner"
    assert legacy.is_dir()
    assert lsof_calls == []
    if change == "child_unreadable":
        assert report["legacy_kept_reasons"]["eligibility_changed"] == 1
    else:
        assert report["legacy_kept_reasons"][
            "non_terminal" if change == "owner_running" else "inside_minimum_age"
        ] == 1


def test_legacy_scratch_is_kept_for_matching_unreadable_ledger_record(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-owner"
    legacy.mkdir()
    _record(ledger, "owner")
    (ledger / "task-owner.json").write_text("{broken", encoding="utf-8")
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda _paths, *, deadline=None, **_kwargs: pytest.fail("unknown legacy owner must not reach lsof"),
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_kept_reasons"]["unknown_owner"] == 1


def test_legacy_scratch_matches_unreadable_transformed_dispatch_filename(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "prefix:part-owner"
    legacy.mkdir()
    _record(ledger, "owner")
    filename = reaper.goalflight_compat.safe_dispatch_filename("prefix:part-owner")
    (ledger / f"{filename}.json").write_text("{broken", encoding="utf-8")
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda _paths, *, deadline=None, **_kwargs: pytest.fail("possible unknown owner must not reach lsof"),
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_kept_reasons"]["unknown_owner"] == 1


def test_legacy_scratch_kept_when_locked_lineage_record_becomes_unreadable(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-owner"
    legacy.mkdir()
    _record(ledger, "owner")
    child = _record(ledger, "child", parent_dispatch_id="owner")
    child_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename('child')}.json"
    lock_users = reaper._lock_users
    corrupted = False

    def corrupt_child_before_lock(ids, lock_index, held=None):
        nonlocal corrupted
        if not corrupted:
            child_path.write_text("{broken", encoding="utf-8")
            corrupted = True
        return lock_users(ids, lock_index, held)

    monkeypatch.setattr(reaper, "_lock_users", corrupt_child_before_lock)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert child["dispatch_id"] == "child"
    assert legacy.is_dir()
    assert report["legacy_kept_reasons"]["eligibility_changed"] == 1


def test_unparseable_terminal_timestamp_does_not_abort_sweep(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    malformed = reaper._legacy_claude_scratch_dir() / "task-malformed-time"
    malformed.mkdir()
    malformed_record = _record(ledger, "malformed-time")
    malformed_path = ledger / "malformed-time.json"
    malformed_record["ended_at"] = "0001-01-01T00:00:00+01:00"
    malformed_path.write_text(json.dumps(malformed_record), encoding="utf-8")
    eligible = reaper._legacy_claude_scratch_dir() / "task-eligible-time"
    eligible.mkdir()
    _record(ledger, "eligible-time")
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert malformed.is_dir()
    # Eligible legacy scratch is now reported and retained.
    assert eligible.is_dir()
    assert report["legacy_kept_reasons"]["missing_or_invalid_ended_at"] == 1
    assert report["legacy_deleted_count"] == 0
    assert report["legacy_would_delete_count"] == 1


def test_legacy_scratch_keeps_owner_with_missing_lineage(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    legacy = reaper._legacy_claude_scratch_dir() / "task-orphan-child"
    legacy.mkdir()
    _record(ledger, "orphan-child", parent_dispatch_id="missing-parent")

    report = _run(homes, ledger, dispatch, pidfiles)

    assert legacy.is_dir()
    assert report["legacy_kept_reasons"]["missing_lineage"] == 1


def test_retention_report_keeps_v1_json_shape_and_logs_new_categories(
    monkeypatch, capsys
) -> None:
    artifacts = {
        "schema": reaper.SCHEMA,
        "mode": "delete",
        "budget_bytes": reaper.DISPATCH_ARTIFACT_BUDGET_BYTES,
        "minimum_age_seconds": reaper.DISPATCH_ARTIFACT_MINIMUM_AGE.total_seconds(),
        "total_allocated_bytes": 128,
        "budget_measurable": True,
        "eligible_count": 1,
        "eligible_allocated_bytes": 128,
        "deleted_count": 1,
        "deleted_allocated_bytes": 128,
        "kept_reasons": {},
        "scratch_deleted_count": 1,
        "scratch_deleted_bytes": 64,
        "deletion_stop_reason": "deadline",
        "deletion_remaining_count": 2,
        "deletion_remaining_bytes": 128,
        "scratch_free_bytes": 10_000_000_000,
        "scratch_free_floor_bytes": reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES,
        "scratch_low_space": True,
        "scratch_minimum_idle_seconds": 3600,
        "scratch_size_warnings": {"large-id": 6_000_000_000},
        "scratch_kept_reasons": {"lsof_timeout": 1},
        "legacy_deleted_count": 1,
        "legacy_deleted_bytes": 32,
        "legacy_kept_reasons": {"lsof_hit": 1},
    }
    monkeypatch.setattr(
        reaper,
        "run_retention_sweep",
        lambda **_kwargs: {
            "ran": True,
            "artifacts": artifacts,
            "trace_buckets": 0,
            "snapshots": 0,
            "worktree_gc": 0,
            "worktree_gc_removals": [],
            "read_only_pools": 0,
            "copy_on_write": {
                "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
            },
            "copy_on_write_reasons": {
                "seats": {"live": 2, "lock_busy": 1},
                "files": {"recent": 3, "xattr_differ": 1},
            },
            "cleanup_errors": [],
        },
    )

    assert reaper.main(["--delete", "--json"]) == 0

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert payload["schema"] == reaper.SCHEMA
    assert payload["scratch_deleted_count"] == 1
    assert payload["scratch_deleted_bytes"] == 64
    assert payload["scratch_kept_reasons"] == {"lsof_timeout": 1}
    assert payload["deletion_stop_reason"] == "deadline"
    assert payload["deletion_remaining_count"] == 2
    assert payload["deletion_remaining_bytes"] == 128
    assert "legacy_deleted_count" not in payload
    assert "legacy_kept_reasons" not in payload
    assert "scratch_deleted=1:" in captured.err
    assert "floor=below" in captured.err
    assert "large=large-id:5.6 GiB" in captured.err
    assert 'kept={"lsof_timeout": 1}' in captured.err
    assert "legacy_deleted=1:" in captured.err
    assert 'legacy_kept={"lsof_hit": 1}' in captured.err
    assert (
        "seat dedupe reasons: seats{live=2 unknown_liveness=0 lock_busy=1"
        in captured.err
    )
    assert "files{no_source=0 recent=3" in captured.err
    assert "xattr_differ=1" in captured.err


def test_budget_deletes_oldest_terminal_bundle_first(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    oldest = _home(homes, "oldest")
    newer = _home(homes, "newer")
    _record(ledger, "oldest", ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "newer", ended_at=NOW - dt.timedelta(days=2))
    keep_bytes = reaper.allocated_tree_bytes(newer)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", keep_bytes)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert oldest.is_dir()
    assert newer.is_dir()
    assert report["total_allocated_bytes"] == (
        keep_bytes + reaper.allocated_tree_bytes(oldest)
    )
    assert report["deleted_count"] == 0


def test_shared_home_waits_for_latest_user_and_orders_by_its_end_time(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    shared = _home(homes, "parent")
    unrelated = _home(homes, "five-day")
    parent = _record(ledger, "parent", ended_at=NOW - dt.timedelta(days=8))
    _record(
        ledger,
        "child",
        ended_at=NOW - dt.timedelta(hours=23),
        parent_dispatch_id="parent",
        codex_home_owner_dispatch_id="parent",
    )
    unrelated_record = _record(ledger, unrelated.name, ended_at=NOW - dt.timedelta(days=5))
    keep_bytes = reaper.allocated_tree_bytes(shared)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", keep_bytes)

    first = _run(homes, ledger, dispatch, pidfiles)

    assert shared.is_dir()
    assert unrelated.is_dir()
    assert first["total_allocated_bytes"] == (
        keep_bytes + reaper.allocated_tree_bytes(unrelated)
    )

    # Report-only home handling retains the candidate across both sweeps.
    _record(ledger, unrelated.name, ended_at=NOW - dt.timedelta(days=5))
    _record(
        ledger,
        "child",
        ended_at=NOW - dt.timedelta(hours=25),
        parent_dispatch_id="parent",
        codex_home_owner_dispatch_id="parent",
    )
    second = _run(homes, ledger, dispatch, pidfiles)

    assert parent["dispatch_id"] == "parent"
    assert unrelated_record["dispatch_id"] == "five-day"
    assert unrelated.is_dir()
    assert shared.is_dir()
    assert second["deleted_count"] == 0
    assert second["total_allocated_bytes"] == (
        keep_bytes + reaper.allocated_tree_bytes(unrelated)
    )


@pytest.mark.parametrize(
    ("state", "age", "probe", "reason"),
    [
        ("withdrawn", dt.timedelta(days=2), lambda _r: (True, "live"), "live_worker"),
        ("complete", dt.timedelta(days=2), lambda _r: (False, "no_pid"), "liveness_indeterminate"),
        ("running", dt.timedelta(days=2), _dead, "non_terminal"),
        ("complete", dt.timedelta(hours=23), _dead, "inside_minimum_age"),
    ],
)
def test_ineligible_dispatches_are_kept(
    tmp_path: Path, monkeypatch, state, age, probe, reason
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "keep-me")
    _record(ledger, home.name, state=state, ended_at=NOW - age)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe)

    assert home.is_dir()
    assert report["kept_reasons"][reason] == 1


def test_published_resume_claim_keeps_parent_home(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    parent = _home(homes, "parent")
    _record(ledger, "parent", ended_at=NOW - dt.timedelta(days=3))
    _record(
        ledger,
        "child",
        state="waiting_capacity",
        ended_at=NOW,
        worker_pid=None,
        parent_dispatch_id="parent",
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert parent.is_dir()
    assert report["kept_reasons"]["non_terminal"] == 1


def test_child_written_during_scan_is_seen_under_resume_lock(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    parent_home = _home(homes, "grok-parent")
    _record(
        ledger,
        "grok-parent",
        ended_at=NOW - dt.timedelta(days=3),
        agent="grok",
        engine="grok",
        account="seat-g",
        effective_account="seat-g",
        engine_session_id=SESSION_B,
        worker_cwd="/project/grok",
    )
    session = goalflight_dispatch._seat_session_dir("seat-g", "grok", "/project/grok", SESSION_B)
    assert session is not None
    session.mkdir(parents=True)
    (session / "summary.json").write_text("{}", encoding="utf-8")
    (session / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")
    scan = reaper._scan_dispatch_artifacts
    real_read = reaper._records_from_directory
    lock_path = goalflight_dispatch_paths.engine_resume_lock_path("grok", SESSION_B)
    read_count = 0
    listdir_count = 0
    real_listdir = os.listdir

    def write_child_after_scan(*args, **kwargs):
        artifacts = scan(*args, **kwargs)
        _record(
            ledger,
            "grok-child",
            state="running",
            ended_at=NOW - dt.timedelta(hours=1),
            parent_dispatch_id="grok-parent",
            agent="grok",
            engine="grok",
            account="seat-g",
            effective_account="seat-g",
            engine_session_id=SESSION_B,
            worker_cwd="/project/grok",
        )
        return artifacts

    def assert_locked_read(path, *args, **kwargs):
        nonlocal read_count
        read_count += 1
        if read_count > 1:
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            finally:
                os.close(fd)
        return real_read(path, *args, **kwargs)

    def assert_locked_listdir(path):
        nonlocal listdir_count
        if Path(path) == ledger:
            listdir_count += 1
            if listdir_count > 1:
                fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    with pytest.raises(BlockingIOError):
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                finally:
                    os.close(fd)
        return real_listdir(path)

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", write_child_after_scan)
    monkeypatch.setattr(reaper, "_records_from_directory", assert_locked_read)
    monkeypatch.setattr(os, "listdir", assert_locked_listdir)

    report = _run(homes, ledger, dispatch, pidfiles)

    assert parent_home.is_dir()
    assert session.is_dir()
    assert report["deleted_count"] == 0


def test_retention_rechecks_candidate_records_with_bounded_ledger_reads(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    candidate_ids = {f"candidate-{index:04d}" for index in range(1000)}
    for dispatch_id in candidate_ids:
        _home(homes, dispatch_id)
        _record(ledger, dispatch_id)
    for index in range(1000):
        _record(ledger, f"inactive-{index:04d}", state="running")

    ledger_reads = 0
    ledger_listdirs = 0
    read_text = Path.read_text
    listdir = os.listdir

    def count_ledger_reads(path, *args, **kwargs):
        nonlocal ledger_reads
        if path.parent == ledger:
            ledger_reads += 1
        return read_text(path, *args, **kwargs)

    def count_ledger_listdirs(path):
        nonlocal ledger_listdirs
        if Path(path) == ledger:
            ledger_listdirs += 1
        return listdir(path)

    monkeypatch.setattr(Path, "read_text", count_ledger_reads)
    monkeypatch.setattr(os, "listdir", count_ledger_listdirs)
    probed_ids = []

    def probe(record):
        probed_ids.append(record["dispatch_id"])
        return _dead(record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=probe)

    assert report["eligible_count"] == 1000
    assert report["deleted_count"] == 0
    assert ledger_reads <= 4000
    assert ledger_listdirs == 1
    # Report-only home candidates are probed once during maintenance.
    assert len(probed_ids) == 1000
    assert set(probed_ids) == candidate_ids


def test_retention_lists_ledger_after_candidate_lock_and_sees_new_child(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    for index in range(4):
        dispatch_id = f"candidate-{index:04d}"
        home = _home(homes, dispatch_id)
        _record(
            ledger, dispatch_id, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=dispatch_id,
        )

    ledger_listdirs = 0
    listdir = os.listdir

    def count_ledger_listdirs(path):
        nonlocal ledger_listdirs
        if Path(path) == ledger:
            ledger_listdirs += 1
        return listdir(path)

    monkeypatch.setattr(os, "listdir", count_ledger_listdirs)
    lock_users = reaper._lock_users
    child_written = False
    parent_id = None

    def publish_child_before_lock(ids, lock_index, held=None):
        nonlocal child_written, parent_id
        if not child_written:
            parent_id = next(iter(ids))
            _record(
                ledger,
                "late-child",
                state="running",
                parent_dispatch_id=parent_id,
            )
            child_written = True
        return lock_users(ids, lock_index, held)

    monkeypatch.setattr(reaper, "_lock_users", publish_child_before_lock)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, include_housekeeping=True,
    )

    assert parent_id is not None
    assert (homes / parent_id).is_dir()
    assert {
        f"candidate-{index:04d}"
        for index in range(4)
        if (homes / f"candidate-{index:04d}").is_dir()
    } == {parent_id}
    assert report["deleted_count"] == 3
    assert ledger_listdirs >= 2  # initial scan plus a fresh scan after locking


def test_new_terminal_child_lock_is_added_before_sweep_delete(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    parent_home = _home(homes, "grok-parent")
    _record(
        ledger,
        "grok-parent",
        ended_at=NOW - dt.timedelta(days=3),
        agent="grok",
        engine="grok",
        account="seat-g",
        effective_account="seat-g",
        engine_session_id=SESSION_B,
        worker_cwd="/project/grok",
    )
    session = goalflight_dispatch._seat_session_dir(
        "seat-g", "grok", "/project/grok", SESSION_B
    )
    assert session is not None
    session.mkdir(parents=True)
    (session / "summary.json").write_text("{}", encoding="utf-8")
    (session / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")
    scan = reaper._scan_dispatch_artifacts
    child_written = False

    def write_child_after_scan(*args, **kwargs):
        nonlocal child_written
        artifacts = scan(*args, **kwargs)
        if not child_written:
            child_written = True
            _record(
                ledger,
                "grok-child",
                state="complete",
                ended_at=NOW - dt.timedelta(days=2),
                parent_dispatch_id="grok-parent",
                agent="grok",
                engine="grok",
                account="seat-g",
                effective_account="seat-g",
                engine_session_id=SESSION_B,
                worker_cwd="/project/grok",
            )
        return artifacts

    locked_users = []
    resolve_lock = goalflight_dispatch._resume_lock_path_info

    def record_locked_user(record, dispatch_id):
        locked_users.append(dispatch_id)
        return resolve_lock(record, dispatch_id)

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", write_child_after_scan)
    monkeypatch.setattr(
        goalflight_dispatch, "_resume_lock_path_info", record_locked_user
    )

    report = _run(homes, ledger, dispatch, pidfiles)

    assert "grok-child" in locked_users
    # This candidate is a non-Codex home and is report-only.
    assert report["deleted_count"] == 0
    # Non-Codex homes are report-only; the child is still observed under lock.
    assert parent_home.is_dir()


def test_sweep_indexes_codex_rollouts_once_per_account(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    account_home = Path.home() / ".goal-flight" / "accounts" / "seat-a" / "codex"
    rollout_paths = []
    for index, session_id in enumerate((SESSION_A, SESSION_B)):
        dispatch_id = f"codex-index-{index}"
        home = _home(homes, dispatch_id)
        _record(
            ledger,
            dispatch_id,
            agent="codex",
            engine="codex",
            account="seat-a",
            effective_account="seat-a",
            codex_session_id=session_id,
            codex_home=str(home),
            codex_home_owner_dispatch_id=dispatch_id,
        )
        rollout = account_home / "sessions" / f"rollout-2026-10-01T00-00-00-{session_id}.jsonl"
        rollout.parent.mkdir(parents=True, exist_ok=True)
        rollout.write_bytes(f"rollout {index}".encode())
        rollout_paths.append(rollout)
    import goalflight_codex_sessions

    real_index = goalflight_codex_sessions.rollout_index
    calls = []

    def count_index(home, **kwargs):
        calls.append(home)
        return real_index(home, **kwargs)

    monkeypatch.setattr(goalflight_codex_sessions, "rollout_index", count_index)

    _run(homes, ledger, dispatch, pidfiles)

    assert calls == [account_home]
    assert all(not path.exists() for path in rollout_paths)


def test_recorded_output_paths_are_deleted_only_inside_dispatch_dir(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "paths")
    outside = tmp_path / "shared.log"
    inside = dispatch / "nested" / "prompt.out"
    inside.parent.mkdir()
    outside.write_text("shared", encoding="utf-8")
    inside.write_text("private", encoding="utf-8")
    _record(
        ledger, "paths", ended_at=NOW - dt.timedelta(days=10),
        stdout_path=str(inside), tail_path=str(outside),
    )

    _run(homes, ledger, dispatch, pidfiles)

    # Whole-home deletion is report-only; recorded output paths still expire.
    assert home.is_dir()
    assert not inside.exists()
    assert gzip.decompress(Path(str(inside) + ".gz").read_bytes()) == b"private"
    assert outside.is_file()


def test_unmapped_account_rollout_is_never_touched(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "mapped-dispatch")
    _record(
        ledger,
        home.name,
        agent="codex",
        engine="codex",
        account="seat-a",
        effective_account="seat-a",
        codex_session_id=SESSION_A,
        codex_home=str(home),
        codex_home_owner_dispatch_id=home.name,
    )
    account_home = Path.home() / ".goal-flight" / "accounts" / "seat-a" / "codex"
    unmapped = account_home / "sessions" / f"rollout-2026-10-01T00-00-00-{SESSION_B}.jsonl"
    unmapped.parent.mkdir(parents=True)
    unmapped.write_text("unmapped", encoding="utf-8")

    _run(homes, ledger, dispatch, pidfiles)

    assert home.is_dir()
    assert unmapped.is_file()


def test_missing_ledger_and_unmapped_home_count_but_are_not_deleted(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    orphan = _home(homes, "orphan-home")

    report = _run(homes, ledger, dispatch, pidfiles)

    assert orphan.is_dir()
    assert report["total_allocated_bytes"] > 0
    assert report["budget_measurable"] is True
    assert os.path.abspath(orphan) not in report["size_partial_homes"]
    assert report["total_allocated_bytes"] >= reaper.allocated_tree_bytes(orphan)
    assert report["deleted_count"] == 0


def test_trace_excerpt_expiry_is_thirty_days(tmp_path: Path) -> None:
    traces = tmp_path / "docs-private" / "traces"
    old = traces / "2026-09-11"
    recent = traces / "2026-09-13"
    old.mkdir(parents=True)
    recent.mkdir()
    (old / "excerpt.md").write_text("old", encoding="utf-8")
    (recent / "excerpt.md").write_text("recent", encoding="utf-8")

    assert reaper._expire_trace_archives(tmp_path, now=NOW) == 1
    assert not old.exists()
    assert recent.is_dir()


def test_sweep_caps_scratch_deadline_before_slow_artifact_scan(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = ledger.parent / "test-project"
    dispatch_id = "early-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=5))
    _record(
        ledger, dispatch_id, project_root=str(project),
        ended_at=NOW - dt.timedelta(days=5),
    )
    readonly_checkout = tmp_path / "readonly-checkout"
    readonly_checkout.mkdir()
    events = []
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])

    def reap_read_only(_root, **_kwargs):
        shutil.rmtree(readonly_checkout)
        events.append("read-only")

    def slow_artifact_scan(*_args, scan_status=None, **_kwargs):
        events.append(("artifacts", scratch.exists(), readonly_checkout.exists()))
        time.sleep(1.0)
        if scan_status is not None:
            scan_status["complete"] = True
        return {}, {}

    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees", reap_read_only,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    def run_gc(_argv, **kwargs):
        time.sleep(max(0.0, kwargs["deadline"] - time.monotonic()))
        return 0

    monkeypatch.setattr(goalflight_worktree_gc, "main", run_gc)
    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", slow_artifact_scan)
    home_reclaim_deadlines = []

    def run_home_maintenance(**kwargs):
        home_reclaim_deadlines.append(kwargs["deadline"])
        return {
            "deleted_count": 0, "deleted_bytes": 0,
            "would_delete_count": 0, "would_delete_bytes": 0,
            "kept_reasons": {},
        }

    monkeypatch.setattr(reaper, "_run_codex_home_maintenance", run_home_maintenance)
    monkeypatch.setattr(
        reaper, "_run_grok_orphan_archive",
        lambda **_kwargs: {"archived_count": 0, "kept_reasons": {}},
    )
    run_scratch_phase = reaper._run_dispatch_scratch_phase

    def delayed_scratch_phase(**kwargs):
        time.sleep(0.25)
        return run_scratch_phase(**kwargs)

    monkeypatch.setattr(reaper, "_run_dispatch_scratch_phase", delayed_scratch_phase)

    report = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        dispatch_gc_apply=True, deadline=time.monotonic() + 3.0,
    )

    assert not scratch.exists()
    assert not readonly_checkout.exists()
    assert events == [("artifacts", True, True), "read-only"]
    assert report["artifacts"]["deleted_count"] == 1
    assert home_reclaim_deadlines == [None]


def test_retention_runs_before_secondary_ledger_scan_uses_its_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    import goalflight_worktree_gc

    clock = [100.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        reaper, "_run_dispatch_scratch_phase", lambda **_kwargs: ({}, {}),
    )
    retention_deadlines = []
    monkeypatch.setattr(
        reaper, "_run_dispatch_retention",
        lambda **kwargs: retention_deadlines.append(kwargs["deadline"])
        or {"deadline_skipped": []},
    )
    ledger_deadlines = []

    def consume_ledger_budget(_ledger, *, deadline=None):
        ledger_deadlines.append(deadline)
        clock[0] = deadline
        return goalflight_worktree_gc.LedgerIndex([], [])

    monkeypatch.setattr(
        goalflight_worktree_gc, "ledger_index_for_dir", consume_ledger_budget,
    )
    monkeypatch.setattr(reaper, "_project_roots", lambda *_args, **_kwargs: set())

    reaper._run_sweep_body_impl(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        measurements={}, deadline=110.0,
    )

    assert retention_deadlines == [110.0]
    assert ledger_deadlines == [110.0]


def test_worker_dead_resumable_home_is_reclaimed_after_retention(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    resumable = _home(homes, "worker-dead-resumable-home")
    _record(
        ledger, resumable.name, state="worker_dead",
        reason="worker_dead_no_terminal_marker:worker_exited",
        engine="codex", codex_session_id=SESSION_A,
        codex_home=str(resumable), codex_home_owner_dispatch_id=resumable.name,
        ended_at=NOW - dt.timedelta(days=10),
    )
    sessions = resumable / "sessions"
    sessions.mkdir()
    (sessions / f"rollout-2026-10-01-{SESSION_A}.jsonl").write_text(
        "resumable rollout", encoding="utf-8",
    )
    _set_tree_mtime(resumable, (NOW - dt.timedelta(days=10)).timestamp())

    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, _by_id, _children, _mtime = inventory
    context = goalflight_dispatch._resume_validation_context(
        records, identity_probe=_dead,
    )
    assert goalflight_dispatch._validate_resume_source(
        resumable.name, _resume_context=context,
    )["codex_home"] == resumable

    def probe(record):
        return _dead(record)

    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    report = _run_codex_maintenance(homes, ledger, probe=probe, delete=True)

    assert not resumable.exists()
    assert report["deleted_count"] == 1


def test_low_space_reclaim_removes_old_terminal_home_with_valid_rollout(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "terminal-resumable-home")
    _record(
        ledger, home.name, state="complete", engine="codex",
        codex_session_id=SESSION_A, codex_home=str(home),
        codex_home_owner_dispatch_id=home.name,
        ended_at=NOW - dt.timedelta(days=30),
    )
    sessions = home / "sessions"
    sessions.mkdir()
    (sessions / f"rollout-2026-10-01-{SESSION_A}.jsonl").write_text(
        "valid terminal rollout", encoding="utf-8",
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=30)).timestamp())

    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, _by_id, _children, _mtime = inventory
    context = goalflight_dispatch._resume_validation_context(
        records, identity_probe=_dead,
    )
    assert goalflight_dispatch._validate_resume_source(
        home.name, _resume_context=context,
    )["codex_home"] == home

    floor = reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=floor - 1_000_000_000),
    )
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists(), report
    assert report["deleted_count"] == 1
    assert report["would_delete_count"] == 1


def test_worker_dead_home_with_unknown_group_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "worker-dead-unknown-group-home")
    _record(
        ledger, home.name, state="worker_dead",
        reason="worker_dead_no_terminal_marker:worker_exited",
        engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        worker_pgid=4242, ended_at=NOW - dt.timedelta(days=10),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    monkeypatch.setattr(
        reaper, "_scratch_process_group_probe",
        lambda *_args, **_kwargs: (None, False),
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["process_group_liveness_indeterminate"] == 1


def test_codex_home_keeps_terminal_resume_chain_with_unknown_group(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    child = _record(
        ledger, "unknown-group-resume-child", parent_dispatch_id=home.name,
        state="complete", engine="codex", worker_pgid=4242,
        queue_launch_token="group-contract-token",
        worker_group_leader_identity={"pid": 4242, "start_token": "leader"},
        producer_descendants=[], producer_group_contract=True,
        producer_group_contract_enforced=True,
        ended_at=NOW - dt.timedelta(days=10),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    monkeypatch.setattr(
        reaper, "_scratch_process_group_probe",
        lambda record, **_kwargs: (
            (None, False)
            if record.get("dispatch_id") == child["dispatch_id"]
            else (False, True)
        ),
    )
    monkeypatch.setattr(os, "killpg", lambda *_args: None)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["process_group_liveness_indeterminate"] == 1


def _terminal_home_with_missing_group_contract(
    homes: Path, ledger: Path, monkeypatch,
) -> Path:
    home = _home(homes, "legacy-dead-worker-home")
    dead_pid = 123_456_789
    _record(
        ledger, home.name, state="complete", engine="codex",
        codex_session_id=SESSION_A, codex_home=str(home),
        worker_pid=dead_pid,
        worker_identity={"pid": dead_pid, "start_token": "exited-worker"},
        worker_pgid=4242, ended_at=NOW - dt.timedelta(days=10),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    monkeypatch.setattr(reaper, "_scratch_process_group_alive", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(os, "killpg", lambda *_args: None)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    return home


def test_terminal_old_home_without_group_contract_deletes_after_clear_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _terminal_home_with_missing_group_contract(homes, ledger, monkeypatch)
    final_census_paths = []

    def clear_final_census(paths, **_kwargs):
        final_census_paths.append(tuple(paths))
        assert any(Path(path).name.startswith(f".reaping-{home.name}-") for path in paths)
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    monkeypatch.setattr(reaper, "_final_home_process_snapshot", clear_final_census)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert report["open_file_census"]["final_census_calls"] == 1
    assert len(final_census_paths) == 1
    assert len(final_census_paths[0]) == 2


def test_terminal_old_home_without_group_contract_restores_on_census_holder(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _terminal_home_with_missing_group_contract(homes, ledger, monkeypatch)
    final_census_paths = []

    def held_final_census(paths, **_kwargs):
        final_census_paths.append(tuple(paths))
        result = {os.path.abspath(path): (True, "") for path in paths}
        for path in paths:
            if Path(path).name.startswith(f".reaping-{home.name}-"):
                result[os.path.abspath(path)] = (False, "lsof_hit")
        return result, ""

    monkeypatch.setattr(reaper, "_final_home_process_snapshot", held_final_census)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["open_file"] == 1
    assert report["open_file_census"]["final_census_calls"] == 1
    assert len(final_census_paths) == 1


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_terminal_old_home_with_real_child_fd_holder_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _terminal_home_with_missing_group_contract(homes, ledger, monkeypatch)
    script = (
        "import os, sys; print('ready', flush=True); "
        "path=sys.stdin.readline().strip(); fd=os.open(path, os.O_RDONLY); "
        "print('opened', flush=True); sys.stdin.readline(); os.close(fd)"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", script],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        monkeypatch.setattr(
            reaper, "_legacy_scratch_process_snapshot",
            _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
        )
        import goalflight_worktree_pool
        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
        )
        _control_native_pid_list(
            monkeypatch, child, exit_after_first_list=False,
            always_list_child=True,
        )
        real_rename = os.rename
        quarantine_renames = []

        def open_fd_after_quarantine(source, destination, *args, **kwargs):
            result = real_rename(source, destination, *args, **kwargs)
            if Path(source) == home and Path(destination).name.startswith(
                f".reaping-{home.name}-",
            ):
                quarantine_renames.append(Path(destination))
                assert child.stdin is not None and child.stdout is not None
                child.stdin.write(f"{destination}/state.sqlite\n")
                child.stdin.flush()
                assert child.stdout.readline().strip() == "opened"
            return result

        monkeypatch.setattr(reaper.os, "rename", open_fd_after_quarantine)

        report = _run_codex_maintenance(homes, ledger, delete=True)

        assert len(quarantine_renames) == 1
        assert report["open_file_census"]["final_census_calls"] == 1
        assert home.is_dir()
        assert (home / "state.sqlite").is_file()
        assert not quarantine_renames[0].exists()
        assert report["deleted_count"] == 0
        assert report["kept_reasons"]["open_file"] == 1
        assert report["open_file_census"]["backend"] == "native"
    finally:
        if child.stdin is not None:
            child.stdin.write("exit\n")
            child.stdin.flush()
            child.stdin.close()
        child.wait(timeout=5)


def test_missing_group_fallback_keeps_home_if_worker_identity_turns_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _terminal_home_with_missing_group_contract(homes, ledger, monkeypatch)
    probes = []

    def identity_probe(_record):
        probes.append(None)
        if len(probes) == 1:
            return False, "dead"
        return False, "identity_indeterminate"

    report = _run_codex_maintenance(homes, ledger, probe=identity_probe, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert (
        report["kept_reasons"].get("liveness_indeterminate", 0)
        + report["kept_reasons"].get("process_group_liveness_indeterminate", 0)
        + report["kept_reasons"].get("resumability_indeterminate", 0)
    ) == 1
    assert len(probes) >= 2
    assert report["open_file_census"]["final_census_calls"] == 0


def test_missing_group_fallback_keeps_home_if_recorded_descendant_is_indeterminate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    worker_pid = 123_456_789
    descendant_pid = 123_456_788
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        worker_pid=worker_pid,
        worker_identity={"pid": worker_pid, "start_token": "dead-worker"},
        worker_pgid=worker_pid,
        producer_descendants=[{
            "pid": descendant_pid,
            "identity": {"pid": descendant_pid, "start_token": "unknown-child"},
        }],
        producer_group_contract=True,
        producer_group_contract_enforced=False,
        ended_at=NOW - dt.timedelta(days=10),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())

    def probe(record):
        if int(record.get("worker_pid") or 0) == descendant_pid:
            return False, "identity_indeterminate"
        return False, "dead"

    monkeypatch.setattr(
        os, "killpg", lambda *_args: pytest.fail("unresolved producer must not be cleared"),
    )
    report = _run_codex_maintenance(
        homes, ledger, probe=probe, delete=True,
    )

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["process_group_liveness_indeterminate"] == 1
    assert report["open_file_census"]["final_census_calls"] == 0


def test_codex_home_classifies_terminal_owner_when_unknown_group_is_absent(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), worker_pgid=4242,
        ended_at=NOW - dt.timedelta(days=10),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    monkeypatch.setattr(
        reaper, "_scratch_process_group_alive", lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        os, "killpg", lambda *_args: (_ for _ in ()).throw(ProcessLookupError()),
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])

    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert report["would_delete_count"] == 1, report["kept_reasons"]
    assert report["kept_reasons"].get("process_group_liveness_indeterminate", 0) == 0


def test_sweep_runs_worktree_and_read_only_reapers_without_dispatches(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    calls = []
    cwd_snapshots = []
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})

    def process_cwd_snapshot(*, timeout_s, deadline=None):
        cwd_snapshots.append(timeout_s)
        return None

    def reap_read_only(root, **kwargs):
        census = kwargs["process_cwd_census"]
        assert census() is None
        assert census() is None
        calls.append(("read-only", root))

    def run_gc(argv, **kwargs):
        census = kwargs["_process_cwd_census"]
        assert census() is None
        calls.append(("gc", argv))
        return 0

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", process_cwd_snapshot
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "reap_read_only_worktrees",
        reap_read_only,
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "main",
        run_gc,
    )

    result = reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
        deadline=time.monotonic() + 60,
    )

    assert calls == [
        ("read-only", project),
        (
            "gc",
            [
                str(project), "--ledger-dir", str(ledger), "--apply", "--json",
            ],
        ),
    ]
    assert result["artifacts"]["total_allocated_bytes"] == 0
    assert len(cwd_snapshots) == 1
    assert 0 < cwd_snapshots[0] <= 30
    assert result["_measurements"]["cwd_snapshot_count"] == 1
    assert result["_measurements"]["fresh_cwd_snapshot_count"] == 0


def _cow_git(*args: str, cwd: Path) -> str:
    result = subprocess.run(
        ["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def _cow_empty_base(project: Path) -> tuple[str, str]:
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    _cow_git("commit", "--quiet", "--allow-empty", "-m", "base", cwd=project)
    base = _cow_git("rev-parse", "HEAD", cwd=project)
    _cow_git("checkout", "--quiet", "-b", "seat-source", cwd=project)
    (project / "source.txt").write_bytes(b"shared across seats\n")
    _cow_git("add", "source.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "source", cwd=project)
    source_commit = _cow_git("rev-parse", "HEAD", cwd=project)
    _cow_git("checkout", "--quiet", "-b", "seat-target", base, cwd=project)
    (project / "target.txt").write_bytes(b"shared across seats\n")
    os.chmod(project / "target.txt", 0o755)
    _cow_git("add", "target.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "target", cwd=project)
    target_commit = _cow_git("rev-parse", "HEAD", cwd=project)
    _cow_git("checkout", "--quiet", "main", cwd=project)
    (project / "main.txt").write_bytes(b"main only\n")
    _cow_git("add", "main.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "main", cwd=project)
    return source_commit, target_commit


def _cow_materialize_private_files(checkout: Path) -> None:
    tracked = subprocess.run(
        ["git", "-C", str(checkout), "ls-files", "-z"],
        check=True, capture_output=True,
    ).stdout
    for raw_path in tracked.split(b"\0"):
        if not raw_path:
            continue
        path = checkout / os.fsdecode(raw_path)
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            continue
        contents = path.read_bytes()
        path.unlink()
        path.write_bytes(contents)
        os.chmod(path, stat.S_IMODE(info.st_mode))
        os.utime(
            path, ns=(info.st_atime_ns, info.st_mtime_ns),
            follow_symlinks=False,
        )


def _cow_pool_seats(project: Path, commits: list[str]) -> list[Path]:
    import goalflight_worktree_pool

    leases = [
        goalflight_worktree_pool.acquire_worktree_seat(project, f"cow-fixture-{i}")
        for i in range(len(commits))
    ]
    paths = [lease.path for lease in leases]
    try:
        for lease, commit in zip(leases, commits):
            _cow_git("checkout", "--quiet", "--detach", commit, cwd=lease.path)
    finally:
        for lease in leases:
            lease.release()
    for checkout in paths:
        _cow_materialize_private_files(checkout)
    return paths


def _age_cow_checkout(checkout: Path) -> None:
    tracked = subprocess.run(
        ["git", "-C", str(checkout), "ls-files", "-z"],
        check=True, capture_output=True,
    ).stdout
    old_ns = time.time_ns() - 3600 * 1_000_000_000
    for raw_path in tracked.split(b"\0"):
        if not raw_path:
            continue
        path = checkout / os.fsdecode(raw_path)
        try:
            info = path.lstat()
            if stat.S_ISREG(info.st_mode):
                os.utime(path, ns=(info.st_atime_ns, old_ns), follow_symlinks=False)
        except OSError:
            pass


def _cow_dedupe(
    project: Path, *, records=None, identity_probe=None, age_files: bool = True,
    seat_busy=None,
) -> dict:
    if age_files:
        import goalflight_worktree_pool

        for checkout in [
            project, *goalflight_worktree_pool._registered_pool_worktrees(project)
        ]:
            _age_cow_checkout(checkout)
    previous_seat_busy = getattr(seat_dedupe, "_seat_has_open_handles", None)
    if seat_busy is None:
        seat_dedupe._seat_has_open_handles = lambda _seat, _timeout, *, deadline=None: False
    else:
        seat_dedupe._seat_has_open_handles = seat_busy
    try:
        probe = identity_probe or reaper.goalflight_ledger.identity_matches

        def timed_probe(record, deadline):
            if probe is reaper.goalflight_ledger.identity_matches:
                return reaper.goalflight_ledger._identity_matches_before_deadline(
                    record, deadline
                )
            return probe(record)

        return seat_dedupe.dedupe_pool(
            project,
            records=records or [],
            identity_probe=timed_probe,
            identity_inactive=reaper._identity_inactive,
        )
    finally:
        if previous_seat_busy is None:
            if hasattr(seat_dedupe, "_seat_has_open_handles"):
                del seat_dedupe._seat_has_open_handles
        else:
            seat_dedupe._seat_has_open_handles = previous_seat_busy


def _simple_cow_pool(tmp_path: Path, monkeypatch, content: bytes = b"shared\n"):
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    (project / "shared.txt").write_bytes(content)
    _cow_git("add", "shared.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "shared", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    seats = _cow_pool_seats(project, [commit, commit])
    return project, seats


def test_seat_dedupe_does_not_follow_symlinked_index_parents(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    nested = project / "nested"
    nested.mkdir()
    (nested / "shared.txt").write_bytes(b"shared outside the seat\n")
    _cow_git("add", "nested/shared.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "nested file", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    seats = _cow_pool_seats(project, [commit, commit])
    for checkout in [project, *seats]:
        _age_cow_checkout(checkout)

    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = outside / "shared.txt"
    outside_file.write_bytes(b"shared outside the seat\n")
    old_ns = time.time_ns() - 3600 * 1_000_000_000
    os.utime(outside_file, ns=(old_ns, old_ns))
    outside_before = (
        outside_file.stat().st_ino,
        outside_file.stat().st_mtime_ns,
        outside_file.read_bytes(),
    )
    for seat in seats:
        shutil.rmtree(seat / "nested")
        (seat / "nested").symlink_to(outside, target_is_directory=True)

    report = _cow_dedupe(project, age_files=False)

    assert report["files_cloned"] == 0
    assert all((seat / "nested").is_symlink() for seat in seats)
    assert (
        outside_file.stat().st_ino,
        outside_file.stat().st_mtime_ns,
        outside_file.read_bytes(),
    ) == outside_before


def test_seat_dedupe_uses_cross_seat_blob_and_skips_already_shared_file(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target = _cow_pool_seats(project, [source_commit, target_commit])
    import goalflight_worktree_pool

    first_seat = goalflight_worktree_pool._registered_pool_worktrees(project)[0].resolve()
    designated_source = source if first_seat == source.resolve() else target
    designated_path = designated_source / ("source.txt" if designated_source == source else "target.txt")
    source_before = designated_path.stat().st_ino
    target_file = target / "target.txt"
    target_before_mode = target_file.stat().st_mode & 0o777
    index_path = Path(_cow_git("rev-parse", "--git-path", "index", cwd=target))
    if not index_path.is_absolute():
        index_path = target / index_path
    index_mtime = index_path.stat().st_mtime_ns

    report = _cow_dedupe(project)

    assert {key: report[key] for key in (
        "seats_scanned", "files_cloned", "bytes_shared", "errors",
    )} == {
        "seats_scanned": 2,
        "files_cloned": 1,
        "bytes_shared": len(b"shared across seats\n"),
        "errors": [],
    }
    assert set(report["skip_counts"]) == {"seats", "files"}
    assert target_file.read_bytes() == (source / "source.txt").read_bytes()
    assert target_file.stat().st_mode & 0o777 == target_before_mode == 0o755
    assert index_path.stat().st_mtime_ns == index_mtime
    assert designated_path.stat().st_ino == source_before
    assert seat_dedupe._private_bytes(target_file) == 0
    env = os.environ.copy()
    env["GIT_OPTIONAL_LOCKS"] = "0"
    first_status = subprocess.run(
        ["git", "-C", str(target), "status", "--porcelain"],
        check=True, capture_output=True, env=env,
    ).stdout
    assert first_status == b""
    second = _cow_dedupe(project)
    assert second["files_cloned"] == 0
    assert second["bytes_shared"] == 0
    assert designated_path.stat().st_ino == source_before
    _cow_git("checkout", "--quiet", "--detach", source_commit, cwd=target)
    assert _cow_git("status", "--porcelain", cwd=target) == ""


def test_seat_dedupe_keeps_a_destination_write_during_comparison(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    destination = seats[-1] / "shared.txt"
    before = destination.stat().st_ino
    same_bytes = getattr(
        seat_dedupe,
        "_same_bytes",
        lambda first, second, _deadline: first.read_bytes() == second.read_bytes(),
    )

    def race_after_compare(first: Path, second: Path, deadline: float) -> bool:
        equal = same_bytes(first, second, deadline)
        if equal and second == destination:
            second.write_bytes(b"editor write during clone\n")
        return equal

    monkeypatch.setattr(seat_dedupe, "_same_bytes", race_after_compare, raising=False)
    report = _cow_dedupe(project)
    assert destination.read_bytes() == b"editor write during clone\n"
    assert destination.stat().st_ino == before
    assert _cow_git("status", "--porcelain", cwd=seats[-1])


@pytest.mark.parametrize("flag", ["--assume-unchanged", "--skip-worktree"])
def test_seat_dedupe_keeps_hidden_worktree_edits(
    tmp_path: Path, monkeypatch, flag: str
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    destination = seats[-1] / "shared.txt"
    local = b"hidden local edit\n"
    _cow_git("update-index", flag, "--", "shared.txt", cwd=seats[-1])
    destination.write_bytes(local)
    before_inode = destination.stat().st_ino
    report = _cow_dedupe(project)
    assert destination.read_bytes() == local
    assert destination.stat().st_ino == before_inode
    assert report["files_cloned"] <= 1


def test_seat_dedupe_keeps_head_bytes_when_index_has_another_staged_blob(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    (project / "donor.txt").write_bytes(b"staged bytes\n")
    (project / "target.txt").write_bytes(b"HEAD bytes\n")
    _cow_git("add", "donor.txt", "target.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "base", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    seats = _cow_pool_seats(project, [commit, commit])
    target = seats[-1] / "target.txt"
    (seats[-1] / "target.txt").write_bytes(b"staged bytes\n")
    _cow_git("add", "target.txt", cwd=seats[-1])
    target.write_bytes(b"HEAD bytes\n")
    before_status = _cow_git("status", "--porcelain", cwd=seats[-1])
    before_inode = target.stat().st_ino

    _cow_dedupe(project)

    assert target.read_bytes() == b"HEAD bytes\n"
    assert target.stat().st_ino == before_inode
    assert _cow_git("status", "--porcelain", cwd=seats[-1]) == before_status
    assert before_status.startswith("MM target.txt")


def test_seat_dedupe_keeps_filtered_crlf_and_ident_bytes(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    (project / ".gitattributes").write_text(
        "donor.txt text eol=lf ident\ntarget.txt text eol=crlf ident\n",
        encoding="utf-8",
    )
    _cow_git("add", ".gitattributes", cwd=project)
    _cow_git("commit", "--quiet", "-m", "attributes", cwd=project)
    base = _cow_git("rev-parse", "HEAD", cwd=project)
    _cow_git("checkout", "--quiet", "-b", "seat-donor", cwd=project)
    (project / "donor.txt").write_bytes(b"line\n$Id$\n")
    _cow_git("add", "donor.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "donor", cwd=project)
    donor = _cow_git("rev-parse", "HEAD", cwd=project)
    _cow_git("checkout", "--quiet", "-b", "seat-destination", base, cwd=project)
    (project / "target.txt").write_bytes(b"line\n$Id$\n")
    _cow_git("add", "target.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "destination", cwd=project)
    destination_commit = _cow_git("rev-parse", "HEAD", cwd=project)
    seats = _cow_pool_seats(project, [donor, destination_commit])
    destination = seats[-1] / "target.txt"
    before = destination.read_bytes()
    assert b"\r\n" in before and b"$Id:" in before

    _cow_dedupe(project)

    assert destination.read_bytes() == before
    assert _cow_git("status", "--porcelain", cwd=seats[-1]) == ""


def test_seat_dedupe_skips_the_whole_seat_when_lsof_reports_a_process(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    (project / "second.txt").write_bytes(b"second shared file\n")
    _cow_git("add", "second.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "second", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    for seat in seats:
        _cow_git("checkout", "--quiet", "--detach", commit, cwd=seat)
    files = [seats[0] / name for name in ("shared.txt", "second.txt")]
    before = {path: (path.stat().st_ino, path.read_bytes()) for path in files}
    busy_seats = []

    def report_busy(
        seat: Path, _timeout: float, *, deadline: float | None = None,
    ) -> bool:
        busy_seats.append(seat)
        return seat == seats[0]

    report = _cow_dedupe(project, seat_busy=report_busy)
    assert busy_seats.count(seats[0]) == 1
    assert busy_seats.count(seats[1]) == 1
    assert len(busy_seats) == len(seats)
    assert {path: (path.stat().st_ino, path.read_bytes()) for path in files} == before


def test_seat_dedupe_skips_a_seat_when_lsof_fails(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    before = (seats[0] / "shared.txt").stat().st_ino
    def fail_lsof(_seat, _timeout, *, deadline=None):
        raise OSError("lsof unavailable")
    _cow_dedupe(project, seat_busy=fail_lsof)
    assert (seats[0] / "shared.txt").stat().st_ino == before


def test_seat_dedupe_processes_seats_when_lsof_reports_no_own_uid_process(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    import goalflight_subprocess

    original_run = goalflight_subprocess.run_with_deadline
    lsof_calls = []

    def no_process(args, **kwargs):
        if args[0] == "lsof":
            lsof_calls.append(args)
            pytest.fail("seat dedupe must use the native open-path snapshot")
        return original_run(args, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", no_process)
    native_snapshot_calls = []

    def clear_native_snapshot(keyed_paths, _diagnostics, **_kwargs):
        native_snapshot_calls.append(dict(keyed_paths))
        return {key: (True, "") for key in keyed_paths}

    monkeypatch.setattr(reaper, "_native_open_file_snapshot", clear_native_snapshot)
    original_gate = seat_dedupe._seat_has_open_handles
    report = _cow_dedupe(
        project,
        seat_busy=lambda seat, timeout, *, deadline=None: original_gate(
            seat, timeout, deadline=deadline,
        ),
    )

    assert report["files_cloned"] > 0
    assert lsof_calls == []
    assert native_snapshot_calls


def test_seat_dedupe_rechecks_idle_gate_under_replacement_locks(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    target = seats[-1]
    destination = target / "shared.txt"
    before = (destination.stat().st_ino, destination.read_bytes())
    import goalflight_worktree_pool

    original_liveness = seat_dedupe._seat_has_live_worker
    liveness_checks = []
    target_idle_checks = 0

    def record_liveness(*args, **kwargs):
        liveness_checks.append(args[0])
        return original_liveness(*args, **kwargs)

    def process_appeared(seat, _timeout, *, deadline=None):
        nonlocal target_idle_checks
        if seat != target:
            return False
        target_idle_checks += 1
        locks, error = seat_dedupe._try_hold_seat_locks(
            project,
            target,
            goalflight_worktree_pool,
            deadline=time.monotonic() + 5,
        )
        if locks is not None:
            for descriptor in reversed(locks):
                os.close(descriptor)
        assert locks is None, error
        return True

    monkeypatch.setattr(seat_dedupe, "_seat_has_live_worker", record_liveness)
    report = _cow_dedupe(project, seat_busy=process_appeared)

    assert target_idle_checks == 1
    assert all(liveness_checks.count(seat) == 2 for seat in seats)
    assert (destination.stat().st_ino, destination.read_bytes()) == before
    assert report["files_cloned"] > 0


def test_seat_dedupe_precomputes_cwd_matches_and_scans_each_seat_once(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    for index in range(24):
        (project / f"shared-{index:02}.txt").write_bytes(f"shared-{index}\n".encode())
    _cow_git("add", "-A", cwd=project)
    _cow_git("commit", "--quiet", "-m", "shared files", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    seats = _cow_pool_seats(project, [commit, commit])

    class CountingRecords(list):
        iterations = 0

        def __iter__(self):
            self.iterations += 1
            return super().__iter__()

    records = CountingRecords(
        {
            "dispatch_id": f"outside-{index}",
            "worker_cwd": str(tmp_path / "outside" / str(index)),
        }
        for index in range(96)
    )
    original_liveness = seat_dedupe._seat_has_live_worker
    checked_records = {}
    liveness_calls = {seat: 0 for seat in seats}

    def count_liveness(seat, seat_records, *args, **kwargs):
        if seat in liveness_calls:
            liveness_calls[seat] += 1
            previous = checked_records.setdefault(seat, seat_records)
            assert previous is seat_records
        return original_liveness(seat, seat_records, *args, **kwargs)

    monkeypatch.setattr(seat_dedupe, "_seat_has_live_worker", count_liveness)
    recursive_scans = []
    report = _cow_dedupe(
        project,
        records=records,
        seat_busy=lambda seat, _timeout, *, deadline=None: recursive_scans.append(seat) or False,
    )

    assert report["files_cloned"] == 24 * len(seats)
    assert sorted(recursive_scans, key=os.fspath) == sorted(seats, key=os.fspath)
    assert liveness_calls == {seat: 2 for seat in seats}
    assert all(not checked_records[seat] for seat in seats)
    assert records.iterations == 1


def test_seat_dedupe_skips_missing_occupancy_lock_without_git_writes(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    import goalflight_worktree_pool

    seat = seats[-1]
    occupancy_lock = goalflight_worktree_pool.worktree_path_lock_path(seat)
    occupancy_lock.unlink()
    git_dir = project / ".git"

    def git_dir_state():
        state = {}
        for directory, dirs, files in os.walk(git_dir):
            for name in [*dirs, *files]:
                path = Path(directory) / name
                info = path.lstat()
                content = path.read_bytes() if stat.S_ISREG(info.st_mode) else None
                state[str(path.relative_to(git_dir))] = (
                    info.st_mode, info.st_size, info.st_mtime_ns, content,
                )
        return state

    before_git_dir = git_dir_state()
    destination = seat / "shared.txt"
    before_destination = (destination.stat().st_ino, destination.read_bytes())

    _cow_dedupe(project)

    assert not occupancy_lock.exists()
    assert git_dir_state() == before_git_dir
    assert (destination.stat().st_ino, destination.read_bytes()) == before_destination


def test_seat_idle_gate_uses_one_native_open_path_snapshot(
    tmp_path: Path, monkeypatch,
) -> None:
    seat = tmp_path / "fixture-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    calls = []

    def snapshot(keyed_paths, diagnostics, **kwargs):
        calls.append((keyed_paths, kwargs))
        diagnostics["backend"] = "native"
        return {path_key: (False, "lsof_hit")}

    def forbidden_lsof(*_args, **_kwargs):
        pytest.fail("seat open-path checks must not invoke subprocess lsof")

    monkeypatch.setattr(reaper, "_native_open_file_snapshot", snapshot)
    monkeypatch.setattr(seat_dedupe.goalflight_subprocess, "run_with_deadline", forbidden_lsof)
    assert seat_dedupe._seat_has_open_handles(seat, 2.5, all_users=True)
    assert len(calls) == 1
    assert calls[0][0] == {path_key: seat}
    assert calls[0][1]["candidate_home_ids"] == {path_key: seat.name}
    assert calls[0][1]["foreign_uid_paths_must_be_checked"] is True


@pytest.mark.parametrize(
    ("cwd_error", "executable"),
    ((errno.EPERM, "/usr/sbin/foreign-helper"), (None, None)),
)
def test_all_users_seat_snapshot_keeps_foreign_ppid_one_with_unreadable_paths(
    tmp_path: Path, monkeypatch, cwd_error: int | None, executable: str | None,
) -> None:
    seat = tmp_path / "foreign-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    foreign_uid = os.getuid() + 1
    if foreign_uid == 0:
        foreign_uid += 1
    _install_fake_darwin_process_census(
        monkeypatch, executable=executable, cwd_error=cwd_error,
        pids=(4242,), parent_pids={4242: 1}, uids={4242: foreign_uid},
        all_uids=True,
    )
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": foreign_uid, "ppid": 1, "process_name": "foreign-helper",
        },
    )
    diagnostics = {}

    result = reaper._native_open_file_snapshot(
        {path_key: seat}, diagnostics,
        candidate_home_ids={path_key: seat.name},
        foreign_uid_paths_must_be_checked=True,
    )

    assert result[path_key] == (False, "lsof_unknown"), diagnostics


def test_all_users_seat_snapshot_clears_foreign_ppid_one_with_complete_external_paths(
    tmp_path: Path, monkeypatch,
) -> None:
    seat = tmp_path / "known-external-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    foreign_uid = os.getuid() + 1
    if foreign_uid == 0:
        foreign_uid += 1
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/sbin/foreign-helper", cwd="/usr/bin",
        pids=(4242,), parent_pids={4242: 1}, uids={4242: foreign_uid},
        all_uids=True,
    )
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": foreign_uid, "ppid": 1, "process_name": "foreign-helper",
        },
    )
    diagnostics = {}

    result = reaper._native_open_file_snapshot(
        {path_key: seat}, diagnostics,
        candidate_home_ids={path_key: seat.name},
        foreign_uid_paths_must_be_checked=True,
    )

    assert result[path_key] == (True, ""), diagnostics
    assert not diagnostics.get("process_failures")


def test_all_users_seat_snapshot_keeps_foreign_ppid_one_short_fd_read_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    seat = tmp_path / "incomplete-foreign-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    foreign_uid = os.getuid() + 1
    if foreign_uid == 0:
        foreign_uid += 1
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/sbin/foreign-helper", cwd="/usr/bin",
        table_error=errno.EIO, pids=(4242,), parent_pids={4242: 1},
        uids={4242: foreign_uid}, all_uids=True,
    )
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": foreign_uid, "ppid": 1, "process_name": "foreign-helper",
        },
    )
    diagnostics = {}

    result = reaper._native_open_file_snapshot(
        {path_key: seat}, diagnostics,
        candidate_home_ids={path_key: seat.name},
        foreign_uid_paths_must_be_checked=True,
    )

    assert result[path_key] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failure_details"][0]["attribution"] == (
        "incomplete_fd_read"
    )
    assert diagnostics["process_failures"] == {"short_read": 1}


def test_seat_idle_gate_accepts_a_complete_clear_native_snapshot(
    tmp_path: Path, monkeypatch,
) -> None:
    seat = tmp_path / "fixture-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    monkeypatch.setattr(
        reaper,
        "_native_open_file_snapshot",
        lambda *_args, **_kwargs: {path_key: (True, "")},
    )
    assert seat_dedupe._seat_has_open_handles(seat, 2) is False


@pytest.mark.parametrize("result", [None, {"unused": (True, "")}])
def test_seat_idle_gate_fails_closed_on_incomplete_native_snapshot(
    tmp_path: Path, monkeypatch, result,
) -> None:
    seat = tmp_path / "fixture-seat"
    seat.mkdir()
    monkeypatch.setattr(
        reaper,
        "_native_open_file_snapshot",
        lambda *_args, **_kwargs: result,
    )
    with pytest.raises(OSError):
        seat_dedupe._seat_has_open_handles(seat, 2)


def test_seat_idle_gate_fails_closed_on_unknown_native_snapshot(
    tmp_path: Path, monkeypatch,
) -> None:
    seat = tmp_path / "fixture-seat"
    seat.mkdir()
    path_key = os.path.abspath(seat)
    monkeypatch.setattr(
        reaper,
        "_native_open_file_snapshot",
        lambda *_args, **_kwargs: {path_key: (False, "lsof_unknown")},
    )
    with pytest.raises(OSError):
        seat_dedupe._seat_has_open_handles(seat, 2)


def _cow_xattr(action: str, path: Path, value: str = "keep") -> bytes:
    args = ["xattr", "-w", "user.probe", value, str(path)] if action == "set" else [
        "xattr", "-p", "user.probe", str(path)
    ] if action == "get" else ["xattr", "-d", "user.probe", str(path)]
    result = subprocess.run(args, check=True, capture_output=True)
    return result.stdout.strip()


def _cow_acl(add: bool, path: Path) -> None:
    args = ["chmod", "+a" if add else "-a", "everyone deny write", str(path)]
    subprocess.run(args, check=True, capture_output=True)


def _cow_forbid_replace(monkeypatch, path: Path) -> None:
    local_os = SimpleNamespace(**vars(os))
    replace = local_os.replace

    def guarded(source, destination):
        assert destination != path
        return replace(source, destination)

    local_os.replace = guarded
    monkeypatch.setattr(seat_dedupe, "os", local_os)


@pytest.mark.parametrize(
    ("destination_value", "expected_clones"), [("same", 1), ("different", 0)]
)
def test_seat_dedupe_compares_extended_attributes(
    tmp_path: Path, monkeypatch, destination_value: str, expected_clones: int,
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target = _cow_pool_seats(project, [source_commit, target_commit])
    source_file = source / "source.txt"
    destination = target / "target.txt"
    _cow_xattr("set", source_file, "same")
    _cow_xattr("set", destination, destination_value)
    source_xattrs = seat_dedupe._extended_attributes(source_file)
    destination_xattrs = seat_dedupe._extended_attributes(destination)
    assert source_xattrs is not None and destination_xattrs is not None
    before_inode = destination.stat().st_ino

    report = _cow_dedupe(project)

    assert report["files_cloned"] == expected_clones
    after_xattrs = seat_dedupe._extended_attributes(destination)
    assert after_xattrs is not None
    if expected_clones:
        assert source_xattrs == destination_xattrs
        assert after_xattrs == destination_xattrs
        assert _cow_xattr("get", destination) == b"same"
        assert seat_dedupe._private_bytes(destination) == 0
    else:
        assert destination.stat().st_ino == before_inode
        assert after_xattrs == destination_xattrs
        assert _cow_xattr("get", destination) == destination_value.encode()


def test_seat_dedupe_ignores_only_provenance_xattr(
    tmp_path: Path, monkeypatch,
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target = _cow_pool_seats(project, [source_commit, target_commit])
    source_file = source / "source.txt"
    destination = target / "target.txt"
    before_inode = destination.stat().st_ino

    def xattrs(path: Path) -> dict[bytes, bytes]:
        if path == source_file:
            provenance = b"source-process"
        elif path == destination:
            provenance = b"destination-process"
        else:
            assert path.suffix == ".clone"
            provenance = b"sweep-process"
        return {
            b"com.apple.provenance": provenance,
            b"user.fixture": b"same-content-metadata",
        }

    monkeypatch.setattr(seat_dedupe, "_extended_attributes", xattrs)

    report = _cow_dedupe(project)

    assert report["files_cloned"] == 1
    assert report["skip_counts"]["files"]["xattr_differ"] == 0
    assert destination.stat().st_ino != before_inode
    assert seat_dedupe._private_bytes(destination) == 0


def test_seat_dedupe_still_rejects_other_xattr_differences(
    tmp_path: Path, monkeypatch,
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target = _cow_pool_seats(project, [source_commit, target_commit])
    source_file = source / "source.txt"
    destination = target / "target.txt"
    before_inode = destination.stat().st_ino
    source_xattrs = {
        b"com.apple.provenance": b"source-process",
        b"com.apple.lastuseddate#PS": b"source-value",
    }
    destination_xattrs = {
        b"com.apple.provenance": b"destination-process",
        b"com.apple.lastuseddate#PS": b"destination-value",
    }

    def xattrs(path: Path) -> dict[bytes, bytes]:
        return source_xattrs if path == source_file else destination_xattrs

    monkeypatch.setattr(seat_dedupe, "_extended_attributes", xattrs)

    report = _cow_dedupe(project)

    assert not seat_dedupe._xattrs_match(source_xattrs, destination_xattrs)
    assert report["files_cloned"] == 0
    assert report["skip_counts"]["files"]["xattr_differ"] == 1
    assert destination.stat().st_ino == before_inode


def test_seat_dedupe_keeps_destination_when_donor_xattrs_change_after_precheck(
    tmp_path: Path, monkeypatch,
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target = _cow_pool_seats(project, [source_commit, target_commit])
    source_file = source / "source.txt"
    destination = target / "target.txt"
    _cow_xattr("set", source_file, "same")
    _cow_xattr("set", destination, "same")
    destination_xattrs = seat_dedupe._extended_attributes(destination)
    assert destination_xattrs is not None
    before_inode = destination.stat().st_ino
    clone_apfs_file = seat_dedupe._clone_apfs_file

    def change_donor_xattrs_then_clone(source_path: Path, staged_path: Path) -> None:
        assert source_path == source_file
        _cow_xattr("set", source_path, "changed")
        clone_apfs_file(source_path, staged_path)

    monkeypatch.setattr(seat_dedupe, "_clone_apfs_file", change_donor_xattrs_then_clone)

    report = _cow_dedupe(project)

    assert report["files_cloned"] == 0
    assert destination.stat().st_ino == before_inode
    assert seat_dedupe._extended_attributes(destination) == destination_xattrs
    assert _cow_xattr("get", destination) == b"same"


def test_seat_dedupe_skips_hardlinked_files(tmp_path: Path, monkeypatch) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    hardlink_file = seats[1] / "shared.txt"
    alias = tmp_path / "hardlink-alias"
    os.link(hardlink_file, alias)
    hardlink_inode = hardlink_file.stat().st_ino

    _cow_dedupe(project)

    assert hardlink_file.stat().st_ino == hardlink_inode
    assert os.stat(alias).st_ino == hardlink_inode
    alias.unlink()


def test_seat_dedupe_skips_files_with_an_acl(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    for checkout in [project, *seats]:
        _age_cow_checkout(checkout)
    target = seats[0] / "shared.txt"
    inode = target.stat().st_ino
    try:
        _cow_acl(True, target)
    except subprocess.CalledProcessError:
        pytest.skip("setting a fixture ACL is unavailable")
    try:
        if hasattr(seat_dedupe, "_has_acl"):
            assert seat_dedupe._has_acl(target)
        _cow_forbid_replace(monkeypatch, target)
        _cow_dedupe(project, age_files=False)
        assert target.stat().st_ino == inode
        assert _cow_git("status", "--porcelain", cwd=seats[0]) == ""
    finally:
        _cow_acl(False, target)


def test_seat_dedupe_skips_immutable_files(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    immutable_file = seats[0] / "shared.txt"
    immutable_flag = getattr(stat, "UF_IMMUTABLE", 0x2)
    try:
        os.chflags(immutable_file, immutable_flag)
    except OSError:
        pytest.skip("setting BSD immutable flags is unavailable")
    immutable_inode = immutable_file.stat().st_ino
    try:
        _cow_forbid_replace(monkeypatch, immutable_file)
        _cow_dedupe(project)
        assert immutable_file.stat().st_ino == immutable_inode
        assert all(_cow_git("status", "--porcelain", cwd=seat) == "" for seat in seats)
    finally:
        os.chflags(immutable_file, 0)


@pytest.mark.parametrize("killpoint", ["before", "during", "after"])
def test_seat_dedupe_sigkill_keeps_status_and_next_pass_cleans_scratch(
    tmp_path: Path, monkeypatch, killpoint: str
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    for checkout in [project, *seats]:
        _age_cow_checkout(checkout)
    before = {
        seat: _cow_git("status", "--porcelain", cwd=seat) for seat in seats
    }
    code = r'''
import os, signal, sys
from pathlib import Path
sys.path.insert(0, sys.argv[2])
import goalflight_seat_dedupe as d
d._seat_has_open_handles = lambda *_args, **_kwargs: False
point = sys.argv[3]
clone = d._clone_apfs_file
replace = os.replace
if point == "before":
    def kill_after_clone(source, temporary):
        clone(source, temporary)
        os.kill(os.getpid(), signal.SIGKILL)
    d._clone_apfs_file = kill_after_clone
elif point == "during":
    def kill_at_replace(source, destination):
        os.kill(os.getpid(), signal.SIGKILL)
    os.replace = kill_at_replace
else:
    def kill_after_replace(source, destination):
        replace(source, destination)
        os.kill(os.getpid(), signal.SIGKILL)
    os.replace = kill_after_replace
def inactive(record, probe):
    return True, "fixture"
d.dedupe_pool(Path(sys.argv[1]), records=[], identity_probe=lambda r, _timeout: (True, "fixture"), identity_inactive=inactive)
'''
    process = subprocess.Popen(
        [sys.executable, "-c", code, str(project), str(ROOT / "scripts"), killpoint],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    assert process.wait(timeout=30) == -signal.SIGKILL
    assert {
        seat: _cow_git("status", "--porcelain", cwd=seat) for seat in seats
    } == before
    scratch = project / "worktrees" / ".goalflight-dedupe-tmp"
    assert scratch.is_dir()
    stale_passes = list(scratch.iterdir())
    assert len(stale_passes) == 1
    assert stale_passes[0].name.startswith(f"{process.pid}-")
    _cow_dedupe(project)
    assert list(scratch.iterdir()) == []
    assert {
        seat: _cow_git("status", "--porcelain", cwd=seat) for seat in seats
    } == before


def test_seat_dedupe_checks_lsof_once_under_each_processing_lock(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    import goalflight_worktree_pool

    assert len(seats) >= 2
    checked = []

    def inspect_under_lock(seat, _timeout, *, deadline=None):
        checked.append(seat)
        locks, error = seat_dedupe._try_hold_seat_locks(
            project, seat, goalflight_worktree_pool,
            deadline=time.monotonic() + 5,
        )
        assert locks is None, error
        return False

    monkeypatch.setattr(
        seat_dedupe, "_seat_has_open_handles", inspect_under_lock, raising=False,
    )
    _cow_dedupe(project, seat_busy=inspect_under_lock)
    assert set(checked) == set(seats)
    assert len(checked) == len(seats)
    for seat in seats:
        locks, error = seat_dedupe._try_hold_seat_locks(
            project, seat, goalflight_worktree_pool,
            deadline=time.monotonic() + 30,
        )
        assert locks is not None, error
        for descriptor in reversed(locks):
            os.close(descriptor)


def test_seat_dedupe_processes_a_finished_inspection_while_another_is_slow(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    slow_seat, fast_seat = seats[0], seats[-1]
    slow_inspection_started = threading.Event()
    release_slow_inspection = threading.Event()
    fast_seat_replacement_started = threading.Event()
    clone = seat_dedupe._clone_if_unchanged
    original_liveness = seat_dedupe._seat_has_live_worker
    liveness_calls = {seat: 0 for seat in seats}

    def inspect_liveness(seat: Path, *args, **kwargs):
        first_call = liveness_calls[seat] == 0
        liveness_calls[seat] += 1
        if seat == slow_seat and first_call:
            slow_inspection_started.set()
            if not release_slow_inspection.wait(timeout=10):
                raise TimeoutError("slow seat inspection was not released")
        elif seat == fast_seat and first_call:
            assert slow_inspection_started.wait(timeout=5)
        return original_liveness(seat, *args, **kwargs)

    def record_fast_replacement(*args, **kwargs):
        if kwargs["destination_root"] == fast_seat:
            fast_seat_replacement_started.set()
        return clone(*args, **kwargs)

    monkeypatch.setattr(seat_dedupe, "_clone_if_unchanged", record_fast_replacement)
    monkeypatch.setattr(seat_dedupe, "_seat_has_live_worker", inspect_liveness)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as caller:
        run = caller.submit(_cow_dedupe, project)
        try:
            assert fast_seat_replacement_started.wait(timeout=5)
            assert not release_slow_inspection.is_set()
        finally:
            release_slow_inspection.set()
        report = run.result(timeout=30)

    assert report["files_cloned"] >= 1


def test_seat_dedupe_releases_queued_inspection_locks(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    import goalflight_worktree_pool

    indexed: set[Path] = set()
    index_guard = threading.Lock()
    all_indexed = threading.Event()
    index_files = seat_dedupe._git_index_files
    clone = seat_dedupe._clone_if_unchanged
    queued_lock_was_free = []

    def record_index(checkout: Path, **kwargs):
        files = index_files(checkout, **kwargs)
        if checkout in seats:
            with index_guard:
                indexed.add(checkout)
                if len(indexed) == len(seats):
                    all_indexed.set()
        return files

    def check_queued_lock(*args, **kwargs):
        current = kwargs["destination_root"]
        queued = next(seat for seat in seats if seat != current)
        if all_indexed.wait(timeout=5):
            end = time.monotonic() + 2
            while time.monotonic() < end:
                locks, _error = seat_dedupe._try_hold_seat_locks(
                    project, queued, goalflight_worktree_pool, deadline=end,
                )
                if locks is not None:
                    for descriptor in reversed(locks):
                        os.close(descriptor)
                    queued_lock_was_free.append(True)
                    break
                time.sleep(0.01)
        return clone(*args, **kwargs)

    monkeypatch.setattr(seat_dedupe, "_git_index_files", record_index)
    monkeypatch.setattr(seat_dedupe, "_clone_if_unchanged", check_queued_lock)
    report = _cow_dedupe(project)

    assert report["files_cloned"] >= 1
    assert queued_lock_was_free


def test_seat_dedupe_obeys_its_per_pass_time_budget(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    monkeypatch.setattr(
        seat_dedupe, "_PASS_BUDGET_SECONDS", 0.000001, raising=False
    )
    open_calls = []
    monkeypatch.setattr(
        seat_dedupe, "_seat_has_open_handles", lambda seat, _timeout, *, deadline=None: open_calls.append(seat) or False,
        raising=False,
    )
    report = _cow_dedupe(project)
    assert report["files_cloned"] == 0
    assert open_calls == []
    assert all((seat / "shared.txt").stat().st_nlink == 1 for seat in seats)


def test_seat_dedupe_shares_before_budget_expires_after_two_seats(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, target, later = _cow_pool_seats(
        project, [source_commit, target_commit, target_commit]
    )
    clock = [100.0]

    with monkeypatch.context() as budget_patch:
        budget_patch.setattr(seat_dedupe.time, "monotonic", lambda: clock[0])
        budget_patch.setattr(seat_dedupe, "_PASS_BUDGET_SECONDS", 10)
        clone = seat_dedupe._clone_if_unchanged

        def clone_then_expire(*args, **kwargs):
            shared = clone(*args, **kwargs)
            if shared:
                clock[0] = kwargs["deadline"] + 1
            return shared

        budget_patch.setattr(seat_dedupe, "_clone_if_unchanged", clone_then_expire)
        first = _cow_dedupe(project)

    assert first["seats_scanned"] == 2
    assert first["files_cloned"] == 1
    target_private = seat_dedupe._private_bytes(target / "target.txt")
    later_private = seat_dedupe._private_bytes(later / "target.txt")
    assert (target_private == 0) != (later_private == 0)

    second = _cow_dedupe(project)
    assert second["files_cloned"] == 1
    assert seat_dedupe._private_bytes(target / "target.txt") == 0
    assert seat_dedupe._private_bytes(later / "target.txt") == 0


def test_seat_dedupe_caps_each_seat_and_releases_locks(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    source_commit, target_commit = _cow_empty_base(project)
    source, capped, later = _cow_pool_seats(
        project, [source_commit, target_commit, target_commit]
    )
    for seat in (capped, later):
        (seat / "target2.txt").write_bytes(b"shared across seats\n")
        _cow_git("add", "target2.txt", cwd=seat)

    clock = threading.local()
    clock.now = 100.0
    budget = 5
    original_clone = seat_dedupe._clone_if_unchanged
    expired = False
    checked = []

    with monkeypatch.context() as budget_patch:
        budget_patch.setattr(
            seat_dedupe.time, "monotonic", lambda: getattr(clock, "now", 100.0)
        )
        budget_patch.setattr(seat_dedupe, "_PASS_BUDGET_SECONDS", 1000)
        budget_patch.setattr(seat_dedupe, "_SEAT_BUDGET_SECONDS", budget)

        def clone_then_expire(*args, **kwargs):
            nonlocal expired
            shared = original_clone(*args, **kwargs)
            if kwargs["destination_root"] == capped and shared and not expired:
                expired = True
                clock.now = kwargs["deadline"] + 0.1
            return shared

        def check_previous_lock(
            seat: Path, _timeout: float, *, deadline: float | None = None,
        ) -> bool:
            checked.append(seat)
            return False

        budget_patch.setattr(
            seat_dedupe, "_clone_if_unchanged", clone_then_expire
        )
        budget_patch.setattr(
            seat_dedupe, "_seat_has_open_handles", check_previous_lock
        )
        report = _cow_dedupe(project, seat_busy=check_previous_lock)

    assert all(seat in checked for seat in (source, capped, later))
    assert report["skip_counts"]["seats"]["seat_budget"] == 1
    assert report["files_cloned"] == 3
    assert seat_dedupe._private_bytes(capped / "target.txt") == 0
    assert seat_dedupe._private_bytes(capped / "target2.txt") > 0
    assert seat_dedupe._private_bytes(later / "target.txt") == 0
    assert seat_dedupe._private_bytes(later / "target2.txt") == 0


def test_seat_dedupe_uses_one_fresh_seat_lsof_check_before_processing(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    target = seats[0]
    target_checks = 0

    def become_busy(
        seat: Path, _timeout: float, *, deadline: float | None = None,
    ) -> bool:
        nonlocal target_checks
        if seat == target:
            target_checks += 1
            return True
        return False

    report = _cow_dedupe(project, seat_busy=become_busy)

    assert target_checks == 1
    assert report["skip_counts"]["seats"]["lsof_busy"] >= 1
    assert seat_dedupe._private_bytes(target / "shared.txt") > 0


def test_seat_dedupe_releases_unprocessed_locks_at_pass_deadline(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    clock = [100.0]
    simultaneous_inspections = threading.Barrier(len(seats))
    inspected = set()
    inspection_guard = threading.Lock()
    index_files = seat_dedupe._git_index_files
    clone = seat_dedupe._clone_if_unchanged
    expired = False

    def simultaneous_index(checkout: Path, **kwargs):
        if checkout not in seats:
            return index_files(checkout, **kwargs)
        with inspection_guard:
            first_check = checkout not in inspected
            inspected.add(checkout)
        if first_check:
            simultaneous_inspections.wait(timeout=5)
        return index_files(checkout, **kwargs)

    def clone_then_expire(*args, **kwargs):
        nonlocal expired
        shared = clone(*args, **kwargs)
        if shared and not expired:
            expired = True
            clock[0] = 111.0
        return shared

    with monkeypatch.context() as budget_patch:
        budget_patch.setattr(seat_dedupe.time, "monotonic", lambda: clock[0])
        budget_patch.setattr(seat_dedupe, "_PASS_BUDGET_SECONDS", 10)
        budget_patch.setattr(seat_dedupe, "_SEAT_BUDGET_SECONDS", 5)
        budget_patch.setattr(seat_dedupe, "_git_index_files", simultaneous_index)
        budget_patch.setattr(seat_dedupe, "_clone_if_unchanged", clone_then_expire)
        report = _cow_dedupe(project)

    assert report["files_cloned"] == 1
    import goalflight_worktree_pool

    for seat in seats:
        locks, error = seat_dedupe._try_hold_seat_locks(
            project, seat, goalflight_worktree_pool,
            deadline=time.monotonic() + 30,
        )
        assert locks is not None, error
        for descriptor in reversed(locks):
            os.close(descriptor)


def test_seat_dedupe_does_not_count_budget_after_finishing_files(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)

    report = _cow_dedupe(project)

    assert report["files_cloned"] == len(seats)
    assert report["skip_counts"]["seats"]["seat_budget"] == 0


def test_stalled_ps_identity_probe_respects_the_remaining_pass_budget(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    import goalflight_ledger

    budget = 5.0
    monkeypatch.setattr(seat_dedupe, "_PASS_BUDGET_SECONDS", budget)
    monkeypatch.setattr(goalflight_ledger.goalflight_compat, "pid_liveness", lambda _pid: True)
    monkeypatch.setattr(
        goalflight_ledger.goalflight_compat,
        "process_start_identity",
        lambda pid: {"pid": pid, "start_token": "fixture"},
    )
    timeouts = []

    def stalled_ps(args, **kwargs):
        timeout = kwargs["timeout"]
        timeouts.append(timeout)
        time.sleep(timeout)
        raise subprocess.TimeoutExpired(args, timeout)

    monkeypatch.setattr(
        goalflight_ledger.goalflight_subprocess, "run_with_deadline", stalled_ps,
    )
    record = {
        "worker_pid": 424242,
        "worker_identity": {"pid": 424242, "start_token": "fixture"},
        "worker_cwd": str(seats[0]),
    }
    destination = seats[0] / "shared.txt"
    before_destination = (destination.stat().st_ino, destination.read_bytes())

    started = time.monotonic()
    deadline = started + budget
    seat_dedupe._dedupe_pool(
        project,
        records=[record],
        identity_probe=goalflight_ledger.identity_matches,
        identity_inactive=reaper._identity_inactive,
        deadline=deadline,
        identity_snapshot_probe=lambda rows, remaining: reaper._identity_snapshot_probe(
            rows, goalflight_ledger.identity_matches, deadline=remaining,
        ),
    )
    elapsed = time.monotonic() - started

    assert timeouts and all(0 < timeout <= budget for timeout in timeouts)
    assert elapsed <= budget + 0.25
    assert (destination.stat().st_ino, destination.read_bytes()) == before_destination


def test_slow_content_comparison_aborts_before_replacing_destination(
    tmp_path: Path, monkeypatch
) -> None:
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    source.write_bytes(b"same bytes\n")
    destination.write_bytes(b"same bytes\n")
    before = (destination.stat().st_ino, destination.read_bytes())

    monkeypatch.setattr(
        seat_dedupe,
        "_file_info",
        lambda path, **kwargs: (
            path.lstat(),
            1 if kwargs["needs_private_bytes"] and path == destination else 0,
        ),
    )
    monkeypatch.setattr(seat_dedupe, "_extended_attributes", lambda _path: {})
    monkeypatch.setattr(
        seat_dedupe,
        "_clone_apfs_file",
        lambda first, second: shutil.copyfile(first, second),
    )
    original_open = Path.open
    read_calls = []
    elapsed_clock = [0.0]
    monkeypatch.setattr(seat_dedupe.time, "monotonic", lambda: elapsed_clock[0])

    class SlowReader:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.stream.close()

        def read(self, size):
            read_calls.append(size)
            elapsed_clock[0] += 0.08
            return self.stream.read(size)

    def slow_open(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        return SlowReader(stream) if path.parent == scratch else stream

    monkeypatch.setattr(Path, "open", slow_open)
    shared = seat_dedupe._clone_if_unchanged(
        source,
        destination,
        scratch,
        source_root=tmp_path,
        source_index_path=b"source",
        destination_root=tmp_path,
        destination_index_path=b"destination",
        device=destination.stat().st_dev,
        now_ns=time.time_ns(),
        deadline=0.04,
    )

    assert shared == 0
    assert read_calls == [1024 * 1024]
    assert elapsed_clock[0] <= 0.04 + 0.08
    assert (destination.stat().st_ino, destination.read_bytes()) == before


def test_slow_final_xattr_reads_abort_before_replacing_destination(
    tmp_path: Path, monkeypatch
) -> None:
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    source.write_bytes(b"same bytes\n")
    destination.write_bytes(b"same bytes\n")
    before = (destination.stat().st_ino, destination.read_bytes())
    monkeypatch.setattr(
        seat_dedupe,
        "_file_info",
        lambda path, **kwargs: (
            path.lstat(),
            1 if kwargs["needs_private_bytes"] and path == destination else 0,
        ),
    )
    xattr_reads = []
    elapsed_clock = [0.0]

    def slow_xattr_read(_path: Path) -> dict[bytes, bytes]:
        xattr_reads.append(_path)
        if len(xattr_reads) > 2:
            elapsed_clock[0] += 0.03
        return {}

    monkeypatch.setattr(seat_dedupe, "_extended_attributes", slow_xattr_read)
    monkeypatch.setattr(
        seat_dedupe,
        "_clone_apfs_file",
        lambda first, second: shutil.copyfile(first, second),
    )
    monkeypatch.setattr(seat_dedupe.time, "monotonic", lambda: elapsed_clock[0])

    shared = seat_dedupe._clone_if_unchanged(
        source,
        destination,
        scratch,
        source_root=tmp_path,
        source_index_path=b"source",
        destination_root=tmp_path,
        destination_index_path=b"destination",
        device=destination.stat().st_dev,
        now_ns=time.time_ns(),
        deadline=0.04,
    )

    assert shared == 0
    assert len(xattr_reads) == 4
    assert elapsed_clock[0] >= 0.04
    assert (destination.stat().st_ino, destination.read_bytes()) == before


def test_seat_dedupe_skips_recently_modified_files(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    destination = seats[-1] / "shared.txt"
    inode = destination.stat().st_ino
    report = _cow_dedupe(project, age_files=False)
    assert report["files_cloned"] == 0
    assert destination.stat().st_ino == inode


def test_seat_dedupe_uses_only_read_only_git_with_optional_locks_disabled(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    project, seats = _simple_cow_pool(tmp_path, monkeypatch)
    git_dir = project / ".git"
    filter_marker = git_dir / "lfs-clean-ran"
    clean_filter = shlex.join([
        sys.executable,
        "-c",
        "from pathlib import Path; import sys; Path(sys.argv[1]).write_text('ran'); sys.stdout.buffer.write(sys.stdin.buffer.read())",
        str(filter_marker),
    ])
    _cow_git("config", "filter.lfs.clean", clean_filter, cwd=project)
    _cow_git("config", "filter.lfs.smudge", "cat", cwd=project)
    _cow_git("config", "filter.lfs.required", "true", cwd=project)
    (project / ".gitattributes").write_text("payload.lfs filter=lfs\n", encoding="utf-8")
    _cow_git("add", ".gitattributes", cwd=project)
    _cow_git("commit", "--quiet", "-m", "filter attributes", cwd=project)
    (project / "payload.lfs").write_bytes(b"large object payload\n")
    _cow_git("add", "payload.lfs", cwd=project)
    assert filter_marker.exists()
    filter_marker.unlink()
    _cow_git("commit", "--quiet", "-m", "filtered payload", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    for seat in seats:
        _cow_git("checkout", "--quiet", "--detach", commit, cwd=seat)
    for checkout in [project, *seats]:
        _age_cow_checkout(checkout)
    _cow_git("-c", "core.fsmonitor=false", "status", "--porcelain", cwd=seats[0])
    assert filter_marker.exists()
    filter_marker.unlink()
    _cow_git("config", "core.fsmonitor", "true", cwd=project)

    def git_dir_state() -> dict[str, tuple[int, int, int, bytes | None]]:
        state = {}
        for directory, dirs, files in os.walk(git_dir):
            for name in [*dirs, *files]:
                path = Path(directory) / name
                info = path.lstat()
                content = path.read_bytes() if stat.S_ISREG(info.st_mode) else None
                state[str(path.relative_to(git_dir))] = (
                    info.st_mode, info.st_size, info.st_mtime_ns, content,
                )
        return state

    before_git_dir = git_dir_state()
    import goalflight_subprocess

    run = goalflight_subprocess.run_with_deadline
    git_commands = []

    def read_only_git(args, **kwargs):
        if args[0] == "git":
            env = kwargs.get("env") or os.environ
            git_commands.append((args, env.get("GIT_OPTIONAL_LOCKS")))
        return run(args, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", read_only_git)
    _cow_dedupe(project, age_files=False)
    assert git_commands
    assert all(optional_locks == "0" for _args, optional_locks in git_commands)
    assert all(
        any(args[index:index + 2] == ["-c", "core.fsmonitor=false"] for index in range(len(args) - 1))
        for args, _locks in git_commands
    )
    forbidden = {
        "add", "checkout", "reset", "update-index", "write-tree", "commit",
        "hash-object", "read-tree", "apply", "merge", "rebase", "clean", "status",
    }
    assert all(not forbidden.intersection(args) for args, _locks in git_commands)
    assert git_dir_state() == before_git_dir
    assert not filter_marker.exists()


def test_seat_dedupe_uses_one_deadline_across_pools(monkeypatch) -> None:
    roots = {Path("fixture-a"), Path("fixture-b")}
    deadlines = []
    monkeypatch.setattr(seat_dedupe, "_PASS_BUDGET_SECONDS", 900)
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pool",
        lambda root, **kwargs: deadlines.append(kwargs["deadline"]) or {
            "seats_scanned": 0,
            "files_cloned": 0,
            "bytes_shared": 0,
            "errors": [],
        },
    )

    report = seat_dedupe._dedupe_pools(
        roots,
        records=[],
        identity_probe=lambda _record: (True, "fixture"),
        identity_inactive=lambda _record, _probe: (True, "fixture"),
    )

    assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
    assert report == {
        "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0, "errors": [],
        "skip_counts": seat_dedupe._new_skip_counts(),
    }


def test_terminal_no_cwd_record_without_pid_does_not_block_seat() -> None:
    result = seat_dedupe._seat_has_live_worker(
        Path("/seat"),
        [{"state": "complete"}],
        lambda _record, _deadline: (False, "no_pid"),
        reaper._identity_inactive,
        time.monotonic() + 5,
    )

    assert result == (False, None)


def test_nonterminal_no_cwd_record_without_pid_still_blocks_seat() -> None:
    result = seat_dedupe._seat_has_live_worker(
        Path("/seat"),
        [{"state": "running"}],
        lambda _record, _deadline: (False, "no_pid"),
        reaper._identity_inactive,
        time.monotonic() + 5,
    )

    assert result == (True, "unknown_liveness")


def test_terminal_no_cwd_record_with_indeterminate_pid_still_blocks_seat() -> None:
    result = seat_dedupe._seat_has_live_worker(
        Path("/seat"),
        [{"state": "complete", "worker_pid": 123}],
        lambda _record, _deadline: (False, "identity_indeterminate"),
        reaper._identity_inactive,
        time.monotonic() + 5,
    )

    assert result == (True, "unknown_liveness")


def test_scratch_cleanup_removes_only_dead_passes(tmp_path: Path, monkeypatch) -> None:
    scratch = tmp_path / "scratch"
    live_pid = os.getpid()
    dead_pass = scratch / "99999999-111"
    live_pass = scratch / f"{live_pid}-222"
    dead_pass.mkdir(parents=True)
    live_pass.mkdir()
    (dead_pass / "leftover.clone").write_bytes(b"stale")
    (live_pass / "active.clone").write_bytes(b"active")
    monkeypatch.setattr(seat_dedupe, "_pid_is_alive", lambda pid: pid == live_pid)

    assert seat_dedupe._clear_stale_scratch(scratch, time.monotonic() + 5)
    assert not dead_pass.exists()
    assert (live_pass / "active.clone").read_bytes() == b"active"


def test_seat_dedupe_skips_held_live_and_nonregular_or_dirty_files(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    import goalflight_worktree_pool

    project = tmp_path / "project"
    nested = tmp_path / "nested"
    nested.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=nested)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=nested)
    _cow_git("config", "user.email", "test@example.invalid", cwd=nested)
    (nested / "nested.txt").write_bytes(b"submodule file\n")
    _cow_git("add", "nested.txt", cwd=nested)
    _cow_git("commit", "--quiet", "-m", "nested", cwd=nested)

    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    (project / "clean.txt").write_bytes(b"clean copy\n")
    (project / "modified.txt").write_bytes(b"committed\n")
    (project / "link").symlink_to("clean.txt")
    _cow_git("add", "clean.txt", "modified.txt", "link", cwd=project)
    _cow_git(
        "-c", "protocol.file.allow=always", "submodule", "add", "--quiet",
        str(nested), "module", cwd=project,
    )
    _cow_git("commit", "--quiet", "-m", "fixture", cwd=project)
    commit = _cow_git("rev-parse", "HEAD", cwd=project)
    leases = [
        goalflight_worktree_pool.acquire_worktree_seat(project, f"cow-skips-{i}")
        for i in range(3)
    ]
    idle, live, held = [lease.path for lease in leases]
    try:
        for lease in leases:
            _cow_git("checkout", "--quiet", "--detach", commit, cwd=lease.path)
        for lease in leases[:2]:
            lease.release()
        for seat in (idle, live, held):
            _cow_materialize_private_files(seat)
        _cow_git(
            "-c", "protocol.file.allow=always", "submodule", "update", "--init", "--quiet",
            "module", cwd=idle,
        )
        modified = idle / "modified.txt"
        modified.write_bytes(b"local edit\n")
        untracked = idle / "untracked.txt"
        untracked.write_bytes(b"leave alone\n")
        nested_file = idle / "module" / "nested.txt"
        nested_before = (nested_file.stat().st_ino, nested_file.read_bytes())
        dirty_before = (modified.stat().st_ino, modified.read_bytes())
        untracked_before = (untracked.stat().st_ino, untracked.read_bytes())
        link_before = (os.readlink(idle / "link"), (idle / "link").lstat().st_ino)
        live_before = ((live / "clean.txt").stat().st_ino, (live / "clean.txt").read_bytes())
        held_before = ((held / "clean.txt").stat().st_ino, (held / "clean.txt").read_bytes())
        reference_before = ((project / "clean.txt").stat().st_ino, (project / "clean.txt").read_bytes())
        record = {"state": "running", "worker_cwd": str(live)}

        report = _cow_dedupe(
            project,
            records=[record],
            identity_probe=lambda _record: (True, "live"),
        )

        assert report["seats_scanned"] == 3
        assert report["files_cloned"] == 2
        assert report["skip_counts"]["seats"]["live"] == 1
        assert report["skip_counts"]["seats"]["lock_busy"] == 1
        assert report["bytes_shared"] == len(b"clean copy\n") + (project / ".gitmodules").stat().st_size
        assert (idle / "clean.txt").read_bytes() == (project / "clean.txt").read_bytes()
        assert (modified.stat().st_ino, modified.read_bytes()) == dirty_before
        assert (untracked.stat().st_ino, untracked.read_bytes()) == untracked_before
        assert (os.readlink(idle / "link"), (idle / "link").lstat().st_ino) == link_before
        assert (nested_file.stat().st_ino, nested_file.read_bytes()) == nested_before
        assert ((live / "clean.txt").stat().st_ino, (live / "clean.txt").read_bytes()) == live_before
        assert ((held / "clean.txt").stat().st_ino, (held / "clean.txt").read_bytes()) == held_before
        assert ((project / "clean.txt").stat().st_ino, (project / "clean.txt").read_bytes()) == reference_before
    finally:
        leases[2].release()


def test_seat_dedupe_skips_when_the_pool_allocation_lock_is_held(
    tmp_path: Path, monkeypatch
) -> None:
    if sys.platform != "darwin":
        pytest.skip("APFS clonefile is available on macOS")
    _fixture_tree(tmp_path, monkeypatch)
    import goalflight_worktree_pool

    project = tmp_path / "project"
    project.mkdir()
    _cow_git("init", "--quiet", "-b", "main", cwd=project)
    _cow_git("config", "user.name", "Goal Flight Test", cwd=project)
    _cow_git("config", "user.email", "test@example.invalid", cwd=project)
    (project / "shared.txt").write_bytes(b"shared\n")
    _cow_git("add", "shared.txt", cwd=project)
    _cow_git("commit", "--quiet", "-m", "base", cwd=project)
    lease = goalflight_worktree_pool.acquire_worktree_seat(project, "cow-held-seat")
    try:
        seat = lease.path
        before = ((seat / "shared.txt").stat().st_ino, (seat / "shared.txt").read_bytes())
        report = _cow_dedupe(project)
        assert report["seats_scanned"] == 1
        assert report["files_cloned"] == 0
        assert ((seat / "shared.txt").stat().st_ino, (seat / "shared.txt").read_bytes()) == before
    finally:
        lease.release()


def test_sweep_reports_read_only_and_gc_exceptions(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})

    import goalflight_worktree_gc
    import goalflight_worktree_pool

    def fail_pool(_root, *, deadline=None):
        raise OSError("pool unavailable")

    def fail_gc(_argv, **_kwargs):
        raise RuntimeError("gc unavailable")

    monkeypatch.setattr(goalflight_worktree_pool, "reap_read_only_worktrees", fail_pool)
    monkeypatch.setattr(goalflight_worktree_gc, "main", fail_gc)

    result = reaper._run_sweep_body(homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead)

    assert any("read-only pool: OSError: pool unavailable" in error for error in result["cleanup_errors"])
    assert any("worktree GC: RuntimeError: gc unavailable" in error for error in result["cleanup_errors"])

def test_sweep_reports_worktree_gc_failure_details(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})

    import goalflight_worktree_gc
    import goalflight_worktree_pool

    expiry_calls = []

    def retire_pool_seats(roots, **kwargs):
        expiry_calls.append((roots, kwargs))
        return {
            "repositories": [{"repo": str(project), "summary": {"retired": 0}}],
            "errors": [],
        }

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "retire_expired_pool_seats",
        retire_pool_seats,
    )

    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees",
        lambda _root, *, deadline=None: None,
    )
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pools",
        lambda *_args, **_kwargs: {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0, "errors": [],
        },
    )

    def fail_gc(_argv, **_kwargs):
        print(json.dumps({"entries": [{
            "path": str(project / "worktrees" / "seat"),
            "outcome": "failed",
            "error": "worktree is locked",
        }]}))
        return 1

    monkeypatch.setattr(goalflight_worktree_gc, "main", fail_gc)

    result = reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert result["cleanup_errors"] == [
        f"{project}: worktree GC: {project / 'worktrees' / 'seat'}: worktree is locked"
    ]
    assert expiry_calls == [
        ([project], {"apply": True, "now": NOW.timestamp(), "deadline": None})
    ]
    assert result["pool_seat_retirement"]["repositories"] == [
        {"repo": str(project), "summary": {"retired": 0}}
    ]


def test_sweep_gc_limits_removals_to_managed_worktrees(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()

    def git(cwd: Path, *args: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(cwd), *args],
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    subprocess.run(["git", "init", "-q", "-b", "main", str(project)], check=True)
    git(project, "config", "user.email", "test@example.invalid")
    git(project, "config", "user.name", "Test")
    (project / "base.txt").write_text("base\n", encoding="utf-8")
    git(project, "add", "base.txt")
    git(project, "commit", "-qm", "init")

    external = tmp_path / "operator-worktree"
    git(project, "worktree", "add", "-q", "-b", "operator-owned", str(external))
    (external / "merged.txt").write_text("merged\n", encoding="utf-8")
    git(external, "add", "merged.txt")
    git(external, "commit", "-qm", "merged work")
    git(project, "merge", "-q", "--ff-only", "operator-owned")

    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setenv(goalflight_worktree_pool.WORKTREE_SEATS_ENV, "1")
    monkeypatch.setattr(
        seat_dedupe, "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )
    lease = goalflight_worktree_pool.acquire_worktree_seat(project, "retention-gc-test")
    seat = lease.path
    lease.release()
    _mark_managed_seat_reclaimable(ledger, project, seat, "retention-gc-test")
    base = git(project, "rev-parse", "HEAD")
    readonly, _created = goalflight_worktree_pool.shared_read_only_worktree(
        project, base=base
    )

    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})
    monkeypatch.setattr(reaper, "_expire_trace_archives", lambda _root, **_kwargs: 0)
    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees",
        lambda _root, *, deadline=None: None,
    )
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pools",
        lambda *_args, **_kwargs: {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0, "errors": [],
        },
    )

    assert goalflight_worktree_gc.main(
        [str(project), "--json"], goalflight_managed_only=True
    ) == 0
    report = json.loads(capsys.readouterr().out)
    external_entry = next(e for e in report["entries"] if Path(e["path"]) == external)
    seat_entry = next(e for e in report["entries"] if Path(e["path"]) == seat)
    readonly_entry = next(e for e in report["entries"] if Path(e["path"]) == readonly)
    assert external_entry["decision"] == "retain"
    assert external_entry["reason"] == "not goal-flight-managed"
    assert seat_entry["decision"] == "remove"
    assert readonly_entry["decision"] == "retain"
    assert readonly_entry["conditions"]["grace"]["verdict"] == "no"

    monkeypatch.setenv(goalflight_worktree_pool.WORKTREE_SEATS_ENV, "bogus")
    assert goalflight_worktree_gc.main(
        [str(project), "--json"], goalflight_managed_only=True
    ) == 0
    unknown_report = json.loads(capsys.readouterr().out)
    unknown_seat = next(e for e in unknown_report["entries"] if Path(e["path"]) == seat)
    assert unknown_seat["pool_seat"]["verdict"] == "unknown"
    assert unknown_seat["decision"] == "retain"
    assert unknown_seat["reason"] == "not goal-flight-managed"
    monkeypatch.setenv(goalflight_worktree_pool.WORKTREE_SEATS_ENV, "1")

    result = reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert external.is_dir()
    assert seat.is_dir()
    assert readonly.is_dir()
    assert result["worktree_gc_removals"] == []
    assert result["pool_seat_retirement"]["repositories"][0]["summary"]["young"] == 1


def _remint_archive_sweep_fixture(tmp_path: Path, monkeypatch):
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    project.mkdir()
    (project / ".git").mkdir()
    monkeypatch.setattr(
        reaper, "_project_roots",
        lambda _records, _errors, **_kwargs: {project},
    )
    monkeypatch.setattr(reaper, "_expire_trace_archives", lambda _root, **_kwargs: 0)
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)

    import goalflight_worktree_gc
    import goalflight_worktree_pool

    common_git_dir = tmp_path / "common-git"
    common_git_dir.mkdir()
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_git_common_dir",
        lambda _root, **_kwargs: common_git_dir,
    )
    lock_root = common_git_dir / "goalflight-worktree-seat-locks"
    lock_root.mkdir()
    for slot_number in range(1, 16):
        (lock_root / f"s-{slot_number}.lock").touch()

    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees",
        lambda _root, **_kwargs: None,
    )
    monkeypatch.setattr(
        goalflight_worktree_gc, "main", lambda *_args, **_kwargs: 0,
    )
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pools",
        lambda *_args, **_kwargs: {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
            "errors": [],
        },
    )
    return homes, ledger, project, goalflight_worktree_pool


def _seed_remint_archive(path: Path, project: Path, checkout: Path) -> None:
    path.mkdir(parents=True)
    (path / "manifest.json").write_text(
        json.dumps({
            "version": 1,
            "slot": checkout.name,
            "repo": str(project.resolve()),
            "checkout": str(checkout.resolve(strict=False)),
            "files": [],
        }),
        encoding="utf-8",
    )


def test_remint_archive_prune_bounds_git_common_dir_lookup_by_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    seat = project / "worktrees" / "s-11"
    archive_slot = pool._remint_archive_slot_root(project, seat)
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(older, project, seat)
    _seed_remint_archive(newest, project, seat)

    lookups: list[tuple[Path, float | None, float | None]] = []

    def timed_out_common_dir(
        root: Path, *, timeout: float | None = None,
        deadline: float | None = None, **_kwargs,
    ) -> Path:
        lookups.append((Path(root), timeout, deadline))
        if deadline is None or timeout is None:
            raise AssertionError("Git common-directory lookup was not deadline bounded")
        raise TimeoutError("Git common-directory lookup reached the sweep deadline")

    monkeypatch.setattr(pool, "_git_common_dir", timed_out_common_dir)
    errors: list[str] = []
    deadline = time.monotonic() + 5.0
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=deadline, errors=errors, dry_run=True,
    )

    assert pruned == 0
    assert len(lookups) == 1
    assert lookups[0][0] == project
    assert lookups[0][1] is not None
    assert lookups[0][2] == deadline
    assert older.is_dir() and newest.is_dir()
    assert any(
        "cannot establish worktree slot lock registry" in error
        for error in errors
    )


def test_remint_archive_identity_rejects_partial_fields_and_symlink_aliases(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    worktrees = project / "worktrees"
    real_ring = worktrees / "real-controller"
    real_ring.mkdir(parents=True)
    alias_ring = worktrees / "alias-controller"
    alias_ring.symlink_to(real_ring, target_is_directory=True)
    archive = pool._remint_archive_slot_root(
        project, worktrees / "s-9",
    ) / "20261001T000000.000000Z"
    _seed_remint_archive(archive, project, real_ring / "s-9")
    manifest_path = archive / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    for malformed in (
        {**manifest, "repo": ""},
        {**manifest, "slot": None},
        {key: value for key, value in manifest.items() if key != "checkout"},
        {**manifest, "checkout": 17},
    ):
        manifest_path.write_text(json.dumps(malformed), encoding="utf-8")
        assert pool._remint_archive_checkout_identity(
            archive, project, seat_name="s-9", ring_label=None,
        ) is None

    alias_manifest = {**manifest, "checkout": str(alias_ring / "s-9")}
    manifest_path.write_text(json.dumps(alias_manifest), encoding="utf-8")
    assert pool._remint_archive_checkout_identity(
        archive, project, seat_name="s-9", ring_label=None,
    ) is None


def test_remint_archives_survive_when_distinct_rings_become_symlink_aliases(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    worktrees = project / "worktrees"
    old_ring = worktrees / "old-controller"
    real_ring = worktrees / "real-controller"
    old_ring.mkdir(parents=True)
    real_ring.mkdir()

    archive_slot = pool._remint_archive_slot_root(
        project, worktrees / "s-9",
    )
    old_backup = archive_slot / "20250930T000000.000000Z"
    real_backup = archive_slot / "20251001T000000.000000Z"
    _seed_remint_archive(old_backup, project, old_ring / "s-9")
    _seed_remint_archive(real_backup, project, real_ring / "s-9")

    old_ring.rmdir()
    old_ring.symlink_to(real_ring, target_is_directory=True)

    ambiguous: list[Path] = []
    pruned = pool._prune_remint_archives(
        archive_slot,
        project_root=project,
        ring_label=None,
        ambiguous_archives=ambiguous,
    )

    assert pruned == 0
    assert old_backup.is_dir()
    assert real_backup.is_dir()
    assert ambiguous == [old_backup]


def test_seat_payload_stash_reaper_removes_only_stashes_past_24_hours(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import contextmanager

    import goalflight_worktree_pool

    project = tmp_path / "stash-reaper-project"
    worktrees = goalflight_worktree_pool.repository_worktree_root(project)
    default_stashes = worktrees / ".goalflight-seat-stash"
    ring_stashes = worktrees / "controller-a" / ".goalflight-seat-stash"
    old = default_stashes / "s-1-old-dispatch-20261011T185959.000000Z"
    old_format = default_stashes / "s-3-20261011T185957.000000Z-old-format"
    recent = ring_stashes / "s-2-recent-dispatch-20261011T190001.000000Z"
    custom_seat = tmp_path / "configured-worktree-root" / "s-7"
    custom_stash = (
        custom_seat.parent
        / ".goalflight-seat-stash"
        / "s-7-custom-owner-20261011T185958.000000Z"
    )
    malformed = default_stashes / "keep-this"
    old.mkdir(parents=True)
    old_format.mkdir()
    recent.mkdir(parents=True)
    custom_stash.mkdir(parents=True)
    malformed.mkdir()
    cutoff = NOW.timestamp() - dt.timedelta(hours=24).total_seconds()
    os.utime(old, (cutoff - 1, cutoff - 1))
    os.utime(old_format, (cutoff - 1, cutoff - 1))
    os.utime(recent, (cutoff + 1, cutoff + 1))
    os.utime(custom_stash, (cutoff - 1, cutoff - 1))

    lock_held = False
    pruned_while_locked: list[bool] = []

    @contextmanager
    def hold_mutation_lock(_project_root: Path, *, deadline: float | None = None):
        nonlocal lock_held
        lock_held = True
        try:
            yield lambda: None
        finally:
            lock_held = False

    real_rmtree = reaper.shutil.rmtree

    def record_locked_rmtree(path, *args, **kwargs):
        pruned_while_locked.append(lock_held)
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_hold_worktree_mutation_lock", hold_mutation_lock
    )
    monkeypatch.setattr(reaper.shutil, "rmtree", record_locked_rmtree)

    errors: list[str] = []
    pruned = reaper._prune_seat_payload_stashes(
        {project}, now=NOW, deadline=None, errors=errors,
        worktree_paths_by_root={project: {custom_seat}},
    )

    assert pruned == 3
    assert not old.exists()
    assert not old_format.exists()
    assert not custom_stash.exists()
    assert recent.is_dir()
    assert malformed.is_dir()
    assert pruned_while_locked == [True, True, True]
    assert errors == []


def test_sweep_prunes_remint_archives_and_keeps_newest_and_unparseable(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    never_reminted = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-1",
    )
    older_expired = never_reminted / "20260930T000000.000000Z"
    newest_expired = never_reminted / "20261001T000000.000000Z"
    _seed_remint_archive(older_expired, project, project / "worktrees" / "s-1")
    _seed_remint_archive(newest_expired, project, project / "worktrees" / "s-1")

    rotating = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-2",
    )
    redundant = rotating / "20261001T000000.000000Z"
    newest = rotating / "20261011T000000.000000Z"
    unparseable = rotating / "operator-note"
    _seed_remint_archive(redundant, project, project / "worktrees" / "s-2")
    _seed_remint_archive(newest, project, project / "worktrees" / "s-2")
    unparseable.mkdir()

    result = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
    )

    assert not older_expired.exists()
    assert newest_expired.is_dir(), "the newest archive survives even when it is expired"
    assert not redundant.exists()
    assert newest.is_dir()
    assert unparseable.is_dir()
    assert result["remint_archives_pruned"] == 2


def test_remint_archive_cap_across_projects_protects_recent_snapshots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, _, pool = _remint_archive_sweep_fixture(tmp_path, monkeypatch)
    now = dt.datetime.now(dt.timezone.utc)
    snapshots = []
    for project, minutes in (("one", 180), ("two", 90), ("two", 40), ("two", 10)):
        repo = tmp_path / project
        repo.mkdir(exist_ok=True)
        seat = repo / "worktrees" / ("s-1" if minutes >= 90 else "s-2")
        slot = pool._remint_archive_slot_root(repo, seat)
        snapshot = slot / (now - dt.timedelta(minutes=minutes)).strftime("%Y%m%dT%H%M%S.%fZ")
        _seed_remint_archive(snapshot, repo, seat)
        (snapshot / "data").write_bytes(b"x" * 1024)
        snapshots.append(snapshot)
    oldest, second, recent, newest = snapshots
    monkeypatch.setattr(pool, "REMINT_ARCHIVE_MAX_BYTES", sum(
        file.stat().st_size for snapshot in snapshots[1:] for file in snapshot.iterdir()
    ))
    projects = {tmp_path / "one", tmp_path / "two"}
    assert reaper._prune_remint_archive_fleet(projects, deadline=None, errors=[]) == 1
    assert not oldest.exists() and second.exists()
    monkeypatch.setattr(pool, "REMINT_ARCHIVE_MAX_BYTES", 0)
    assert reaper._prune_remint_archive_fleet(projects, deadline=None, errors=[]) == 1
    assert not second.exists() and recent.exists() and newest.exists()


@pytest.mark.parametrize("reason", ["unregistered", "locked", "pending"])
def test_remint_archive_cap_skips_ineligible_oldest(tmp_path: Path, monkeypatch, reason):
    _, _, project, pool = _remint_archive_sweep_fixture(tmp_path, monkeypatch)
    other = tmp_path / "unknown" if reason == "unregistered" else project
    other.mkdir(exist_ok=True)
    seat = other / "worktrees" / "s-1"
    idle = project / "worktrees" / "s-2"
    oldest = pool._remint_archive_slot_root(other, seat) / "20000101T000000.000000Z"
    newer = pool._remint_archive_slot_root(project, idle) / "20000102T000000.000000Z"
    for path, repo, checkout, gib in ((oldest, other, seat, 18), (newer, project, idle, 9)):
        _seed_remint_archive(path, repo, checkout)
        with (path / "payload").open("wb") as stream:
            stream.truncate(gib * 1024**3)

    if reason == "pending":
        pool._remint_stash_root(seat).mkdir(parents=True)
    with pool.worktree_lock_path_for_path(project, project / "worktrees" / "s-1").open("r+") as lock:
        if reason == "locked":
            fcntl.flock(lock, fcntl.LOCK_EX)
        assert reaper._prune_remint_archive_fleet({project}, deadline=None, errors=[]) == 1
    assert oldest.exists() and not newer.exists()


def test_sweep_skips_remint_archives_when_repository_root_is_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    archive_slot = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-4",
    )
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    seat = project / "worktrees" / "s-4"
    _seed_remint_archive(older, project, seat)
    _seed_remint_archive(newest, project, seat)

    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        set(), deadline=None, errors=errors,
    )

    assert pruned == 0
    assert older.is_dir()
    assert newest.is_dir()
    assert any("project root could not be established" in error for error in errors)


def test_sweep_skips_remint_archives_when_pending_stash_inspection_is_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    archive_slot = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-5",
    )
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    seat = project / "worktrees" / "s-5"
    _seed_remint_archive(older, project, seat)
    _seed_remint_archive(newest, project, seat)
    pending = pool._remint_stash_root(seat)
    original_presence = reaper.goalflight_fs.path_presence

    def unknown_pending_presence(path: Path) -> str:
        if Path(path) == pending:
            return "unknown"
        return original_presence(path)

    monkeypatch.setattr(
        reaper.goalflight_fs, "path_presence", unknown_pending_presence,
    )
    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
    )

    assert pruned == 0
    assert older.is_dir()
    assert newest.is_dir()
    assert any("cannot inspect pending remint stash" in error for error in errors)


def test_sweep_ignores_unrelated_worktree_symlink_and_prunes_safe_slot(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    worktrees = project / "worktrees"
    worktrees.mkdir()
    sibling_repo = tmp_path / "sibling-repo"
    sibling_repo.mkdir()
    (worktrees / "sample-kb-source").symlink_to(
        sibling_repo, target_is_directory=True,
    )
    seat = worktrees / "s-12"
    archive_slot = pool._remint_archive_slot_root(project, seat)
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(older, project, seat)
    _seed_remint_archive(newest, project, seat)

    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
    )

    assert pruned == 1
    assert not older.exists()
    assert newest.is_dir()
    assert (worktrees / "sample-kb-source").is_symlink()
    assert any(
        "sample-kb-source: skipping symlinked managed worktree entry" in error
        for error in errors
    )


def test_sweep_checks_legacy_controller_ring_pending_stash(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    legacy_ring = project / "worktrees" / "previous-controller"
    legacy_seat = legacy_ring / "s-6"
    legacy_seat.mkdir(parents=True)
    pending = pool._remint_stash_root(legacy_seat)
    pending.mkdir(parents=True)
    (pending / "manifest.json").write_text("{}\n", encoding="utf-8")
    ring_lock = pool.worktree_lock_path_for_path(project, legacy_seat)
    ring_lock.parent.mkdir(parents=True)
    ring_lock.touch()
    archive_slot = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-6",
    )
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(older, project, legacy_seat)
    _seed_remint_archive(newest, project, legacy_seat)

    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
    )

    assert pruned == 0
    assert older.is_dir()
    assert newest.is_dir()
    assert pending.is_dir()


def test_sweep_prunes_ring_scoped_archive_layout(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    seat = project / "worktrees" / "previous-controller" / "s-8"
    seat.mkdir(parents=True)
    lock_path = pool.worktree_lock_path_for_path(project, seat)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    archive_slot = pool._remint_archive_slot_root(project, seat)
    expired = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(expired, project, seat)
    _seed_remint_archive(newest, project, seat)

    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
    )

    assert pruned == 1
    assert not expired.exists()
    assert newest.is_dir()
    assert errors == []


def test_sweep_prunes_mixed_flat_archives_per_manifest_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    direct_seat = project / "worktrees" / "s-1"
    ring_seat = project / "worktrees" / "previous-controller" / "s-1"
    ring_seat.mkdir(parents=True)
    ring_lock = pool.worktree_lock_path_for_path(project, ring_seat)
    ring_lock.parent.mkdir(parents=True, exist_ok=True)
    ring_lock.touch()
    flat_slot = pool._remint_archive_slot_root(project, direct_seat)
    ring_old = flat_slot / "20260930T000000.000000Z"
    ring_new = flat_slot / "20261001T000000.000000Z"
    direct_old = flat_slot / "20260930T000001.000000Z"
    direct_new = flat_slot / "20261002T000000.000000Z"
    _seed_remint_archive(ring_old, project, ring_seat)
    _seed_remint_archive(ring_new, project, ring_seat)
    _seed_remint_archive(direct_old, project, direct_seat)
    _seed_remint_archive(direct_new, project, direct_seat)
    ambiguous = flat_slot / "20261003T000000.000000Z"
    ambiguous.mkdir()
    (ambiguous / "payload.bin").write_bytes(b"keep for operator review")
    ambiguous_bytes = reaper.allocated_tree_bytes(ambiguous)

    errors: list[str] = []
    ambiguous_archives: list[Path] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
        ambiguous_archives=ambiguous_archives,
    )

    assert pruned == 2
    assert not ring_old.exists()
    assert ring_new.is_dir()
    assert not direct_old.exists()
    assert direct_new.is_dir()
    assert ambiguous.is_dir()
    assert ambiguous_archives == [ambiguous]
    assert any(
        f"{ambiguous}: ambiguous remint archive retained; allocated_bytes={ambiguous_bytes}"
        in error
        for error in errors
    )


def test_remint_archive_dry_run_reports_bytes_without_deleting(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    import goalflight_worktree_gc

    monkeypatch.setattr(
        goalflight_worktree_gc,
        "ledger_index_for_dir",
        lambda *_args, **_kwargs: SimpleNamespace(records=[], unreadable=[]),
    )
    seat = project / "worktrees" / "s-1"
    archive_slot = pool._remint_archive_slot_root(project, seat)
    old = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(old, project, seat)
    _seed_remint_archive(newest, project, seat)
    ambiguous = archive_slot / "20261002T000000.000000Z"
    ambiguous.mkdir()
    (ambiguous / "payload.bin").write_bytes(b"unidentified archive")
    skipped_slot = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-2",
    )
    skipped_old = skipped_slot / "20260930T000000.000000Z"
    skipped_new = skipped_slot / "20261001T000000.000000Z"
    skipped_seat = project / "worktrees" / "s-2"
    _seed_remint_archive(skipped_old, project, skipped_seat)
    _seed_remint_archive(skipped_new, project, skipped_seat)
    pending = pool._remint_stash_root(skipped_seat)
    pending.mkdir(parents=True)
    (pending / "manifest.json").write_text("{}\n", encoding="utf-8")
    expected_free = reaper.allocated_tree_bytes(old)
    expected_ambiguous = reaper.allocated_tree_bytes(ambiguous)
    expected_skipped = reaper.allocated_tree_bytes(skipped_old) + reaper.allocated_tree_bytes(skipped_new)
    errors: list[str] = []

    report = reaper._dry_run_remint_archive_fleet(
        ledger, deadline=None, errors=errors,
    )

    assert report == {
        "would_prune_count": 1,
        "would_free_bytes": expected_free,
        "ambiguous_count": 1,
        "ambiguous_bytes": expected_ambiguous,
        "skipped_count": 2,
        "skipped_bytes": expected_skipped,
        "repositories": {
            str(project): {
                "eligible_bytes": expected_free,
                "ambiguous_bytes": expected_ambiguous,
                "skipped_bytes": expected_skipped,
            },
        },
    }
    assert old.is_dir() and newest.is_dir() and ambiguous.is_dir()


def test_sweep_holds_slot_lock_between_pending_check_and_pruning(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    seat = project / "worktrees" / "s-7"
    lock_path = pool.worktree_lock_path_for_path(project, seat)
    archive_slot = pool._remint_archive_slot_root(project, seat)
    older = archive_slot / "20260930T000000.000000Z"
    newest = archive_slot / "20261001T000000.000000Z"
    _seed_remint_archive(older, project, seat)
    _seed_remint_archive(newest, project, seat)
    pending = pool._remint_stash_root(seat)
    original_prune = pool._prune_remint_archives
    interleaving_results: list[bool] = []

    def remint_attempt_during_prune(slot_root: Path, **kwargs) -> int:
        fd = pool._open_registered_lock(
            lock_path,
            pool._lock_open_flags() & ~os.O_CREAT,
            registry_root=pool._git_common_dir(project),
            allow_create=False,
            allow_unregistered=True,
        )
        with os.fdopen(fd, "r+", encoding="utf-8") as lock_file:
            try:
                fcntl.flock(
                    lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB,
                )
            except BlockingIOError:
                interleaving_results.append(False)
            else:
                pending.mkdir(parents=True)
                interleaving_results.append(True)
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        return original_prune(slot_root, **kwargs)

    monkeypatch.setattr(
        pool, "_prune_remint_archives", remint_attempt_during_prune,
    )
    errors: list[str] = []
    pruned = reaper._prune_remint_archive_fleet(
        {project}, deadline=None, errors=errors,
    )

    assert interleaving_results == [False]
    assert not pending.exists()
    assert not older.exists()
    assert newest.is_dir()
    assert pruned == 1


def test_sweep_does_not_touch_remint_archives_with_pending_manifest(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, project, pool = _remint_archive_sweep_fixture(
        tmp_path, monkeypatch,
    )
    archive_slot = pool._remint_archive_slot_root(
        project, project / "worktrees" / "s-3",
    )
    expired = archive_slot / "20261001T000000.000000Z"
    newest = archive_slot / "20261011T000000.000000Z"
    seat = project / "worktrees" / "s-3"
    _seed_remint_archive(expired, project, seat)
    _seed_remint_archive(newest, project, seat)
    stash = project / "worktrees" / ".goalflight-seat-remint" / "s-3"
    stash.mkdir(parents=True)
    (stash / "manifest.json").write_text("{}\n", encoding="utf-8")

    result = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
    )

    assert expired.is_dir()
    assert newest.is_dir()
    assert result["remint_archives_pruned"] == 0


def test_sweep_logs_stage_timings(tmp_path: Path, monkeypatch, capsys) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    stages = (
        "dispatch_artifacts_scan", "legacy_scratch", "deletion", "traces",
        "read_only", "gc", "snapshots", "dedupe",
    )
    timings = {name: 1.25 for name in stages}
    timings.update(
        total=8.75,
        cpu={**{name: 0.25 for name in stages}, "total": 2.0},
        projects={"traces": "/project", "dedupe": "/dedupe-project"},
    )
    monkeypatch.setattr(
        reaper, "run_retention_sweep",
        lambda **_kwargs: {
            "ran": True,
            "artifacts": {"deleted_count": 0, "deleted_allocated_bytes": 0,
                          "total_allocated_bytes": 0, "scratch_deleted_count": 0,
                          "scratch_deleted_bytes": 0, "legacy_deleted_count": 0,
                          "legacy_deleted_bytes": 0, "legacy_kept_reasons": {},
                          "budget_met": False, "kept_reasons": {"open_file": 2},
                          "codex_home_maintenance": {
                              "kept_reasons": {"resume_lock_busy": 3},
                          },
                          "files_walked": 42},
            "trace_buckets": 0, "snapshots": 0, "worktree_gc": 0,
            "worktree_gc_removals": [], "read_only_pools": 0,
            "copy_on_write": {"seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0},
            "cleanup_errors": [], "timings": timings,
            "df_delta_bytes": 1_500_000_000,
            "remint_archives_pruned": 4,
            "_measurements": {
                "second_ledger_read": {"calls": 1, "wall_seconds": 0.2},
                "project_root_discovery": {
                    "calls": 1, "wall_seconds": 0.3, "roots": 2,
                },
                "external_commands": {
                    name: {"calls": count, "wall_seconds": count / 10}
                    for name, count in (("ps", 3), ("lsof", 4), ("git", 5))
                },
                "children_cpu_seconds": 0.6,
            },
        },
    )

    assert reaper.main(["--delete", "--json"]) == 0

    captured = capsys.readouterr()
    logged = captured.err
    summary = next(line for line in logged.splitlines()
                   if line.startswith("retention sweep:"))
    assert "duration=8.8s" in summary
    assert "files_walked=42" in summary
    assert "df_delta=+1.4 GiB" in summary
    assert "remint_archives_pruned=4" in summary
    assert "budget_measurable=False" in summary
    assert "budget_met=False" in summary
    assert 'budget_keep_reasons={"open_file": 2}' in summary
    assert 'codex_keep_reasons={"resume_lock_busy": 3}' in summary
    assert "phase_wall=" in summary and "phase_cpu=" in summary
    measurement_summary = next(
        line for line in logged.splitlines()
        if line.startswith("retention sweep measurements:")
    )
    assert "second_ledger_read=1/0.2s" in measurement_summary
    assert "project_root_discovery=1/0.3s roots=2" in measurement_summary
    assert "ps:3/0.3s,lsof:4/0.4s,git:5/0.5s" in measurement_summary
    assert "children_cpu=0.6s" in measurement_summary
    payload = json.loads(captured.out)
    assert "_measurements" not in payload
    assert payload["timings"]["dispatch_artifacts_scan"] == 1.25
    assert payload["timings"]["cpu"]["deletion"] == 0.25
    lines = [line for line in logged.splitlines()
             if line.startswith("retention sweep timing:")]
    assert len(lines) == 1
    assert all(f"{name}=1.2s/0.2s" in lines[0] for name in stages)
    assert "traces=1.2s/0.2s@/project" in lines[0]
    assert "dedupe=1.2s/0.2s@/dedupe-project" in lines[0]
    assert "total=8.8s" in lines[0]


def test_partial_total_is_not_logged_as_zero_eligible(
    monkeypatch, capsys,
) -> None:
    artifacts = {
        "mode": "delete", "budget_bytes": 1000,
        "total_allocated_bytes": 128, "budget_measurable": False,
        "eligible_count": 0, "eligible_allocated_bytes": 0,
        "deleted_count": 0, "deleted_allocated_bytes": 0,
        "scratch_deleted_count": 0, "scratch_deleted_bytes": 0,
        "legacy_deleted_count": 0, "legacy_deleted_bytes": 0,
        "legacy_kept_reasons": {}, "kept_reasons": {},
    }
    monkeypatch.setattr(reaper, "_clear_darwin_background_role", lambda: None)
    monkeypatch.setattr(
        reaper, "run_retention_sweep",
        lambda **_kwargs: {
            "ran": True, "artifacts": artifacts, "trace_buckets": 0,
            "snapshots": 0, "worktree_gc": 0, "worktree_gc_removals": [],
            "read_only_pools": 0,
            "copy_on_write": {"seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0},
            "cleanup_errors": [],
            "ledger_archive": {"moved": 2, "skipped": 3, "remaining": 4},
        },
    )

    assert reaper.main(["--delete"]) == 0

    captured = capsys.readouterr()
    assert "ledger archive: moved=2 skipped=3 remaining=4" in captured.err
    mode_line = next(
        line for line in captured.out.splitlines()
        if line.startswith("mode=delete ")
    )
    sweep_line = next(
        line for line in captured.err.splitlines()
        if line.startswith("retention sweep: ")
    )
    assert "budget_measurable=False" in mode_line
    assert "total=>=128.0 B" in mode_line
    assert "eligible=unmeasured" in mode_line
    assert "would_delete=unmeasured" in mode_line
    assert "budget_measurable=False" in sweep_line
    assert "total=>=128.0 B" in sweep_line


def test_darwin_background_role_is_cleared_before_delete_walk(monkeypatch) -> None:
    events = []

    class FakeSetPriority:
        def __call__(self, which, who, priority):
            events.append(("setpriority", which, who, priority))
            return 0

    class FakeLib:
        setpriority = FakeSetPriority()

    monkeypatch.setattr(reaper.sys, "platform", "darwin")
    monkeypatch.setattr(
        reaper.ctypes, "CDLL", lambda *args, **kwargs: events.append(("load", args[0])) or FakeLib()
    )
    monkeypatch.setattr(
        reaper, "run_retention_sweep",
        lambda **_kwargs: events.append(("walk",)) or {"ran": False, "skipped": "already_running"},
    )

    assert reaper.main(["--delete"]) == 0
    assert [event[0] for event in events] == ["load", "setpriority", "walk"]
    assert events[1][1:] == (4, 0, 0)


def test_darwin_priority_failure_is_nonfatal_and_logged_once(monkeypatch, capsys) -> None:
    class FakeSetPriority:
        def __call__(self, *_args):
            return -1

    class FakeLib:
        setpriority = FakeSetPriority()

    monkeypatch.setattr(reaper, "_darwin_priority_warning_logged", False)
    monkeypatch.setattr(reaper.sys, "platform", "darwin")
    monkeypatch.setattr(reaper.ctypes, "CDLL", lambda *_args, **_kwargs: FakeLib())
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: 5)
    monkeypatch.setattr(
        reaper, "run_retention_sweep",
        lambda **_kwargs: {"ran": False, "skipped": "already_running"},
    )

    assert reaper.main(["--delete"]) == 0
    assert reaper.main(["--delete"]) == 0
    assert capsys.readouterr().err.count("could not clear darwin background role") == 1


def test_sweep_logs_each_gc_removal(tmp_path: Path, monkeypatch, capsys) -> None:
    path = tmp_path / "removed-seat"
    sweep = {
        "ran": True,
        "artifacts": {
            "deleted_count": 0,
            "deleted_allocated_bytes": 0,
            "total_allocated_bytes": 0,
            "scratch_deleted_count": 0,
            "scratch_deleted_bytes": 0,
            "legacy_deleted_count": 0,
            "legacy_deleted_bytes": 0,
            "legacy_kept_reasons": {},
        },
        "copy_on_write": {"seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0},
        "trace_buckets": 0,
        "snapshots": 0,
        "worktree_gc": 1,
        "read_only_pools": 1,
        "worktree_gc_removals": [str(path)],
        "cleanup_errors": [],
    }
    monkeypatch.setattr(reaper, "run_retention_sweep", lambda **_kwargs: sweep)

    assert reaper.main(["--delete", "--json"]) == 0

    assert f"retention sweep worktree GC removed: {path}" in capsys.readouterr().err


def test_sweep_logs_and_counts_pool_and_seat_dedupe_errors(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})
    monkeypatch.setattr(reaper, "_expire_trace_archives", lambda _root, **_kwargs: 0)
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)

    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees",
        lambda _root, *, deadline=None: None,
    )
    monkeypatch.setattr(goalflight_worktree_gc, "main", lambda _argv, **_kwargs: 0)
    errors = [
        f"{project}: pool setup failed",
        f"{project / 'worktrees' / 's-1'}: lsof failed",
    ]
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pools",
        lambda *_args, **_kwargs: {
            "seats_scanned": 1,
            "files_cloned": 0,
            "bytes_shared": 0,
            "errors": errors,
        },
    )
    body = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead
    )
    assert body["cleanup_errors"] == errors
    monkeypatch.setattr(
        reaper, "run_retention_sweep", lambda **_kwargs: {"ran": True, **body}
    )

    assert reaper.main(["--delete", "--json"]) == 1

    logged = capsys.readouterr().err
    assert "INCOMPLETE" in logged
    assert "errors=2" in logged
    assert all(f"retention sweep cleanup error: {error}" in logged for error in errors)


def test_retention_runs_before_read_only_and_gc_and_stamps_cooldown(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    roots = {tmp_path / "project-a", tmp_path / "project-b"}
    for root in roots:
        subprocess.run(["git", "init", "--quiet", str(root)], check=True)
    ordered_roots = sorted(roots, key=os.fspath)
    events = []

    monkeypatch.setattr(
        reaper, "_run_dispatch_retention",
        lambda **_kwargs: events.append("artifacts") or {},
    )
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: roots)
    monkeypatch.setattr(
        reaper, "_expire_trace_archives",
        lambda root, **_kwargs: events.append(("traces", root)) or 0,
    )
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: events.append("snapshots") or 0)
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    gc_ledger_index = goalflight_worktree_gc.LedgerIndex([], [])
    ledger_reads = []
    gc_snapshots = []
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "ledger_index_for_dir",
        lambda path, *, deadline=None: ledger_reads.append(path) or gc_ledger_index,
    )

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "reap_read_only_worktrees",
        lambda root, *, deadline=None: events.append(("read-only", root)),
    )
    def fake_gc(argv, **kwargs):
        gc_snapshots.append(kwargs.get("_initial_ledger_index"))
        events.append(("gc", Path(argv[0])))
        return 0

    monkeypatch.setattr(goalflight_worktree_gc, "main", fake_gc)
    def fake_dedupe_pools(roots, **kwargs):
        kwargs["project_timings"].update({ordered_roots[0]: 0.5, ordered_roots[1]: 1.0})
        events.append(("dedupe", roots))
        return {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0, "errors": [],
        }
    monkeypatch.setattr(seat_dedupe, "_dedupe_pools", fake_dedupe_pools)

    result = reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
        on_retention_finished=lambda: events.append("cooldown-stamp"),
    )

    assert result["cleanup_errors"] == []
    assert ledger_reads == [ledger]
    assert gc_snapshots == [gc_ledger_index, gc_ledger_index]
    assert result["timings"]["dedupe"] == 1.0
    assert result["timings"]["projects"]["dedupe"] == str(ordered_roots[1])

    assert events == [
        "artifacts",
        "cooldown-stamp",
        ("read-only", ordered_roots[0]),
        ("read-only", ordered_roots[1]),
        ("dedupe", ordered_roots),
        ("traces", ordered_roots[0]),
        ("gc", ordered_roots[0]),
        ("traces", ordered_roots[1]),
        ("gc", ordered_roots[1]),
        "snapshots",
    ]
    assert result["copy_on_write"] == {
        "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
    }


def test_retention_cooldown_uses_retention_finish_time(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    import goalflight_ledger

    lock = goalflight_ledger.state_dir() / "retention-sweep.lock"
    monkeypatch.setattr(reaper, "SWEEP_INTERVAL_S", 60 * 60)
    clock = [100_000.0]
    real_utime = os.utime
    monkeypatch.setattr(reaper.time, "time", lambda: clock[0])

    def controlled_utime(path, times=None, **kwargs):
        if Path(path) == lock:
            return real_utime(path, (clock[0], clock[0]), **kwargs)
        return real_utime(path, times, **kwargs)

    monkeypatch.setattr(reaper.os, "utime", controlled_utime)
    calls = []

    def body(**kwargs):
        calls.append("retention")
        kwargs["on_retention_finished"]()
        calls.append("dedupe")
        clock[0] += 15 * 60
        return {}

    monkeypatch.setattr(reaper, "_run_sweep_body", body)

    first = reaper.run_retention_sweep(homes_dir=homes, ledger_dir=ledger, now=NOW)
    clock[0] += 60 * 60 + 1
    second = reaper.run_retention_sweep(homes_dir=homes, ledger_dir=ledger, now=NOW)

    assert first["ran"] and second["ran"]
    assert calls == ["retention", "dedupe", "retention", "dedupe"]


def test_scheduled_retention_archives_old_terminal_ledger_rows(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger_dir, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "scheduled-archive"
    ended_at = NOW - dt.timedelta(days=8)
    source = ledger_dir / f"{dispatch_id}.json"
    _record(ledger_dir, dispatch_id, ended_at=ended_at)
    monkeypatch.setattr(reaper, "_run_sweep_body", lambda **_kwargs: {})

    result = reaper.run_retention_sweep(
        homes_dir=homes, ledger_dir=ledger_dir, now=NOW, force=True,
    )

    archive_path = (
        ledger_dir.parent / "runs.d.archive" / ended_at.strftime("%Y-%m") / source.name
    )
    assert result["ran"]
    assert result["ledger_archive"]["moved"] == 1
    assert not source.exists()
    assert archive_path.exists()
    assert goalflight_ledger.read_record(dispatch_id)["state"] == "complete"


def test_retention_sweep_reports_free_space_delta(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    free_values = iter((100_000, 125_000))
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=next(free_values)),
    )
    monkeypatch.setattr(reaper, "_run_sweep_body", lambda **_kwargs: {})

    result = reaper.run_retention_sweep(
        homes_dir=homes, ledger_dir=ledger, now=NOW, force=True,
    )

    assert result["ran"]
    assert result["df_delta_bytes"] == 25_000


def test_sweep_leaves_seat_archive_directory_untouched(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    archive_dir = homes.parent / "seat-archive"
    archive_dir.mkdir()
    archive = archive_dir / "preserved.tar.gz"
    archive.write_bytes(b"durable seat archive")
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))

    result = reaper.run_retention_sweep(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert result["ran"]
    assert archive.read_bytes() == b"durable seat archive"


def test_sweep_leaves_seat_archive_directory_untouched(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    archive_dir = homes.parent / "seat-archive"
    archive_dir.mkdir()
    archive = archive_dir / "preserved.tar.gz"
    archive.write_bytes(b"durable seat archive")
    monkeypatch.setenv("GOALFLIGHT_SEAT_ARCHIVE_DIR", str(archive_dir))

    result = reaper.run_retention_sweep(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert result["ran"]
    assert archive.read_bytes() == b"durable seat archive"


def test_sweep_dedupes_aliases_once_with_git_root_spelling(
    tmp_path: Path, monkeypatch
) -> None:
    project = tmp_path / "project"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    nested = project / "nested"
    nested.mkdir()
    alias = Path(f"{nested}/..")

    git_env = os.environ.copy()
    git_env["GIT_OPTIONAL_LOCKS"] = "0"
    canonical_result = subprocess.run(
        [
            "git", "-C", str(project), "-c", "core.fsmonitor=false",
            "rev-parse", "--path-format=absolute", "--show-toplevel",
        ],
        capture_output=True,
        text=True,
        env=git_env,
        check=True,
    )
    canonical = Path(canonical_result.stdout.strip())
    records = [
        {"project_root": str(project)},
        {"project_root": str(alias)},
    ]
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)

    import goalflight_task
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    monkeypatch.setattr(goalflight_task, "read_project_registry", lambda: [])
    monkeypatch.setattr(reaper, "_run_dispatch_retention", lambda **_kwargs: {})
    gc_ledger_index = goalflight_worktree_gc.LedgerIndex(records, [])
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "ledger_index_for_dir",
        lambda _ledger, *, deadline=None: gc_ledger_index,
    )
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)
    monkeypatch.setattr(reaper, "_expire_trace_archives", lambda _root, **_kwargs: 0)
    monkeypatch.setattr(
        goalflight_worktree_pool, "reap_read_only_worktrees",
        lambda _root, *, deadline=None: None,
    )
    monkeypatch.setattr(goalflight_worktree_gc, "main", lambda _argv, **_kwargs: 0)
    dedupe_calls = []
    monkeypatch.setattr(
        seat_dedupe,
        "_dedupe_pools",
        lambda roots, **_kwargs: dedupe_calls.append(roots) or {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0, "errors": [],
        },
    )

    reaper._run_sweep_body(
        homes_dir=homes,
        ledger_dir=ledger,
        now=NOW,
        identity_probe=_dead,
    )

    assert dedupe_calls == [[canonical]]


def test_dry_run_reports_the_same_candidates_without_deleting(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "dry-run")
    _record(ledger, "dry-run")

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead, delete=False,
    )

    assert home.is_dir()
    assert report["mode"] == "dry-run"
    assert report["eligible_count"] == 1
    assert report["eligible_allocated_bytes"] == reaper.allocated_tree_bytes(home)


def test_sweep_keeps_two_dated_task_and_dashboard_snapshots(
    tmp_path: Path, monkeypatch
) -> None:
    _fixture_tree(tmp_path, monkeypatch)
    log = tmp_path / "task-store" / "task-stores" / "repo" / "docs-private" / "log"
    log.mkdir(parents=True)
    for stream in ("tasks", "tasks-data"):
        suffix = ".jsonl" if stream == "tasks" else ".js"
        for index in range(4):
            path = log / f"{stream}-20261012T00000{index}Z{suffix}"
            path.write_text("snapshot", encoding="utf-8")
            os.utime(path, (1000 + index, 1000 + index))

    assert reaper._prune_task_store_snapshots() == 4
    assert len(list(log.glob("tasks-*.jsonl"))) == 2
    assert len(list(log.glob("tasks-data-*.js"))) == 2


def test_sweep_uses_one_flock_and_skips_overlap(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "SWEEP_INTERVAL_S", 0)
    entered = threading.Event()
    release = threading.Event()

    def blocked_body(**_kwargs):
        entered.set()
        assert release.wait(timeout=5)
        return {"test": True}

    monkeypatch.setattr(reaper, "_run_sweep_body", blocked_body)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(reaper.run_retention_sweep, homes_dir=homes, ledger_dir=ledger, now=NOW)
        assert entered.wait(timeout=5)
        second = reaper.run_retention_sweep(homes_dir=homes, ledger_dir=ledger, now=NOW)
        release.set()
        assert first.result(timeout=5) == {
            "ran": True, "test": True, "df_delta_bytes": 0,
            "ledger_archive": {
                "moved": 0,
                "skipped": 0,
                "remaining": 0,
                "cutoff": (
                    NOW
                    - dt.timedelta(
                        days=goalflight_ledger.TERMINAL_RECORD_RETENTION_DAYS
                    )
                ).isoformat(),
            },
        }

    assert second == {"ran": False, "skipped": "already_running"}


@pytest.mark.skipif(os.name != "posix", reason="process-group cleanup requires POSIX")
def test_sweep_deadline_kills_git_descendant_and_releases_flock(tmp_path: Path) -> None:
    real_git = shutil.which("git")
    assert real_git is not None
    script = textwrap.dedent(
        r"""
        import json
        import os
        from pathlib import Path
        import signal
        import subprocess
        import sys
        import time

        root_dir = Path(sys.argv[1])
        scripts = Path(sys.argv[2])
        sys.path.insert(0, str(scripts))
        state = root_dir / "state"
        homes = root_dir / "homes"
        ledger = state / "runs.d"
        dispatch = state / "dispatch"
        pidfiles = root_dir / "pidfiles"
        legacy = root_dir / "legacy"
        project = root_dir / "project"
        fake_bin = root_dir / "bin"
        home = root_dir / "home"
        for path in (state, homes, ledger, dispatch, pidfiles, legacy, fake_bin, home):
            path.mkdir(parents=True, exist_ok=True)
        project.mkdir()
        subprocess.run([sys.argv[3], "init", "--quiet", str(project)], check=True)

        shim = fake_bin / "git"
        shim.write_text(
            "#!/usr/bin/env python3\n"
            "import subprocess, sys\n"
            "if 'worktree' in sys.argv and 'list' in sys.argv:\n"
            "    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "    open(__import__('os').environ['GRANDCHILD_PID_FILE'], 'w').write(str(child.pid))\n"
            "    raise SystemExit(0)\n"
            "import os\n"
            "real_git = os.environ['REAL_GIT']\n"
            "os.execv(real_git, [real_git, *sys.argv[1:]])\n",
            encoding="utf-8",
        )
        shim.chmod(0o755)
        os.environ.update({
            "HOME": str(home),
            "PATH": str(fake_bin) + os.pathsep + os.environ["PATH"],
            "GOALFLIGHT_STATE_DIR": str(state),
            "GRANDCHILD_PID_FILE": str(root_dir / "grandchild.pid"),
            "REAL_GIT": sys.argv[3],
            "GOALFLIGHT_JOURNAL_DIR": str(ledger),
            "GOALFLIGHT_DISPATCH_DIR": str(dispatch),
            "GOALFLIGHT_PIDFILE_DIR": str(pidfiles),
            "GOAL_FLIGHT_PIDFILE_DIR": str(pidfiles),
            "GOALFLIGHT_CODEX_STATE_DIR": str(root_dir / "codex-state"),
            "GOALFLIGHT_TASK_STORE_DIR": str(root_dir / "task-store"),
            "GOALFLIGHT_CAPACITY_CONF": "/dev/null",
        })

        import goalflight_reap_dispatch_homes as reaper

        reaper._SWEEP_TIMEOUT_SECONDS = 10.0
        reaper._legacy_claude_scratch_dir = lambda: legacy
        reaper._project_roots = lambda _records, _errors, **_kwargs: {project}
        reaper._run_dispatch_retention = lambda **_kwargs: {
            "deadline_skipped": [],
            "mode": "delete",
            "deleted_count": 0,
            "deleted_allocated_bytes": 0,
            "total_allocated_bytes": 0,
            "scratch_deleted_count": 0,
            "scratch_deleted_bytes": 0,
            "legacy_deleted_count": 0,
            "legacy_deleted_bytes": 0,
            "legacy_kept_reasons": {},
            "budget_bytes": 0,
            "eligible_count": 0,
            "eligible_allocated_bytes": 0,
            "legacy_would_delete_count": 0,
            "legacy_would_delete_bytes": 0,
        }
        reaper._legacy_scratch_process_snapshot = lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        }
        original_run = reaper.run_retention_sweep
        first = {}
        def capture_run(**kwargs):
            result = original_run(**kwargs)
            first.update(result)
            return result
        reaper.run_retention_sweep = capture_run
        started = time.monotonic()
        status = reaper.main([
            "--delete", "--homes-dir", str(homes), "--ledger-dir", str(ledger),
        ])
        elapsed = time.monotonic() - started
        assert status == 1
        assert first.get("ran") is True
        assert first.get("deadline_reached") is True, first
        assert first.get("deadline_skipped")
        assert any("worktree GC" in item for item in first["deadline_skipped"])
        assert elapsed < 11.0, elapsed
        child_pid = int((root_dir / "grandchild.pid").read_text())
        try:
            os.kill(child_pid, 0)
        except ProcessLookupError:
            pass
        else:
            os.kill(child_pid, signal.SIGKILL)
            raise AssertionError(f"git grandchild {child_pid} survived timeout cleanup")

        reaper.run_retention_sweep = original_run
        reaper._run_sweep_body = lambda **_kwargs: {"deadline_reached": False}
        second = original_run(
            homes_dir=homes, ledger_dir=ledger, force=True,
        )
        assert second.get("ran") is True, second
        print(json.dumps({"elapsed": elapsed, "second_sweep_ran": second["ran"]}))
        """
    )
    stdout_path = tmp_path / "sweep.stdout"
    stderr_path = tmp_path / "sweep.stderr"
    with stdout_path.open("w") as stdout_file, stderr_path.open("w") as stderr_file:
        child = subprocess.Popen(
            [sys.executable, "-c", script, str(tmp_path), str(ROOT / "scripts"), real_git],
            stdout=stdout_file,
            stderr=stderr_file,
            start_new_session=True,
        )
        try:
            child.wait(timeout=20)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
            grandchild_pid_file = tmp_path / "grandchild.pid"
            if grandchild_pid_file.exists():
                try:
                    os.kill(int(grandchild_pid_file.read_text()), signal.SIGKILL)
                except (OSError, ValueError):
                    pass
            pytest.fail("the bounded sweep scenario exceeded its outer 20 second watchdog")
        stdout_file.flush()
        stderr_file.flush()
    stdout = stdout_path.read_text()
    stderr = stderr_path.read_text()

    assert child.returncode == 0, f"stdout={stdout}\nstderr={stderr}"
    assert "INCOMPLETE" in stderr
    assert '"second_sweep_ran": true' in stdout


def test_allocated_tree_bytes_skips_entries_that_vanish_during_the_walk(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "scratch"
    (root / "sub").mkdir(parents=True)
    keep = root / "keep.bin"
    keep.write_bytes(b"x" * 8192)
    gone_file = root / "gone.tmp"
    gone_file.write_bytes(b"y" * 8192)
    gone_dir = root / "sub"
    real_lstat, real_scandir = Path.lstat, os.scandir

    def racing_lstat(self, *args, **kwargs):
        if self == gone_file:
            raise FileNotFoundError(2, "vanished", str(self))
        return real_lstat(self, *args, **kwargs)

    def racing_scandir(path):
        if Path(path) == gone_dir:
            raise FileNotFoundError(2, "vanished", str(path))
        return real_scandir(path)

    monkeypatch.setattr(Path, "lstat", racing_lstat)
    monkeypatch.setattr(reaper.os, "scandir", racing_scandir)
    size = reaper.allocated_tree_bytes(root)
    assert size >= real_lstat(keep).st_blocks * 512 > 0


def test_allocated_tree_bytes_still_raises_for_a_missing_root(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        reaper.allocated_tree_bytes(tmp_path / "absent")


def test_allocated_tree_bytes_counts_walked_files(tmp_path: Path) -> None:
    root = tmp_path / "root"
    child = root / "child"
    child.mkdir(parents=True)
    (root / "one").write_text("1", encoding="utf-8")
    (child / "two").write_text("2", encoding="utf-8")
    walked = [0]

    reaper.allocated_tree_bytes(root, walked_files=walked)

    assert walked == [2]


def test_allocated_tree_bytes_skips_a_child_whose_parent_became_a_file(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "scratch"
    (root / "build").mkdir(parents=True)
    child = root / "build" / "output.o"
    child.write_bytes(b"z" * 4096)
    real_lstat = Path.lstat

    def racing_lstat(self, *args, **kwargs):
        if self == child:
            raise NotADirectoryError(20, "parent replaced by a file", str(self))
        return real_lstat(self, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", racing_lstat)
    assert reaper.allocated_tree_bytes(root) >= 0


def test_one_unmeasurable_artifact_does_not_stop_other_deletions(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    oldest = _home(homes, "oldest")
    unreadable = _home(homes, "unreadable")
    _record(ledger, "oldest", ended_at=NOW - dt.timedelta(days=5))
    _record(ledger, "unreadable", ended_at=NOW - dt.timedelta(days=6))
    real_measure = reaper._tree_snapshot

    def measure(root, **kwargs):
        if Path(root) == unreadable:
            raise PermissionError(13, "unreadable", str(root))
        return real_measure(root, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", measure)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)

    report = _run(homes, ledger, dispatch, pidfiles)

    # Home deletion is report-only until the separate safe-home reclaim task.
    assert oldest.is_dir()
    assert unreadable.is_dir()
    assert report["budget_measurable"] is False
    assert report["deleted_count"] == 0


def _set_tree_mtime(root: Path, timestamp: float) -> None:
    paths = [root]
    for directory, dirs, files in os.walk(root, followlinks=False):
        parent = Path(directory)
        paths.extend(parent / name for name in [*dirs, *files])
    for path in reversed(paths):
        os.utime(path, (timestamp, timestamp), follow_symlinks=False)


def _set_home_creation_age(
    monkeypatch, home: Path, timestamp: float,
) -> None:
    current = getattr(reaper, "_codex_home_age_timestamp", None)
    original = getattr(current, "_test_original", current)
    if not callable(original):
        original = lambda _candidate, info: info.st_mtime
    overrides = getattr(current, "_test_overrides", {})
    overrides[home] = timestamp

    def creation_age(candidate, info):
        return overrides.get(candidate, original(candidate, info))

    creation_age._test_original = original
    creation_age._test_overrides = overrides
    monkeypatch.setattr(
        reaper, "_codex_home_age_timestamp", creation_age, raising=False,
    )


def _codex_maintenance_fixture(
    tmp_path: Path, monkeypatch, *, state: str = "complete",
    include_codex_home: bool = True,
) -> tuple[Path, Path, Path, dict]:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "codex-maintenance"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"database")
    fields = {"engine": "codex", "codex_session_id": SESSION_A}
    if include_codex_home:
        fields["codex_home"] = str(home)
    record = _record(
        ledger, home.name, state=state,
        ended_at=NOW - dt.timedelta(days=8), **fields,
    )
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    return homes, ledger, home, record


def test_codex_home_retention_keeps_below_measured_awake_window(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={
            home.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds() - 1,
        },
    )

    assert home.is_dir()
    assert report["kept_reasons"]["recently_modified"] == 1


def test_codex_home_retention_reclaims_at_measured_awake_window(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={
            home.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        },
    )

    assert not home.exists()
    assert report["deleted_count"] == 1


def test_codex_home_retention_keeps_when_awake_age_is_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={home.name: None},
    )

    assert home.is_dir()
    assert report["kept_reasons"]["awake_age_unknown"] == 1


def test_awake_age_sweep_drops_home_with_active_resume_descendant(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "resume-root"
    home.mkdir(mode=0o700)
    _record(
        ledger, "resume-root", state="complete", engine="codex",
        codex_home=str(home),
    )
    _record(
        ledger, "resume-child", state="running", engine="codex",
        parent_dispatch_id="resume-root", codex_home=str(home),
    )
    swept_home_ids: list[str] = []

    def capture_swept_homes(
        finished_home_keys, _existing_home_ids, *, namespace, **_kwargs,
    ):
        assert namespace == "dispatch-homes"
        swept_home_ids.extend(sorted(finished_home_keys))
        return {home_id: 0.0 for home_id in finished_home_keys}

    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages", capture_swept_homes,
    )
    _run(homes, ledger, dispatch, pidfiles, delete=False)

    assert swept_home_ids == []


def test_awake_age_sweep_includes_archived_terminal_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "archived-age-home"
    home.mkdir(mode=0o700)
    record = _record(
        ledger, home.name, state="complete", engine="codex",
        codex_home=str(home), ended_at=NOW - dt.timedelta(days=8),
    )
    archived_month = reaper.goalflight_ledger.runs_archive_dir() / "2026-10"
    archived_month.mkdir(parents=True)
    (ledger / f"{home.name}.json").replace(archived_month / f"{home.name}.json")
    swept_keys: list[dict[str, str]] = []
    samples = iter((
        ("boot-a", 100),
        ("boot-a", 130),
    ))
    monkeypatch.setattr(
        reaper.goalflight_awake, "_clock_sample", lambda: next(samples),
    )

    def capture_swept_homes(
        finished_home_keys, existing_home_ids, *, namespace, **kwargs,
    ):
        assert namespace == "dispatch-homes"
        swept_keys.append(dict(finished_home_keys))
        return _REAL_AWAKE_AGE_SWEEP(
            finished_home_keys, existing_home_ids, namespace=namespace,
            **kwargs,
        )

    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages", capture_swept_homes,
    )
    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    assert _awake_age_entry(home.name)["awake_seconds"] == 0

    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    second_entry = _awake_age_entry(home.name)

    assert len(swept_keys) == 2
    assert all(home.name in keys for keys in swept_keys)
    assert json.loads(swept_keys[0][home.name]) == [[
        home.name, reaper._parse_ended_at(record).isoformat(timespec="microseconds"),
    ]]
    assert second_entry["finished_key"] == swept_keys[0][home.name]
    assert second_entry["awake_seconds"] == 30
    assert record["dispatch_id"] == home.name


def test_awake_age_survives_home_quarantine_rename(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "awake-age-quarantined-home"
    home.mkdir(mode=0o700)
    _record(
        ledger, home.name, state="complete", engine="codex",
        codex_home=str(home), ended_at=NOW - dt.timedelta(days=8),
    )
    samples = iter((
        ("boot-a", 100),
        ("boot-a", 130),
    ))
    monkeypatch.setattr(
        reaper.goalflight_awake, "_clock_sample", lambda: next(samples),
    )
    monkeypatch.setattr(
        reaper.goalflight_awake,
        "sweep_home_awake_ages",
        _REAL_AWAKE_AGE_SWEEP,
    )
    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    before = _awake_age_entry(home.name)
    info = home.lstat()
    quarantine = homes / f".reaping-{home.name}-{info.st_ino}-{time.time_ns()}"
    home.rename(quarantine)

    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    after = _awake_age_entry(home.name)

    assert before["awake_seconds"] == 0
    assert after["awake_seconds"] == 30


def test_resume_completed_between_sweeps_starts_home_age_at_zero(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "resume-between-sweeps"
    home.mkdir(mode=0o700)
    _record(
        ledger, home.name, state="complete", engine="codex",
        codex_home=str(home), ended_at=NOW - dt.timedelta(days=8),
    )
    samples = iter((
        ("boot-a", 100),
        ("boot-a", 130),
    ))
    monkeypatch.setattr(
        reaper.goalflight_awake, "_clock_sample", lambda: next(samples),
    )
    monkeypatch.setattr(
        reaper.goalflight_awake,
        "sweep_home_awake_ages",
        _REAL_AWAKE_AGE_SWEEP,
    )
    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    before = _awake_age_entry(home.name)
    _record(
        ledger, "resume-between-sweeps-child", state="complete",
        parent_dispatch_id=home.name, engine="codex", codex_home=str(home),
        ended_at=NOW - dt.timedelta(days=1),
    )

    _run(
        homes, ledger, dispatch, pidfiles, delete=False,
        include_housekeeping=True,
    )
    after = _awake_age_entry(home.name)

    assert before["awake_seconds"] == 0
    assert after["finished_key"] != before["finished_key"]
    assert after["awake_seconds"] == 0


def _run_codex_maintenance(
    homes: Path, ledger: Path, *, probe=_dead, delete: bool = False,
    final_checks: bool = False,
    deadline: float | None = None,
    awake_age_by_home: dict[str, float | None] | None = None,
    cursor_path: Path | None = None,
) -> dict:
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _inventory_mtime_ns = inventory
    return reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
        records_complete=True,
        now=NOW, identity_probe=probe, delete=delete,
        final_checks=final_checks,
        awake_age_by_home=awake_age_by_home,
        deadline=deadline,
        cursor_path=cursor_path,
    )


def _harvest_home_fixture(tmp_path, monkeypatch, *, child=False, flagged=None, root_ended=None, child_ended=None):
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    root = "harvest-home"
    home = homes / root
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"database")
    flagged = {root} if flagged is None else set(flagged)
    rows = [root, *([f"{root}-child"] if child else [])]
    for dispatch_id in rows:
        fields = {"controller_label": "lane-a"}
        if dispatch_id == root:
            fields.update(engine="codex", codex_session_id=SESSION_A, codex_home=str(home),
                          codex_home_owner_dispatch_id=root)
        else:
            fields["parent_dispatch_id"] = root
        if dispatch_id in flagged:
            fields["unharvested_work"] = True
        _record(ledger, dispatch_id, ended_at=(root_ended if dispatch_id == root else child_ended) or
                NOW - dt.timedelta(days=30 if dispatch_id == root else 20), **fields)
    _set_tree_mtime(home, (NOW - dt.timedelta(days=30)).timestamp())
    decisions = Path.home() / ".goal-flight" / "harvest-decisions.jsonl"
    decisions.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    return homes, ledger, dispatch, home, root, rows, decisions


def _harvest_row(dispatch_id, *, label="lane-a", decision="harvested", at=None, **extra):
    return {"dispatch_id": dispatch_id, "label": label, "project": "test",
            "decision": decision, "note": "test", "at": at.isoformat() if isinstance(at, dt.datetime) else at or (NOW - dt.timedelta(hours=1)).isoformat(), **extra}


def _write_harvest_rows(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


@pytest.mark.parametrize("invalid", [
    "missing", "malformed", "wrong_lane", "unknown_value", "invalid_at", "future_at",
    "stale_at", "invalid_newest", "symlink", "directory", "oversized", "unreadable", "wrong_owner",
])
def test_invalid_harvest_decision_keeps_unharvested_home(tmp_path, monkeypatch, invalid):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    row = _harvest_row(root)
    if invalid == "malformed":
        path.write_text('{"dispatch_id":"harvest-home","label":\n', encoding="utf-8")
    elif invalid == "wrong_lane":
        _write_harvest_rows(path, [_harvest_row(root, label="other-lane")])
    elif invalid == "unknown_value":
        _write_harvest_rows(path, [_harvest_row(root, decision="keep")])
    elif invalid == "invalid_at":
        _write_harvest_rows(path, [_harvest_row(root, at="yesterday")])
    elif invalid == "future_at":
        _write_harvest_rows(path, [_harvest_row(root, at=NOW + dt.timedelta(seconds=1))])
    elif invalid == "stale_at":
        _write_harvest_rows(path, [_harvest_row(root, at=NOW - dt.timedelta(days=31))])
    elif invalid == "invalid_newest":
        _write_harvest_rows(path, [row, _harvest_row(root, decision="keep")])
    elif invalid == "symlink":
        target = path.with_suffix(".target")
        _write_harvest_rows(target, [row])
        path.symlink_to(target)
    elif invalid == "directory":
        path.mkdir()
    elif invalid == "oversized":
        path.write_bytes(b"x" * (reaper._HARVEST_DECISIONS_LIMIT + 1))
    elif invalid == "unreadable":
        _write_harvest_rows(path, [row])
        real_open = os.open
        monkeypatch.setattr(reaper.os, "open", lambda name, *a, **kw:
                            (_ for _ in ()).throw(PermissionError()) if Path(name) == path else real_open(name, *a, **kw))
    elif invalid == "wrong_owner":
        _write_harvest_rows(path, [row])
        reader, uid = reaper._read_codex_home_harvest_decisions, os.getuid
        def foreign_owner():
            monkeypatch.setattr(reaper.os, "getuid", lambda: uid() + 1)
            try: return reader()
            finally: monkeypatch.setattr(reaper.os, "getuid", uid)
        monkeypatch.setattr(reaper, "_read_codex_home_harvest_decisions", foreign_owner)

    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert home.is_dir(), report
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["unharvested_work"] == 1


def test_valid_harvest_decisions_delete_home_and_report_each_chain_member(tmp_path, monkeypatch, capsys):
    homes, ledger, _dispatch, home, root, rows, path = _harvest_home_fixture(
        tmp_path, monkeypatch, child=True, flagged={"harvest-home", "harvest-home-child"},
    )
    _write_harvest_rows(path, [_harvest_row(member) for member in rows])
    report = _run_codex_maintenance(homes, ledger, delete=True)
    output = capsys.readouterr().err
    assert not home.exists(), report
    assert report["deleted_count"] == report["harvest_decided"] == 1
    assert "harvest_decided id=harvest-home" in output
    assert "harvest-home-child:lane-a:harvested:2026-10-12" in output


def test_chain_with_two_flagged_members_needs_two_decisions(tmp_path, monkeypatch):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(
        tmp_path, monkeypatch, child=True, flagged={"harvest-home", "harvest-home-child"},
    )
    _write_harvest_rows(path, [_harvest_row(root)])
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1


def test_decision_older_than_later_resume_keeps_home(tmp_path, monkeypatch):
    homes, ledger, _dispatch, home, root, rows, path = _harvest_home_fixture(
        tmp_path, monkeypatch, child=True, flagged={"harvest-home"},
    )
    _write_harvest_rows(path, [
        _harvest_row(root, at=NOW - dt.timedelta(days=25)),
    ])
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert len(rows) == 2 and home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1


@pytest.mark.parametrize("tail", [
    '{"dispatch_id":"other","label":\n', '{"dispatch_id":"harvest-ho', "[]\n", '{"label":"lane-a"}\n',
])
def test_any_torn_or_malformed_decision_line_keeps_flagged_homes(tmp_path, monkeypatch, tail):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    path.write_text(json.dumps(_harvest_row(root)) + "\n" + tail, encoding="utf-8")
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1


def test_decision_older_than_a_sibling_resume_keeps_home(tmp_path, monkeypatch):
    homes, ledger, _dispatch, home, root, rows, path = _harvest_home_fixture(
        tmp_path, monkeypatch, child=True, flagged={"harvest-home-child"},
    )
    _record(ledger, f"{root}-sibling", ended_at=NOW - dt.timedelta(days=5),
            controller_label="lane-a", parent_dispatch_id=root)
    _write_harvest_rows(path, [_harvest_row(rows[1], at=NOW - dt.timedelta(days=10))])
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1
    _write_harvest_rows(path, [_harvest_row(rows[1], at=NOW - dt.timedelta(days=4))])
    assert _run_codex_maintenance(homes, ledger, delete=True)["harvest_decided"] == 1


@pytest.mark.parametrize("blocker", ["recent", "held", "pending", "nonterminal", "census", "lock"])
def test_valid_decision_does_not_bypass_other_home_protections(tmp_path, monkeypatch, blocker):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    _write_harvest_rows(path, [_harvest_row(root)])
    if blocker == "recent":
        record_path = ledger / f"{root}.json"
        record = json.loads(record_path.read_text())
        record["ended_at"] = (NOW - reaper.CODEX_HOME_RETENTION_WINDOW / 2).isoformat()
        record_path.write_text(json.dumps(record))
    elif blocker == "held":
        (homes.parent / "cleanup-holds.txt").write_text(root + "\n")
    elif blocker == "pending":
        monkeypatch.setattr(reaper, "_pending_codex_home_resume_ids", lambda: {root})
    elif blocker == "nonterminal":
        record_path = ledger / f"{root}.json"
        record = json.loads(record_path.read_text())
        record["state"] = "running"
        record_path.write_text(json.dumps(record))
    elif blocker == "census":
        monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", lambda paths, **_kw:
                            {os.path.abspath(p): (False, "lsof_hit") for p in paths})
    elif blocker == "lock":
        monkeypatch.setattr(reaper, "_lock_users", lambda *_a, **_kw: None)
    report = _run_codex_maintenance(homes, ledger, delete=True)
    expected = {"recent": "recently_modified", "held": "held", "pending": "pending_resume",
                "nonterminal": "non_terminal", "census": "open_file", "lock": "resume_lock_busy"}[blocker]
    assert home.is_dir(), report
    assert report["harvest_decided"] == 0
    assert report["kept_reasons"].get(expected) == 1, report["kept_reasons"]


def test_scratch_with_same_id_stays_unharvested_after_home_decision(tmp_path, monkeypatch):
    homes, ledger, dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    scratch = _scratch_dir(dispatch, root, idle=dt.timedelta(days=30))
    _write_harvest_rows(path, [_harvest_row(root)])
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert not home.exists() and report["harvest_decided"] == 1
    _artifacts, scratch_report = reaper._run_dispatch_scratch_phase(
        dispatch_dir=dispatch, ledger_dir=ledger, now=NOW, identity_probe=_dead, delete=True,
    )
    assert scratch.is_dir()
    assert scratch_report["scratch_kept_reasons"]["unharvested_work"] == 1


def test_decision_file_appearing_after_pass_read_does_not_release_home(tmp_path, monkeypatch):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    real_probe = reaper._sweep_identity_snapshot_probe
    def publish_after_snapshot(records, probe, **kwargs):
        _write_harvest_rows(path, [_harvest_row(root)])
        return real_probe(records, probe, **kwargs)
    monkeypatch.setattr(reaper, "_sweep_identity_snapshot_probe", publish_after_snapshot)
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert path.is_file() and home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1


def test_changed_decision_file_keeps_home_at_final_removal_check(tmp_path, monkeypatch):
    homes, ledger, _dispatch, home, root, _rows, path = _harvest_home_fixture(tmp_path, monkeypatch)
    _write_harvest_rows(path, [_harvest_row(root)])
    real_census, changed = reaper._final_home_process_snapshot, False
    def change_after_census(paths, **kwargs):
        nonlocal changed
        result = real_census(paths, **kwargs)
        if not changed:
            _write_harvest_rows(path, [_harvest_row(root, decision="delete")])
            changed = True
        return result
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", change_after_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert changed and home.is_dir(), report
    assert report["kept_reasons"]["unharvested_work"] == 1


def test_dry_final_checks_use_the_shared_home_removal_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "dry-final-check-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old state")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    census_paths = []
    census_eligibility = []

    def clear_census(paths, *, census_diagnostics=None, **kwargs):
        census_paths.append([os.path.abspath(path) for path in paths])
        census_eligibility.append(kwargs.get("eligible_for_platform_eperm"))
        if census_diagnostics is not None:
            census_diagnostics["last_exited_before_read_pids"] = []
        return {os.path.abspath(path): (True, "") for path in paths}

    real_batch = reaper._quarantine_and_remove_home_batch
    batch_calls = []

    def observe_batch(homes, *, dry=False, **kwargs):
        batch_calls.append((list(homes), dry))
        return real_batch(homes, dry=dry, **kwargs)

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", clear_census)
    monkeypatch.setattr(reaper, "_quarantine_and_remove_home_batch", observe_batch)
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True, now=NOW,
        identity_probe=_dead, delete=False, final_checks=True,
    )

    assert report["would_delete_count"] == 1
    assert report["open_file_census"]["final_check_calls"] == 1
    assert report["open_file_census"]["final_census_calls"] == 1
    assert report["open_file_census"]["final_census_homes"] == 1
    assert census_paths == [[os.path.abspath(home)]] * 3
    assert len(batch_calls) == 1
    batch, dry = batch_calls[0]
    assert dry is True
    assert [candidate["home"] for candidate in batch] == [home]


def test_final_home_batch_uses_measured_awake_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    home = homes / "old-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old state")
    candidate = _batch_removal_candidate(home)
    real_snapshot = reaper._tree_snapshot
    final_census_ran = False

    def snapshot(path, **kwargs):
        result = real_snapshot(path, **kwargs)
        if final_census_ran:
            return {**result, "newest_mtime": NOW.timestamp()}
        return result

    def clear_final_census(paths, **_kwargs):
        nonlocal final_census_ran
        final_census_ran = True
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(reaper, "_tree_snapshot", snapshot)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", clear_final_census)
    diagnostics = {}

    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=None,
        census_diagnostics=diagnostics, quarantine_paths=[], dry=True,
    )

    assert final_census_ran
    assert outcomes == [(True, "")]
    assert diagnostics["final_census_calls"] == 1
    assert home.is_dir()


def test_final_home_batch_keeps_when_awake_age_is_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    dispatch = homes.parent / "dispatch"
    dispatch.mkdir()
    home = homes / "unknown-age-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old state")
    candidate = _batch_removal_candidate(home)
    candidate.pop("awake_age_seconds")
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda paths, **_kwargs: (
            {os.path.abspath(path): (True, "") for path in paths}, "",
        ),
    )

    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=None,
        census_diagnostics={}, quarantine_paths=[], dry=True,
    )

    assert outcomes == [(False, "awake_age_unknown")]
    assert home.is_dir()


def test_final_home_batch_census_blocks_live_holder_for_one_of_many_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    candidates = []
    for name in ("batch-held-home", "batch-clear-home", "batch-clear-home-2"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old state")
        candidates.append(_batch_removal_candidate(home))
    final_census_paths = []

    def final_census(paths, **_kwargs):
        final_census_paths.append([os.path.abspath(path) for path in paths])
        result = {os.path.abspath(path): (True, "") for path in paths}
        result[os.path.abspath(candidates[0]["home"])] = (False, "lsof_hit")
        return result, ""

    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", final_census)
    diagnostics = {}

    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=None,
        census_diagnostics=diagnostics, quarantine_paths=[], dry=True,
    )

    expected = [os.path.abspath(candidate["home"]) for candidate in candidates]
    assert final_census_paths == [expected, [expected[1]], [expected[2]]]
    assert outcomes == [(False, "open_file"), (True, ""), (True, "")]
    assert diagnostics["final_census_calls"] == 1
    assert diagnostics["final_census_homes"] == len(candidates)
    assert all(candidate["home"].is_dir() for candidate in candidates)


def _many_codex_maintenance_homes(
    tmp_path: Path, monkeypatch, count: int,
) -> tuple[Path, Path, Path, list[Path]]:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    candidates = []
    for index in range(count):
        name = f"shared-final-census-{index:03d}"
        home = _home(homes, name)
        _record(
            ledger, name, engine="codex",
            codex_session_id=f"00000000-0000-0000-0000-{index:012d}",
            codex_home=str(home), ended_at=NOW - dt.timedelta(days=8),
        )
        _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
        candidates.append(home)
    return homes, ledger, dispatch, candidates


def test_final_home_census_runs_after_each_candidate_is_quarantined(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, candidates = _many_codex_maintenance_homes(
        tmp_path, monkeypatch, 17,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    census_paths = []

    def final_census(paths, **_kwargs):
        census_paths.append(list(paths))
        quarantined = [
            Path(path) for path in paths
            if Path(path).name.startswith(".reaping-")
        ]
        assert quarantined
        assert len(quarantined) == len(paths) // 2
        for quarantine in quarantined:
            assert quarantine.is_dir()
            original = next(
                home for home in candidates
                if quarantine.name.startswith(f".reaping-{home.name}-")
            )
            assert not original.exists()
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    monkeypatch.setattr(reaper, "_final_home_process_snapshot", final_census)
    report = _run_codex_maintenance(
        homes, ledger, delete=True, final_checks=True,
    )

    assert [len(paths) for paths in census_paths] == [2] * len(candidates)
    assert report["deleted_count"] == len(candidates)
    assert report["open_file_census"]["final_check_calls"] == len(candidates)
    assert report["open_file_census"]["final_census_calls"] == len(candidates)
    assert report["open_file_census"]["final_census_homes"] == len(candidates)
    assert all(not home.exists() for home in candidates)


def test_holder_opened_after_classification_before_rename_blocks_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, candidates = _many_codex_maintenance_homes(
        tmp_path, monkeypatch, 1,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    held_home = candidates[0]
    classification_sampled = []
    holder_fd = []
    real_rename = reaper.os.rename
    real_open = os.open

    def classification_census(paths, **_kwargs):
        classification_sampled.append(tuple(paths))
        return {os.path.abspath(path): (True, "") for path in paths}

    def open_before_rename(source, destination):
        if Path(source) == held_home and Path(destination).name.startswith(
            f".reaping-{held_home.name}-",
        ):
            assert classification_sampled
            holder_fd.append(real_open(held_home / "state.sqlite", os.O_RDONLY))
        return real_rename(source, destination)

    def final_census(paths, **_kwargs):
        assert holder_fd
        os.fstat(holder_fd[0])
        quarantined = next(
            Path(path) for path in paths
            if Path(path).name.startswith(f".reaping-{held_home.name}-")
        )
        assert quarantined.is_dir()
        return {
            os.path.abspath(path): (
                False, "lsof_hit",
            ) if Path(path) in (held_home, quarantined) else (True, "")
            for path in paths
        }, ""

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", classification_census)
    monkeypatch.setattr(reaper.os, "rename", open_before_rename)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", final_census)
    try:
        report = _run_codex_maintenance(
            homes, ledger, delete=True, final_checks=True,
        )
    finally:
        for fd in holder_fd:
            os.close(fd)

    assert report["open_file_census"]["final_census_calls"] == 1
    assert report["kept_reasons"]["open_file"] == 1
    assert held_home.is_dir()


def test_next_tick_restores_quarantine_left_before_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, candidates = _many_codex_maintenance_homes(
        tmp_path, monkeypatch, 1,
    )
    home = candidates[0]
    quarantine = homes / f".reaping-{home.name}-123-456"
    os.rename(home, quarantine)
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    final_census_calls = []
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda paths, **_kwargs: (
            final_census_calls.append(tuple(paths))
            or ({os.path.abspath(path): (True, "") for path in paths}, "")
        ),
    )

    report = _run_codex_maintenance(
        homes, ledger, delete=True, final_checks=True,
    )

    assert home.is_dir()
    assert not quarantine.exists()
    assert not final_census_calls
    assert report["kept_reasons"]["quarantine_restored"] == 1


def test_final_census_failure_restores_every_candidate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, candidates = _many_codex_maintenance_homes(
        tmp_path, monkeypatch, 10,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    census_calls = []

    def fail_census(paths, **_kwargs):
        census_calls.append(tuple(paths))
        raise OSError("simulated census failure")

    monkeypatch.setattr(reaper, "_final_home_process_snapshot", fail_census)
    report = _run_codex_maintenance(
        homes, ledger, delete=True, final_checks=True,
    )

    assert len(census_calls) == len(candidates)
    assert report["open_file_census"]["final_census_calls"] == len(candidates)
    assert report["deleted_count"] == 0
    assert all(home.is_dir() for home in candidates)
    assert report["kept_reasons"]["unreadable"] == len(candidates)


def test_final_home_gate_rechecks_private_roots_before_deletion(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "chmod-race-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old state")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    refresh = reaper._refresh_codex_home_eligibility

    def chmod_root_after_refresh(*args, **kwargs):
        result = refresh(*args, **kwargs)
        homes.chmod(0o755)
        return result

    monkeypatch.setattr(
        reaper, "_refresh_codex_home_eligibility", chmod_root_after_refresh,
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert report["kept_reasons"].get("homes_root_not_private") == 1
    assert home.is_dir()


def test_privacy_failure_after_quarantine_rename_leaves_path_reported(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "privacy-lost-after-rename"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old state")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), ended_at=NOW - dt.timedelta(days=8),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    real_rename = os.rename
    rename_calls = []

    def rename_then_change_mode(source, destination):
        real_rename(source, destination)
        source_path = Path(source)
        destination_path = Path(destination)
        rename_calls.append((source_path, destination_path))
        if source_path == home and destination_path.name.startswith(".reaping-"):
            destination_path.chmod(0o755)

    monkeypatch.setattr(reaper.os, "rename", rename_then_change_mode)

    report = _run_codex_maintenance(homes, ledger, probe=_dead, delete=True)

    assert len(rename_calls) == 1
    quarantine = rename_calls[0][1]
    assert not home.exists()
    assert quarantine.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["homes_root_not_private"] == 1
    assert report["quarantine_paths"] == [str(quarantine)]


@pytest.mark.parametrize(
    ("mode", "other_owner", "accepted"),
    [
        (0o700, False, True),
        (0o755, False, False),
        (0o500, False, False),
        (0o2700, False, False),
        (0o700, True, False),
    ],
)
def test_dispatch_adapter_enforces_private_home_without_chmod(
    tmp_path: Path, monkeypatch, mode: int, other_owner: bool, accepted: bool,
) -> None:
    state = tmp_path / "state"
    homes = state / "dispatch-homes"
    homes.mkdir(parents=True, mode=0o700)
    homes.chmod(0o700)
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(state))
    dispatch_id = "new-private-home"
    home = homes / dispatch_id
    home.mkdir(mode=0o700)
    home.chmod(mode)
    actual_uid = os.getuid()
    if other_owner:
        monkeypatch.setattr(
            goalflight_dispatch.os, "getuid", lambda: actual_uid + 1,
        )

    def resolve_existing_home(_project_root, _account, _dispatch_id):
        return str(home), "acct"

    if accepted:
        resolved = goalflight_dispatch._call_resolve_codex_seat(
            SimpleNamespace(resolve_codex_seat=resolve_existing_home),
            tmp_path, "acct", dispatch_id,
        )
        assert resolved == (str(home), "acct")
    else:
        with pytest.raises(goalflight_dispatch.DispatchUsageError):
            goalflight_dispatch._call_resolve_codex_seat(
                SimpleNamespace(resolve_codex_seat=resolve_existing_home),
                tmp_path, "acct", dispatch_id,
            )

    assert stat.S_IMODE(home.lstat().st_mode) == mode


@pytest.mark.parametrize("mode", [0o500, 0o2700, 0o1700, 0o7700])
def test_codex_home_requires_exact_private_mode(
    tmp_path: Path, monkeypatch, mode: int,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "not-exactly-private"
    home.mkdir(mode=0o700)
    home.chmod(mode)

    assert not reaper._private_codex_home(homes, home)


def test_codex_homes_roots_require_private_current_uid_directories(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    state_root = homes.parent
    assert state_root.stat().st_uid == os.getuid()
    assert stat.S_IMODE(state_root.stat().st_mode) == 0o700
    assert homes.stat().st_uid == os.getuid()
    assert stat.S_IMODE(homes.stat().st_mode) == 0o700
    assert reaper._private_codex_homes_root(homes)

    state_root.chmod(0o750)
    assert not reaper._private_codex_homes_root(homes)
    state_root.chmod(0o700)
    homes.chmod(0o755)
    assert not reaper._private_codex_homes_root(homes)


def test_nonprivate_codex_homes_root_keeps_all_homes_before_recovery(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "nonprivate-root-home"
    home.mkdir(mode=0o700)
    _record(ledger, home.name, engine="codex", codex_session_id=SESSION_A)
    homes.parent.chmod(0o755)
    monkeypatch.setattr(
        reaper, "_recover_codex_home_quarantines",
        lambda *_args, **_kwargs: pytest.fail("nonprivate roots must fail before recovery"),
    )

    report = _run_codex_maintenance(homes, ledger, final_checks=True)

    assert report["kept_reasons"] == {"homes_root_not_private": 1}
    assert report["home_count"] == 1
    assert report["reason_histogram"]["homes_root_not_private"]["count"] == 1
    assert home.is_dir()


def test_confirmed_exit_dry_run_matches_apply_after_final_recheck(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    calls = 0

    def census(paths, *, census_diagnostics=None, **_kwargs):
        nonlocal calls
        calls += 1
        exited = calls in {2, 5}
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = [4242] if exited else []
            census_diagnostics["last_exited_during_read_pids"] = []
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    dry_report = _run_codex_maintenance(
        homes, ledger, delete=False, final_checks=True,
    )
    apply_report = _run_codex_maintenance(
        homes, ledger, delete=True, final_checks=True,
    )

    assert dry_report["would_delete_count"] == 1
    assert apply_report["deleted_count"] == dry_report["would_delete_count"]
    assert not home.exists()
    assert calls == 5
    assert "estimated_exited_final_census_keeps" not in dry_report


@pytest.mark.parametrize(
    ("blocker", "expected_reason"),
    [
        ("open_file", "open_file"),
        ("late_open_file", "open_file"),
        ("eperm", "lsof_unknown"),
        ("unknown", "lsof_unknown"),
    ],
)
def test_final_home_census_keeps_open_files_and_unreadable_processes(
    tmp_path: Path, monkeypatch, blocker: str, expected_reason: str,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    census_calls = 0

    def census(paths, *, census_diagnostics=None, **_kwargs):
        nonlocal census_calls
        census_calls += 1
        exited = blocker == "late_open_file" and census_calls == 2
        blocked = (
            blocker in {"open_file", "eperm", "unknown"} and census_calls == 2
        ) or (blocker == "late_open_file" and census_calls == 2)
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = [4242] if exited else []
            census_diagnostics["last_exited_during_read_pids"] = []
            if blocked and blocker == "eperm":
                census_diagnostics.setdefault("process_failures", {})["EPERM"] = 1
            elif blocked and blocker == "unknown":
                census_diagnostics.setdefault("process_failures", {})["short_read"] = 1
        reason = "lsof_hit" if blocker in {"open_file", "late_open_file"} else "lsof_unknown"
        return {
            os.path.abspath(path): (not blocked, reason if blocked else "")
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"][expected_reason] == 1


def test_codex_home_maintenance_keeps_nonterminal_record(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(
        tmp_path, monkeypatch, state="running", include_codex_home=False,
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["kept_reasons"]["non_terminal"] == 1


@pytest.mark.parametrize(
    ("guard", "mutate_after_classification"),
    [
        ("git_keep_ref", False), ("git_keep_ref", True),
        ("unharvested_work", False), ("unharvested_work", True),
    ],
)
def test_codex_home_keep_ref_does_not_protect_home_but_unharvested_work_does(
    tmp_path: Path, monkeypatch, guard: str,
    mutate_after_classification: bool,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "codex-maintenance"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"database")
    old = (NOW - dt.timedelta(days=30)).timestamp()
    _set_tree_mtime(home, old)

    project = ledger.parent / "test-project"
    commit = None
    if guard == "git_keep_ref":
        (project / "work.txt").write_text("dispatch work", encoding="utf-8")
        subprocess.run(["git", "-C", str(project), "add", "work.txt"], check=True)
        subprocess.run(
            ["git", "-C", str(project), "-c", "user.name=Test", "-c",
             "user.email=test@example.invalid", "commit", "--quiet", "-m", "work"],
            check=True,
        )
        commit = subprocess.run(
            ["git", "-C", str(project), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()
        _set_tree_mtime(home, (NOW - dt.timedelta(days=1)).timestamp())

    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        project_root=str(project), ended_at=NOW - dt.timedelta(days=30),
        **({"worktree_head": commit} if commit else {}),
    )
    child_id = "codex-maintenance-child"
    child_record = None
    if guard == "unharvested_work":
        child_record = _record(
            ledger, child_id, parent_dispatch_id=home.name,
            ended_at=NOW - dt.timedelta(days=30),
            unharvested_work=not mutate_after_classification,
        )

    def add_real_keep_ref() -> None:
        assert commit is not None
        subprocess.run(
            ["git", "-C", str(project), "update-ref", "refs/keep/dispatch-work", commit],
            check=True,
        )

    if not mutate_after_classification and guard == "git_keep_ref":
        add_real_keep_ref()

    if mutate_after_classification:
        census_real = reaper._legacy_scratch_process_snapshot
        changed = False

        def census_then_mutate(paths, **kwargs):
            nonlocal changed
            result = census_real(paths, **kwargs)
            if not changed:
                if guard == "git_keep_ref":
                    add_real_keep_ref()
                else:
                    assert child_record is not None
                    child_path = ledger / (
                        f"{reaper.goalflight_compat.safe_dispatch_filename(child_id)}.json"
                    )
                    fresh_child = json.loads(child_path.read_text(encoding="utf-8"))
                    fresh_child["unharvested_work"] = True
                    child_path.write_text(json.dumps(fresh_child), encoding="utf-8")
                changed = True
            return result

        monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census_then_mutate)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    if guard == "git_keep_ref":
        assert not home.exists(), report
        assert report["deleted_count"] == 1
    else:
        assert home.is_dir(), report
        assert report["deleted_count"] == 0
        assert report["kept_reasons"].get("unharvested_work") == 1, report["kept_reasons"]


@pytest.mark.parametrize(
    ("guard", "keep_ref"),
    [
        ("git_keep_ref", "refs/keep/dispatch-work"),
        ("git_keep_ref", "refs/goalflight/keep/dispatch-work"),
        ("unharvested_work", None),
        ("ledger_signature", None),
    ],
)
def test_codex_home_rechecks_safety_after_final_census(
    tmp_path: Path, monkeypatch, guard: str, keep_ref: str | None,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "codex-final-census-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"database")
    old = (NOW - dt.timedelta(days=30)).timestamp()
    _set_tree_mtime(home, old)

    project = ledger.parent / "test-project"
    commit = None
    if guard == "git_keep_ref":
        (project / "work.txt").write_text("dispatch work", encoding="utf-8")
        subprocess.run(["git", "-C", str(project), "add", "work.txt"], check=True)
        subprocess.run(
            ["git", "-C", str(project), "-c", "user.name=Test", "-c",
             "user.email=test@example.invalid", "commit", "--quiet", "-m", "work"],
            check=True,
        )
        commit = subprocess.run(
            ["git", "-C", str(project), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()

    record = _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        project_root=str(project), ended_at=NOW - dt.timedelta(days=30),
        **({"worktree_head": commit} if commit else {}),
    )
    real_final_census = reaper._final_home_process_snapshot
    changed = False

    def mutate_after_census(paths, **kwargs):
        nonlocal changed
        result = real_final_census(paths, **kwargs)
        if not changed:
            if guard == "git_keep_ref":
                assert commit is not None and keep_ref is not None
                subprocess.run(
                    ["git", "-C", str(project), "update-ref", keep_ref, commit],
                    check=True,
                )
            else:
                record_path = ledger / (
                    f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json"
                )
                current = json.loads(record_path.read_text(encoding="utf-8"))
                if guard == "unharvested_work":
                    current["unharvested_work"] = True
                else:
                    current["post_census_marker"] = "changed"
                record_path.write_text(json.dumps(current), encoding="utf-8")
            changed = True
        return result

    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot", mutate_after_census,
    )
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert changed
    if guard == "git_keep_ref":
        assert not home.exists(), report
        assert report["deleted_count"] == 1
    else:
        expected_reason = (
            "unharvested_work" if guard == "unharvested_work"
            else "eligibility_changed"
        )
        assert home.is_dir(), report
        assert report["deleted_count"] == 0
        assert report["kept_reasons"][expected_reason] == 1, report["kept_reasons"]


def test_low_space_home_selection_replaces_candidate_rejected_by_lsof(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    floor = reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
    free_bytes = [floor - 1_000_000_000]
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=free_bytes[0]),
    )
    candidates = []
    old = (NOW - dt.timedelta(days=10)).timestamp()
    for name in ("a-occupied-old-home", "b-replacement-home", "c-extra-home"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old")
        _set_tree_mtime(home, old)
        _record(
            ledger, name, ended_at=NOW - dt.timedelta(days=10),
            engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home),
            codex_home_owner_dispatch_id=name,
        )
        candidates.append(home)

    snapshot_real = reaper._tree_snapshot

    def large_home_snapshot(path: Path, **kwargs):
        snapshot = snapshot_real(path, **kwargs)
        if Path(path).parent == homes:
            snapshot["allocated_bytes"] = 2_000_000_000
        return snapshot

    monkeypatch.setattr(reaper, "_tree_snapshot", large_home_snapshot)

    def census(paths, **_kwargs):
        return {
            os.path.abspath(path): (
                False, "lsof_hit",
            ) if Path(path) == candidates[0] else (True, "")
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda paths, **_kwargs: (
            {os.path.abspath(path): (True, "") for path in paths}, "",
        ),
    )
    delete_real = reaper._delete_artifact

    def tracked_home_delete(path, kind, **kwargs):
        removed = delete_real(path, kind, **kwargs)
        if removed and kind == "home":
            free_bytes[0] = (
                floor + reaper.DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES + 1
            )
        return removed

    monkeypatch.setattr(reaper, "_delete_artifact", tracked_home_delete)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert report["deleted_count"] == 1, report["kept_reasons"]
    assert candidates[0].is_dir()
    assert not candidates[1].exists()
    assert candidates[2].is_dir()
    assert report["kept_reasons"]["open_file"] == 1
    assert report["kept_reasons"]["free_space_floor_recovered"] == 1


def test_low_space_home_order_uses_oldest_terminal_record(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    floor = reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
    free_bytes = [floor - 1_000_000_000]
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=free_bytes[0]),
    )
    recent = (NOW - dt.timedelta(days=30)).timestamp()
    older = (NOW - dt.timedelta(days=40)).timestamp()
    oldest_record_time = NOW - dt.timedelta(days=70)
    newer_record_time = NOW - dt.timedelta(days=60)
    root_older = homes / "a-root-old-nested-new"
    tree_older = homes / "z-tree-older"
    for home, root_mtime, child_mtime, ended_at in (
        (root_older, (NOW - dt.timedelta(days=60)).timestamp(), recent, oldest_record_time),
        (tree_older, older, older, newer_record_time),
    ):
        home.mkdir(mode=0o700)
        state = home / "state.sqlite"
        state.write_bytes(b"old")
        _set_tree_mtime(home, root_mtime)
        os.utime(state, (child_mtime, child_mtime))
        _record(
            ledger, home.name, ended_at=ended_at, engine="codex",
            codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )

    snapshot_real = reaper._tree_snapshot

    def large_home_snapshot(path: Path, **kwargs):
        snapshot = snapshot_real(path, **kwargs)
        if Path(path).parent == homes:
            snapshot["allocated_bytes"] = 2_000_000_000
        return snapshot

    monkeypatch.setattr(reaper, "_tree_snapshot", large_home_snapshot)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda paths, **_kwargs: (
            {os.path.abspath(path): (True, "") for path in paths}, "",
        ),
    )
    delete_real = reaper._delete_artifact

    def tracked_home_delete(path, kind, **kwargs):
        removed = delete_real(path, kind, **kwargs)
        if removed and kind == "home":
            free_bytes[0] = (
                floor + reaper.DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES + 1
            )
        return removed

    monkeypatch.setattr(reaper, "_delete_artifact", tracked_home_delete)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert report["deleted_count"] == 1, report
    assert not root_older.exists()
    assert tree_older.is_dir()


def test_codex_home_dry_run_uses_one_census_without_final_refresh(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    calls = []

    def census(paths, *, deadline=None, census_diagnostics=None, **_kwargs):
        calls.append(tuple(paths))
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["elapsed_seconds"] = 0.01
            census_diagnostics["process_cpu_seconds"] = 0.005
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    monkeypatch.setattr(
        reaper, "_refresh_codex_home_eligibility",
        lambda *_args, **_kwargs: pytest.fail("dry-run performed final refresh"),
    )

    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert report["would_delete_count"] == 1
    assert report["kept_reasons"] == {}
    assert len(calls) == 1
    assert report["open_file_census"]["calls"] == 1
    assert report["phase_process_cpu_seconds"]["classification_census"] == 0.005
    assert report["phase_timings"]["classification_census_wall_seconds"] == 0.01


def test_codex_home_maintenance_keeps_live_worker(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)

    report = _run_codex_maintenance(
        homes, ledger, probe=lambda _row: (True, "live"), delete=True,
    )

    assert home.is_dir()
    assert report["kept_reasons"]["live_worker"] == 1


def test_finished_owner_only_record_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    _record(
        ledger, "finished-owner-only-reference", engine="codex",
        codex_home_owner_dispatch_id=home.name,
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["kept_reasons"]["home_owner_mismatch"] == 1


@pytest.mark.skipif(sys.platform == "darwin", reason="APFS rejects non-UTF-8 path components")
def test_non_utf8_home_name_is_kept_before_quarantine(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / os.fsdecode(b"bad-\xff-home")
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"keep")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=False, include_housekeeping=True,
    )

    assert home.is_dir()
    assert not list(homes.glob(".reaping-*"))
    assert report["codex_home_maintenance"]["kept_reasons"]["non_utf8_home_name"] == 1


def test_missing_record_symlink_uses_resume_lock_and_liveness_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    target = homes.parent / "symlink-target"
    target.mkdir(mode=0o700)
    (target / "state.sqlite").write_bytes(b"target remains")
    _set_tree_mtime(target, (NOW - dt.timedelta(days=10)).timestamp())
    home = homes / "old-symlink-home"
    home.symlink_to(target, target_is_directory=True)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(home, (old, old), follow_symlinks=False)
    _set_home_creation_age(monkeypatch, home, old)
    census_paths = []

    def clear_census(paths, **_kwargs):
        census_paths.append(tuple(paths))
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", clear_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.is_symlink()
    assert (target / "state.sqlite").read_bytes() == b"target remains"
    assert census_paths and home in census_paths[0] and target in census_paths[0]
    assert report["deleted_count"] == 1


def test_codex_home_keeps_home_when_resume_lineage_member_is_alive(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    child_id = "terminal-lineage-live-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8),
    )

    def probe(record):
        if record["dispatch_id"] == child_id:
            return True, "live"
        return _dead(record)

    report = _run_codex_maintenance(homes, ledger, probe=probe, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["live_worker"] == 1


def test_codex_home_does_not_delete_an_unmapped_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "unmapped-home")
    _set_home_creation_age(monkeypatch, home, (NOW - dt.timedelta(hours=5)).timestamp())

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["missing_record_home_too_recent"] == 1


def test_codex_home_dry_run_histogram_covers_all_homes_and_sizes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, eligible_home, _owner = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    unmapped_home = _home(homes, "histogram-unmapped")
    _set_home_creation_age(
        monkeypatch, unmapped_home, (NOW - dt.timedelta(hours=5)).timestamp(),
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _inventory_mtime_ns = inventory

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
        records_complete=True, now=NOW, identity_probe=_dead, delete=False,
        home_sizes={
            os.path.abspath(eligible_home): 4 * 1024 ** 3,
            os.path.abspath(unmapped_home): 2 * 1024 ** 3,
        },
    )

    histogram = report["reason_histogram"]
    assert report["home_count"] == 2
    assert histogram["would_delete"] == {
        "count": 1, "allocated_bytes": 4 * 1024 ** 3,
        "allocated_gib": 4.0, "size_unknown_count": 0,
    }
    assert histogram["missing_record_home_too_recent"] == {
        "count": 1, "allocated_bytes": 2 * 1024 ** 3,
        "allocated_gib": 2.0, "size_unknown_count": 0,
    }


def test_codex_home_maintenance_continues_across_per_home_locks(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for index in range(3):
        home = _home(homes, f"batch-home-{index}")
        _record(
            ledger, home.name, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home),
            codex_home_owner_dispatch_id=home.name,
        )

    report = _run_codex_maintenance(homes, ledger)

    assert report["would_delete_count"] == 3, report
    assert "batch_deferred" not in report["kept_reasons"]
    assert len([path for path in homes.iterdir() if path.name.startswith("batch-home-")]) == 3


def test_codex_home_maintenance_continues_past_128_until_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _eligible_home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    for index in range(129):
        home = _home(homes, f"deadline-home-{index:03d}")
        _record(
            ledger, home.name, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
    homes_before = set(homes.iterdir())

    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    remove_artifact = reaper._delete_artifact
    deleted = []

    def stop_after_129th_delete(path, kind, **kwargs):
        removed = remove_artifact(path, kind, **kwargs)
        if removed:
            deleted_path = Path(path)
            original = next((
                candidate for candidate in homes_before
                if deleted_path.name.startswith(f".reaping-{candidate.name}-")
            ), deleted_path)
            deleted.append(original)
            if len(deleted) == 129:
                clock[0] = 10.0
        return removed

    monkeypatch.setattr(reaper, "_delete_artifact", stop_after_129th_delete)
    report = _run_codex_maintenance(
        homes, ledger, delete=True, deadline=10.0,
    )

    assert len(deleted) == 129
    assert report["deleted_count"] == 129
    assert report["not_reached_count"] == 1
    remaining_homes = {
        home for home in homes.iterdir()
        if home.name not in {".resume-locks", ".tombstones"}
    }
    assert remaining_homes == homes_before - set(deleted)


def test_ineligible_home_population_does_not_starve_old_eligible_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, eligible_home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    ineligible_homes = []
    for index in range(25):
        home = _home(homes, f"running-home-{index:02d}")
        _record(
            ledger, home.name, state="running", engine="codex",
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
        _set_tree_mtime(home, (NOW - dt.timedelta(days=2)).timestamp())
        ineligible_homes.append(home)

    tree_walks = []
    real_tree_snapshot = reaper._tree_snapshot

    def track_tree_snapshot(path, **kwargs):
        tree_walks.append(Path(path))
        return real_tree_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", track_tree_snapshot)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not eligible_home.exists()
    assert all(home.is_dir() for home in ineligible_homes)
    assert report["deleted_count"] == 1
    assert tree_walks
    assert all(
        path == eligible_home or path.name.startswith(f".reaping-{eligible_home.name}-")
        for path in tree_walks
    )


def test_codex_home_batch_backfills_past_128_open_file_rejections(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, eligible_home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    rejected = set()
    for index in range(128):
        home = _home(homes, f"open-home-{index:03d}")
        large_file = home / "session-data.jsonl"
        large_file.write_bytes(b"x" * 8192)
        old = (NOW - dt.timedelta(days=8)).timestamp()
        os.utime(large_file, (old, old))
        os.utime(home, (old, old))
        _record(
            ledger, home.name, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
        rejected.add(os.path.abspath(home))

    census_calls = []

    def reject_first_batch(paths, *, deadline=None, **_kwargs):
        normalized = [os.path.abspath(path) for path in paths]
        census_calls.extend(normalized)
        return {
            path: (False, "lsof_hit") if path in rejected else (True, "")
            for path in normalized
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", reject_first_batch)
    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert len(census_calls) == 129
    assert census_calls.count(os.path.abspath(eligible_home)) == 1
    assert len(set(census_calls)) == 129
    assert report["would_delete_count"] == 1
    assert report["kept_reasons"]["open_file"] == 128


def test_codex_home_order_uses_terminal_age_then_largest_size(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    oldest = _home(homes, "tree-oldest")
    tie_small = _home(homes, "tree-tie-small")
    tie_large = _home(homes, "tree-tie-large")
    newest = _home(homes, "tree-newest")
    homes_by_id = {
        home.name: home for home in (oldest, tie_small, tie_large, newest)
    }
    terminal_times = {
        "tree-oldest": NOW - dt.timedelta(days=10),
        "tree-tie-small": NOW - dt.timedelta(days=9),
        "tree-tie-large": NOW - dt.timedelta(days=9),
        "tree-newest": NOW - dt.timedelta(days=8),
    }
    root_mtime = (NOW - dt.timedelta(days=11)).timestamp()
    for dispatch_id, home in homes_by_id.items():
        _record(
            ledger, dispatch_id, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=dispatch_id,
            ended_at=terminal_times[dispatch_id],
        )
        file_count = 4 if dispatch_id == "tree-tie-large" else 1
        for index in range(file_count):
            nested = home / f"nested-{index}.jsonl"
            nested.write_bytes(b"x" * 32)
            activity = (
                NOW - dt.timedelta(hours=1)
                if dispatch_id == "tree-newest"
                else terminal_times[dispatch_id]
            ).timestamp()
            os.utime(nested, (activity, activity))
        os.utime(home / "state.sqlite", (root_mtime, root_mtime))
        os.utime(home, (root_mtime, root_mtime))

    seen = []

    def record_order(paths, *, deadline=None, **_kwargs):
        seen.extend(Path(path).name for path in paths)
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", record_order)
    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert report["would_delete_count"] == 4
    assert seen == ["tree-oldest", "tree-tie-large", "tree-tie-small", "tree-newest"]


def test_codex_home_reclaim_precedes_scan_but_incomplete_scan_blocks_artifacts(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "reclaim-before-census")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
    )
    tail_id = "reached-before-incomplete-census"
    _record(ledger, tail_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{tail_id}.tail"
    tail.write_bytes(b"old tail")
    clock = [1000.0]
    phase_budgets = {
        "ledger_setup": 15.0,
        "home": 300.0,
        "scratch_scan": 15.0,
        "scratch_retention": 70.0,
        "artifact_scan": 50.0,
        "candidate_selection": 55.0,
        "deletion": 50.0,
        "home_inventory": 20.0,
        "grok_archive": 10.0,
    }
    home_deadlines: list[float | None] = []
    scan_deadlines: list[float] = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    real_home_maintenance = reaper._run_codex_home_maintenance

    def overrun_home_budget(**kwargs):
        home_deadlines.append(kwargs["deadline"])
        assert kwargs["deadline"] is None
        report = real_home_maintenance(**kwargs)
        clock[0] = 1300.1
        return report

    monkeypatch.setattr(reaper, "_run_codex_home_maintenance", overrun_home_budget)
    monkeypatch.setattr(reaper, "_run_grok_orphan_archive", lambda **_kwargs: {})

    def incomplete_census(*_args, scan_status=None, **_kwargs):
        scan_deadlines.append(_kwargs["deadline"])
        assert clock[0] > 1300.0, "artifact scan must run after the home reservation"
        assert not home.exists(), "home reclaim must run before the artifact census"
        assert scan_status is not None
        scan_status["complete"] = False
        artifacts = {}
        reaper._add_artifact(artifacts, tail, "tail", {tail_id})
        return artifacts, {}

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", incomplete_census)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=True, include_housekeeping=True,
        phase_slices=phase_budgets,
        deadline=clock[0] + sum(phase_budgets.values()),
        sweep_deadline=clock[0] + 900.0,
    )

    assert not home.exists()
    assert home_deadlines == [None]
    assert scan_deadlines == [1350.1]
    assert tail.is_file()
    assert not Path(str(tail) + ".gz").exists()
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert report["dispatch_gc"]["compressed_count"] == 0
    assert report["deadline_skipped"] == ["dispatch artifact census was incomplete"]
    assert not report["budget_measurable"]


def test_sweep_uses_fixed_phase_budgets(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project-root"
    (project / ".git").mkdir(parents=True)
    import goalflight_seat_dedupe
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    clock = [1000.0]
    events: list[tuple[str, float, float]] = []
    expected_retention_budgets = {
        "ledger_setup": 15.0,
        "home": 300.0,
        "scratch_scan": 15.0,
        "scratch_retention": 70.0,
        "artifact_scan": 50.0,
        "candidate_selection": 55.0,
        "deletion": 50.0,
        "home_inventory": 20.0,
        "grok_archive": 10.0,
    }
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        reaper, "_run_dispatch_scratch_phase", lambda **_kwargs: ({}, {}),
    )
    def capture_retention(**kwargs):
        assert kwargs["phase_slices"] == expected_retention_budgets
        events.append(("retention", clock[0], kwargs["deadline"]))
        clock[0] = kwargs["deadline"]
        return {"deadline_skipped": []}

    def run_read_only(_root, *, deadline, **_kwargs):
        events.append(("read_only", clock[0], deadline))
        clock[0] = deadline

    def run_gc(_argv, *, deadline, **_kwargs):
        events.append(("gc_remint", clock[0], deadline))
        return 0

    def run_dedupe(_roots, *, deadline, **_kwargs):
        events.append(("dedupe", clock[0], deadline))
        clock[0] = deadline
        return {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
            "errors": [], "skip_counts": {},
        }

    monkeypatch.setattr(reaper, "_run_dispatch_retention", capture_retention)
    monkeypatch.setattr(reaper, "_project_roots", lambda *_args, **_kwargs: {project})
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "reap_read_only_worktrees", run_read_only)
    monkeypatch.setattr(goalflight_worktree_gc, "main", run_gc)
    monkeypatch.setattr(goalflight_seat_dedupe, "_dedupe_pools", run_dedupe)
    monkeypatch.setattr(reaper, "_prune_remint_archive_fleet", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)

    assert reaper._SWEEP_RETENTION_PHASE_BUDGET_SECONDS == expected_retention_budgets
    assert reaper._SWEEP_READ_ONLY_SLICE_SECONDS == 90.0
    assert reaper._SWEEP_DEDUPE_SLICE_SECONDS == 90.0
    total_phase_budget = (
        sum(expected_retention_budgets.values())
        + reaper._SWEEP_READ_ONLY_SLICE_SECONDS
        + reaper._SWEEP_DEDUPE_SLICE_SECONDS
        + reaper._SWEEP_GC_REMINT_SLICE_SECONDS
    )
    assert total_phase_budget == 885.0
    assert 900.0 - total_phase_budget == 15.0
    assert reaper._SWEEP_GC_REMINT_SLICE_SECONDS == 120.0

    reaper._run_sweep_body_impl(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        measurements={}, dispatch_gc_apply=True, deadline=clock[0] + 900.0,
    )

    assert [event[0] for event in events] == ["retention", "read_only", "dedupe", "gc_remint"]
    assert events == [
        ("retention", 1000.0, 1585.0),
        ("read_only", 1585.0, 1675.0),
        ("dedupe", 1675.0, 1765.0),
        ("gc_remint", 1765.0, 1885.0),
    ]


def test_home_phase_precedes_bounded_artifact_rollout_scan(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project-root"
    subprocess.run(["git", "init", "--quiet", str(project)], check=True)
    home = _home(homes, "home-after-rollout-scan")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
        codex_home_owner_dispatch_id=home.name,
        project_root=str(project),
        ended_at=NOW - dt.timedelta(days=10),
    )
    _record(
        ledger, "rollout-scan-row", engine="codex", codex_session_id=SESSION_B,
        account="seat-a", effective_account="seat-a", project_root=str(project),
    )
    account_home = tmp_path / "account-home"
    sessions = account_home / "sessions"
    sessions.mkdir(parents=True)
    for index in range(5):
        (sessions / f"unused-{index}").write_text("", encoding="utf-8")

    import goalflight_codex_sessions
    import goalflight_worktree_gc
    import goalflight_worktree_pool

    clock = [1000.0]
    scanned_entries = []
    home_deadlines = []
    rollout_deadlines = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        goalflight_codex_sessions, "canonical_account_home", lambda _account: account_home,
    )
    monkeypatch.setattr(
        goalflight_codex_sessions.time, "monotonic", lambda: clock[0],
    )
    real_rollout_index = goalflight_codex_sessions.rollout_index

    def track_rollout_index(account_home, *, deadline=None):
        rollout_deadlines.append(deadline)
        return real_rollout_index(account_home, deadline=deadline)

    monkeypatch.setattr(goalflight_codex_sessions, "rollout_index", track_rollout_index)
    real_scandir = os.scandir

    def slow_rollout_directory(path):
        entries = real_scandir(path)
        if isinstance(path, (str, os.PathLike)) and Path(path) == sessions:
            return _SlowScandir(entries, clock, scanned_entries, 130.0)
        return entries

    monkeypatch.setattr(os, "scandir", slow_rollout_directory)
    monkeypatch.setattr(
        reaper, "_run_dispatch_scratch_phase",
        lambda **_kwargs: ({}, {
            "scratch_tombstones_removed_count": 0,
            "scratch_ledger_complete": True,
            "scratch_census_complete": True,
            "scratch_eligible_count": 0,
            "scratch_eligible_bytes": 0,
            "scratch_would_delete_count": 0,
            "scratch_would_delete_bytes": 0,
            "scratch_deleted_count": 0,
            "scratch_deleted_bytes": 0,
            "scratch_kept_reasons": {},
        }),
    )
    real_home_maintenance = reaper._run_codex_home_maintenance

    def track_home_slice(**kwargs):
        home_deadlines.append(kwargs["deadline"])
        return real_home_maintenance(**kwargs)

    monkeypatch.setattr(reaper, "_run_codex_home_maintenance", track_home_slice)
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    monkeypatch.setattr(reaper, "_run_grok_orphan_archive", lambda **_kwargs: {})
    monkeypatch.setattr(reaper, "_prune_remint_archive_fleet", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "reap_read_only_worktrees", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(goalflight_worktree_gc, "main", lambda *_args, **_kwargs: 0)

    result = reaper._run_sweep_body_impl(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        measurements={}, dispatch_gc_apply=True, deadline=clock[0] + 900.0,
    )

    assert len(scanned_entries) == 1, (
        scanned_entries, rollout_deadlines, clock[0], home_deadlines,
    )
    assert rollout_deadlines == [1050.0]
    assert clock[0] == 1130.0
    assert home_deadlines == [None]
    assert not home.exists(), result["artifacts"]["codex_home_maintenance"]["kept_reasons"]
    assert result["artifacts"]["codex_home_maintenance"]["deleted_count"] == 1


def test_artifact_scan_stops_at_slice_during_large_directory_inventory(
    tmp_path: Path, monkeypatch,
) -> None:
    _homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    for index in range(5):
        (dispatch / f"slow-{index}.prompt").write_text("prompt", encoding="utf-8")

    clock = [100.0]
    scanned_entries = []
    dispatch_scans = 0
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    real_scandir = os.scandir

    def slow_dispatch_directory(path):
        nonlocal dispatch_scans
        entries = real_scandir(path)
        if Path(path) == dispatch:
            dispatch_scans += 1
            if dispatch_scans in {1, 2}:
                return _SlowScandir(entries, clock, scanned_entries, 100.0)
        return entries

    monkeypatch.setattr(os, "scandir", slow_dispatch_directory)
    _scratch_artifacts, scratch_complete = reaper._scan_dispatch_scratch_artifacts(
        {}, dispatch_dir=dispatch, deadline=clock[0] + 300.0,
    )
    assert clock[0] == 400.0
    assert len(scanned_entries) == 3
    assert not scratch_complete

    clock[0] = 100.0
    scanned_entries.clear()
    status = {}
    artifacts, _locks = reaper._scan_dispatch_artifacts(
        {}, homes_dir=tmp_path / "empty-homes", dispatch_dir=dispatch,
        pidfile_dir=tmp_path / "empty-pidfiles", deadline=clock[0] + 300.0,
        scan_status=status,
    )

    assert clock[0] == 400.0
    assert dispatch_scans == 2
    assert len(scanned_entries) == 3
    assert len(artifacts) == 2
    assert status == {"complete": False}


def test_partial_total_keeps_budget_eligible_artifacts(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "partial-total-candidate"
    prompt = dispatch / f"{dispatch_id}.prompt"
    prompt.write_text("old prompt", encoding="utf-8")
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10),
        prompt_path=str(prompt),
    )
    unknown = dispatch / "unknown.log"
    unknown.write_text("unmeasured bytes", encoding="utf-8")
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 1_000_000_000)
    real_scan = reaper._scan_dispatch_artifacts

    def partial_scan(*args, **kwargs):
        artifacts, locks = real_scan(*args, **kwargs)
        artifacts[os.path.abspath(unknown)]["bytes"] = None
        return artifacts, locks

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", partial_scan)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert prompt.exists()
    assert report["budget_measurable"] is False
    assert report["budget_met"] is False
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["budget_unmeasurable"] == 1
    assert report["deletion_stop_reason"] == "budget_unmeasurable"
    assert "could not be measured" in report["budget_error"]


def test_sweep_deadline_does_not_skip_home_inventory_or_cleanup(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    eligible = _home(homes, "deadline-home-to-reclaim")
    _record(
        ledger, eligible.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(eligible), codex_home_owner_dispatch_id=eligible.name,
    )
    remaining = _home(homes, "deadline-home-left-unmeasured")
    _set_home_creation_age(
        monkeypatch, remaining, (NOW - dt.timedelta(hours=5)).timestamp(),
    )
    clock = [1000.0]
    sweep_deadline = clock[0] + 100.0
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])

    def complete_artifact_scan(*_args, scan_status, **_kwargs):
        scan_status["complete"] = True
        return {}, {}

    real_home_maintenance = reaper._run_codex_home_maintenance

    def continue_after_sweep_deadline(**kwargs):
        assert kwargs["deadline"] is None
        clock[0] = sweep_deadline + 5.0
        return real_home_maintenance(**kwargs)

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", complete_artifact_scan)
    monkeypatch.setattr(
        reaper, "_run_codex_home_maintenance", continue_after_sweep_deadline,
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, include_housekeeping=True, deadline=sweep_deadline,
    )

    assert not eligible.exists()
    assert remaining.is_dir()
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert report["budget_measurable"] is True
    assert report["budget_met"] is True


def test_complete_artifact_census_uses_live_recorded_path_references(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    old_id = "complete-census-old-tail"
    eligible_id = "complete-census-eligible-tail"
    live_id = "complete-census-live-owner"
    _record(ledger, old_id, ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, eligible_id, ended_at=NOW - dt.timedelta(days=10))
    scratch = _scratch_dir(
        dispatch, eligible_id, idle=dt.timedelta(days=10),
        files={"stdout.log": b"fully evidenced scratch"},
    )
    home = _home(homes, "home-preparation-after-artifact")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        ended_at=NOW - dt.timedelta(days=60),
    )
    eligible_tail = dispatch / f"{eligible_id}.tail"
    eligible_tail.write_bytes(b"old and fully evidenced")
    os.utime(eligible_tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    shared_tail = dispatch / f"{old_id}.tail"
    shared_tail.write_bytes(b"recorded by a live dispatch")
    os.utime(shared_tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    _record(
        ledger, live_id, state="running", ended_at=None,
        stdout_path=str(shared_tail),
    )
    def probe(record, **_kwargs):
        return (True, "live") if record["dispatch_id"] == live_id else _dead(record)

    compressed = []
    events = []
    real_compress = reaper._compress_dispatch_tail
    real_tree_snapshot = reaper._tree_snapshot

    def record_compress(path, *args, **kwargs):
        compressed.append(path)
        events.append("artifact_delete")
        return real_compress(path, *args, **kwargs)

    def record_home_snapshot(path, **kwargs):
        if path == home:
            events.append("home_snapshot")
        return real_tree_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_compress_dispatch_tail", record_compress)
    monkeypatch.setattr(reaper, "_tree_snapshot", record_home_snapshot)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=probe,
        delete=True, dispatch_gc_apply=True,
    )

    assert report["deadline_skipped"] == []
    assert not scratch.exists()
    assert report["deleted_count"] == 1
    assert not eligible_tail.exists()
    assert Path(str(eligible_tail) + ".gz").exists()
    assert compressed == [eligible_tail]
    assert events.index("artifact_delete") < events.index("home_snapshot")
    assert shared_tail.is_file()
    assert report["dispatch_gc"]["classes"]["skipped_live"]["count"] == 1
    assert live_id in report["dispatch_gc"]["skipped_live_by_reason"][
        "live_worker"
    ]["example_dispatch_ids"]


def test_complete_scan_eligibility_matches_production(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    production_source = subprocess.run(
        ["git", "show", "23decb03:scripts/goalflight_reap_dispatch_homes.py"],
        cwd=ROOT, check=True, capture_output=True, text=True,
    ).stdout
    production = types.ModuleType("goalflight_reap_dispatch_homes_production")
    production.__file__ = str(ROOT / "scripts/goalflight_reap_dispatch_homes.py")
    monkeypatch.setitem(sys.modules, production.__name__, production)
    exec(compile(production_source, production.__file__, "exec"), production.__dict__)

    shared_id = "comparison-shared-owner"
    live_id = "comparison-live-owner"
    hardlink_a_id = "comparison-hardlink-a"
    hardlink_b_id = "comparison-hardlink-b"
    directory_id = "comparison-directory"
    symlink_id = "comparison-symlink"
    home_ids = ("comparison-codex-home-a", "comparison-codex-home-b")
    _record(ledger, shared_id, ended_at=NOW - dt.timedelta(days=10))
    _record(
        ledger, live_id, state="running", ended_at=None,
        stdout_path=str(dispatch / f"{shared_id}.tail"),
    )
    _record(ledger, hardlink_a_id, ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, hardlink_b_id, ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, directory_id, ended_at=NOW - dt.timedelta(days=10))
    _record(ledger, symlink_id, ended_at=NOW - dt.timedelta(days=10))
    home_a = homes / home_ids[0]
    home_b = homes / home_ids[1]
    home_ages = (
        (home_a, 60, 20, 50),
        (home_b, 40, 30, 35),
    )
    for home, root_age_days, ended_age_days, state_age_days in home_ages:
        home.mkdir(mode=0o700)
        state = home / "state.sqlite"
        state.write_bytes(b"old Codex home")
        _set_tree_mtime(home, (NOW - dt.timedelta(days=root_age_days)).timestamp())
        state_activity = (NOW - dt.timedelta(days=state_age_days)).timestamp()
        os.utime(state, (state_activity, state_activity))
        _record(
            ledger, home.name, ended_at=NOW - dt.timedelta(days=ended_age_days),
            engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
    # Root mtimes visit A then B, while production's provisional activity sort
    # visits B then A. Dry-run order does not affect eligibility.

    shared_tail = dispatch / f"{shared_id}.tail"
    shared_tail.write_bytes(b"owned by a live recorded-path reference")
    hardlink_a = dispatch / f"{hardlink_a_id}.log"
    hardlink_b = dispatch / f"{hardlink_b_id}.log"
    hardlink_a.write_bytes(b"two names for one inode")
    os.link(hardlink_a, hardlink_b)
    directory_artifact = dispatch / f"{directory_id}.prompt"
    directory_artifact.mkdir()
    (directory_artifact / "payload").write_bytes(b"directory artifact")
    symlink_artifact = dispatch / f"{symlink_id}.log"
    symlink_artifact.symlink_to(hardlink_a)

    def identity_probe(record, **_kwargs):
        return (True, "live") if record["dispatch_id"] == live_id else _dead(record)

    import goalflight_dispatch

    legacy_scratch = tmp_path / "claude-temp-root"
    monkeypatch.setattr(goalflight_dispatch, "_process_snapshot", lambda: [])
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    modules = (production, reaper)
    for module in modules:
        monkeypatch.setattr(module, "_legacy_claude_scratch_dir", lambda: legacy_scratch)
        monkeypatch.setattr(
            module, "_dispatch_gc_is_resumable",
            lambda _record, _cache, **_kwargs: False,
        )
        monkeypatch.setattr(module, "_scratch_process_group_alive", lambda *_args, **_kwargs: False)
        monkeypatch.setattr(
            module, "_legacy_scratch_process_snapshot",
            lambda paths, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            },
        )

    def normalize_candidate(value):
        if value is None:
            return None
        ids, ended_at = value
        return tuple(sorted(ids)), ended_at.isoformat()

    def run_and_capture(module):
        observed = {
            "scan": None, "generic": [], "tails": [], "scan_complete": None,
            "codex_home_traversal": [],
        }
        original_scan = module._scan_dispatch_artifacts
        original_candidate = module._candidate
        original_tail_decision = module._dispatch_gc_decision
        original_home_eligibility = module._codex_home_eligibility

        def capture_scan(*args, scan_status=None, **kwargs):
            artifacts, locks = original_scan(
                *args, scan_status=scan_status, **kwargs,
            )
            observed["scan_complete"] = scan_status.get("complete")
            observed["scan"] = {
                path: (
                    item["kind"], tuple(sorted(item["refs"])),
                    item["deletable"], item["bytes"],
                )
                for path, item in artifacts.items()
            }
            return artifacts, locks

        def capture_candidate(refs, by_id, evaluations, children, **kwargs):
            result = original_candidate(refs, by_id, evaluations, children, **kwargs)
            frame = inspect.currentframe()
            caller = frame.f_back if frame is not None else None
            try:
                if caller is not None and caller.f_code.co_name == "_run_dispatch_retention":
                    item = caller.f_locals.get("item")
                    if isinstance(item, dict) and item.get("path") is not None:
                        lineage = module._lineage_ids(refs, by_id, children)
                        observed["generic"].append({
                            "path": os.path.abspath(item["path"]),
                            "kind": item["kind"],
                            "refs": tuple(sorted(refs)),
                            "candidate": normalize_candidate(result),
                            "selected": bool(
                                result is not None and item["deletable"]
                                and item["bytes"] is not None
                            ),
                            "record_decisions": tuple(
                                (dispatch_id, evaluations.get(dispatch_id, {}).get("eligible"),
                                 evaluations.get(dispatch_id, {}).get("reason"))
                                for dispatch_id in sorted(lineage)
                            ),
                        })
            finally:
                del frame
            return result

        def capture_tail_decision(path, refs, **kwargs):
            result = original_tail_decision(path, refs, **kwargs)
            frame = inspect.currentframe()
            caller = frame.f_back if frame is not None else None
            try:
                if caller is not None and caller.f_code.co_name == "_run_dispatch_retention":
                    item = caller.f_locals.get("item")
                    if isinstance(item, dict) and item.get("path") is not None:
                        class_name, reason, candidate, age_source = result
                        observed["tails"].append({
                            "path": os.path.abspath(path),
                            "kind": item["kind"],
                            "refs": tuple(sorted(refs)),
                            "class": class_name,
                            "reason": reason,
                            "candidate": normalize_candidate(candidate),
                            "age_source": age_source,
                            "selected": bool(
                                candidate is not None and item["deletable"]
                                and item["bytes"] is not None
                            ),
                        })
            finally:
                del frame
            return result

        def capture_home_eligibility(home, **kwargs):
            if home.name in home_ids and kwargs.get("provisional_gate") is not None:
                observed["codex_home_traversal"].append(home.name)
            return original_home_eligibility(home, **kwargs)

        monkeypatch.setattr(module, "_scan_dispatch_artifacts", capture_scan)
        monkeypatch.setattr(module, "_candidate", capture_candidate)
        monkeypatch.setattr(module, "_dispatch_gc_decision", capture_tail_decision)
        monkeypatch.setattr(module, "_codex_home_eligibility", capture_home_eligibility)
        report = module._run_dispatch_retention(
            homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
            pidfile_dir=pidfiles, now=NOW, identity_probe=identity_probe,
            delete=False, dispatch_gc_apply=False, include_housekeeping=True,
        )
        signature = {
            "scan_complete": observed["scan_complete"],
            "artifacts": observed["scan"],
            "decisions": sorted(
                observed["generic"] + observed["tails"],
                key=lambda row: (row["path"], row["kind"]),
            ),
            "eligible_count": report["eligible_count"],
            "eligible_bytes": report["eligible_allocated_bytes"],
            "budget_measurable": report["budget_measurable"],
            "codex_home": (
                report["codex_home_maintenance"]["would_delete_count"],
                report["codex_home_maintenance"]["would_delete_bytes"],
                report["codex_home_maintenance"]["kept_reasons"],
            ),
            "codex_home_traversal": tuple(sorted(observed["codex_home_traversal"])),
            "dispatch_gc_classes": report["dispatch_gc"]["classes"],
            "would_compress_count": report["dispatch_gc"]["would_compress_count"],
        }
        return signature

    production_result = run_and_capture(production)
    candidate_result = run_and_capture(reaper)

    assert (
        reaper.shutil.disk_usage(homes).free
        > reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES
    )
    assert production_result == candidate_result
    assert production_result["codex_home_traversal"] == tuple(sorted(home_ids))
    assert production_result["budget_measurable"] is True
    assert production_result["scan_complete"] is True
    assert production_result["artifacts"][os.path.abspath(symlink_artifact)][0] == "log"
    assert production_result["artifacts"][os.path.abspath(directory_artifact)][0] == "prompt"
    assert production_result["artifacts"][os.path.abspath(hardlink_a)][1] == (hardlink_a_id,)
    assert production_result["artifacts"][os.path.abspath(hardlink_b)][1] == (hardlink_b_id,)
    assert os.stat(hardlink_a).st_ino == os.stat(hardlink_b).st_ino
    assert symlink_artifact.is_symlink()
    assert directory_artifact.is_dir()
    assert shared_tail.is_file()
    generic_decisions = {
        row["path"]: row for row in production_result["decisions"]
        if row["kind"] != "tail"
    }
    tail_decisions = {
        row["path"]: row for row in production_result["decisions"]
        if row["kind"] == "tail"
    }
    assert generic_decisions[os.path.abspath(hardlink_a)]["selected"] is True
    assert generic_decisions[os.path.abspath(hardlink_b)]["selected"] is True
    assert generic_decisions[os.path.abspath(directory_artifact)]["selected"] is True
    assert generic_decisions[os.path.abspath(symlink_artifact)]["selected"] is False
    assert tail_decisions[os.path.abspath(shared_tail)]["class"] == "skipped_live"
    assert live_id in tail_decisions[os.path.abspath(shared_tail)]["refs"]

    legacy_cursor_path = goalflight_ledger.state_dir() / "dispatch-codex-home-retention.cursor"
    candidate_cursor_path = goalflight_ledger.state_dir() / "homes-retention-cursor.json"

    def run_cursor_capture(module, cursor_path, cursor_value):
        cursor_path.write_text(cursor_value, encoding="utf-8")
        traversal = []

        def stop_before_removal(home, **kwargs):
            traversal.append(home.name)
            return (
                {"eligible": False, "reason": "cursor_fixture"},
                kwargs["records"], kwargs["by_id"],
            )

        monkeypatch.setattr(module, "_refresh_codex_home_eligibility", stop_before_removal)
        inventory = module._complete_record_inventory(ledger)
        assert inventory is not None
        records, by_id, _children, _mtime = inventory
        module._run_codex_home_maintenance(
            homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
            records_complete=True, now=NOW, identity_probe=identity_probe,
            delete=True, process_snapshot=[], dispatch_dir=dispatch,
            cwd_snapshot=[],
            **({"cursor_path": cursor_path} if module is reaper else {}),
        )
        cursor_text = (
            cursor_path.read_text(encoding="utf-8").strip()
            if cursor_path.exists() else None
        )
        cursor = (
            json.loads(cursor_text)
            if cursor_text and cursor_text.startswith("{") else cursor_text
        )
        return tuple(traversal), cursor

    production_cursor = run_cursor_capture(
        production, legacy_cursor_path, home_ids[0] + "\n",
    )
    candidate_cursor = run_cursor_capture(
        reaper, candidate_cursor_path,
        json.dumps({"root": os.path.realpath(homes), "remaining": [home_ids[0]]}),
    )
    assert production_cursor == ((home_ids[1], home_ids[0]), home_ids[0])
    assert candidate_cursor == (
        (home_ids[0],), {"root": os.path.realpath(homes), "remaining": []},
    )


def test_low_space_partial_home_inventory_reclaims_oldest_eligible_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    floor = reaper.DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
    free_bytes = [floor - 3_000_000_000]
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=free_bytes[0]),
    )
    production_source = subprocess.run(
        ["git", "show", "23decb03:scripts/goalflight_reap_dispatch_homes.py"],
        cwd=ROOT, check=True, capture_output=True, text=True,
    ).stdout
    production = types.ModuleType("goalflight_reap_dispatch_homes_production")
    production.__file__ = str(ROOT / "scripts/goalflight_reap_dispatch_homes.py")
    monkeypatch.setitem(sys.modules, production.__name__, production)
    exec(compile(production_source, production.__file__, "exec"), production.__dict__)

    eligible_ids = [f"synthetic-eligible-{index:04d}" for index in range(100)]
    non_codex_ids = [
        f"synthetic-noncodex-{index:04d}"
        for index in range(5000 - len(eligible_ids))
    ]
    home_paths: dict[str, Path] = {}
    base_time = (NOW - dt.timedelta(days=30)).timestamp()
    oldest_time = (NOW - dt.timedelta(days=31)).timestamp()
    for home_name in [*eligible_ids, *non_codex_ids]:
        home = homes / home_name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"synthetic home")
        mtime = oldest_time if home_name == eligible_ids[0] else base_time
        _set_tree_mtime(home, mtime)
        home_paths[home_name] = home
    for index, home_name in enumerate(eligible_ids):
        activity = NOW - dt.timedelta(days=31 if index == 0 else 30)
        _record(
            ledger, home_name, ended_at=activity,
            engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home_paths[home_name]),
            codex_home_owner_dispatch_id=home_name,
        )
    for home_name in non_codex_ids:
        _record(ledger, home_name, ended_at=NOW - dt.timedelta(days=30), engine="grok")

    import goalflight_worktree_pool

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    clock = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    deadline = 50.0
    scratch_report = {
        "scratch_ledger_complete": True, "scratch_census_complete": True,
        "scratch_eligible_count": 0, "scratch_eligible_bytes": 0,
        "scratch_would_delete_count": 0, "scratch_would_delete_bytes": 0,
        "scratch_deleted_count": 0, "scratch_deleted_bytes": 0,
        "scratch_tombstones_removed_count": 0, "scratch_kept_reasons": {},
        "scratch_free_bytes": free_bytes[0],
        "scratch_free_floor_bytes": floor,
    }
    walked_home_sets: list[set[str]] = []
    for module in (production, reaper):
        snapshot_real = module._tree_snapshot
        walked_homes: set[str] = set()
        walked_home_sets.append(walked_homes)

        def slow_home_snapshot(
            path: Path, *, deadline: float | None = None,
            snapshot_real=snapshot_real, walked_homes=walked_homes, **kwargs,
        ):
            path = Path(path)
            if (
                path.parent == homes and path.name in eligible_ids
                and os.path.abspath(path) not in walked_homes
            ):
                walked_homes.add(os.path.abspath(path))
                clock[0] += 1.0
                if deadline is not None and clock[0] >= deadline:
                    raise TimeoutError("synthetic home walk reached slice")
            return snapshot_real(path, deadline=deadline, **kwargs)

        delete_real = module._delete_artifact

        def tracked_home_delete(path, kind, *, delete_real=delete_real, **kwargs):
            removed = delete_real(path, kind, **kwargs)
            if removed and kind == "home":
                free_bytes[0] = (
                    floor + module.DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES + 1
                )
            return removed

        monkeypatch.setattr(module, "_tree_snapshot", slow_home_snapshot)
        monkeypatch.setattr(module, "_delete_artifact", tracked_home_delete)
        monkeypatch.setattr(module, "_dispatch_process_snapshot", lambda _records: [])
        monkeypatch.setattr(
            module, "_sweep_identity_snapshot_probe",
            lambda _records, _probe, **_kwargs: _dead,
        )
        monkeypatch.setattr(
            module, "_run_dispatch_scratch_retention",
            lambda *_args, **_kwargs: dict(scratch_report),
        )
        monkeypatch.setattr(
            module, "_scan_dispatch_artifacts",
            lambda *args, scan_status=None, **_kwargs: (
                scan_status.update(complete=True) if scan_status is not None else None
            ) or ({}, {}),
        )
        monkeypatch.setattr(module, "_scan_legacy_scratch", lambda *_args, **_kwargs: ({}, {}))
        monkeypatch.setattr(
            module, "_legacy_scratch_process_snapshot",
            lambda paths, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            },
        )
        monkeypatch.setattr(
            module, "_final_home_process_snapshot",
            lambda paths, **_kwargs: (
                {os.path.abspath(path): (True, "") for path in paths}, "",
            ),
        )

    def run(module):
        return module._run_dispatch_retention(
            homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
            pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
            delete=True, include_housekeeping=True,
            scratch_phase=({}, dict(scratch_report)),
            phase_slices={
                "ledger_setup": deadline, "home": deadline,
                "home_inventory": 0.0,
            },
            deadline=deadline, sweep_deadline=deadline,
        )

    production_report = run(production)
    assert production_report["codex_home_maintenance"]["deleted_count"] == 0
    assert all(home_paths[name].is_dir() for name in eligible_ids)

    clock[0] = 0.0
    for walked_homes in walked_home_sets:
        walked_homes.clear()
    free_bytes[0] = floor - 3_000_000_000
    candidate_report = run(reaper)
    maintenance = candidate_report["codex_home_maintenance"]

    assert maintenance["home_count"] == 5000
    assert maintenance["deleted_count"] == 1
    assert not home_paths[eligible_ids[0]].exists()
    assert all(home_paths[name].is_dir() for name in eligible_ids[1:])
    assert all(home_paths[name].is_dir() for name in non_codex_ids)
    assert free_bytes[0] >= floor + reaper.DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES
    assert maintenance["kept_reasons"]["free_space_floor_recovered"] >= 1


def test_saturated_retention_tick_runs_every_phase_after_inventory_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "reserved-deletion-window-tail"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"delete after inventory")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    home = _home(homes, "home-inventory-slice")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    real_scan = reaper._scan_dispatch_artifacts
    real_compress = reaper._compress_dispatch_tail
    real_legacy_scan = reaper._scan_legacy_scratch
    real_scratch_retention = reaper._run_dispatch_scratch_retention
    real_tree_snapshot = reaper._tree_snapshot
    phase_events: list[tuple[str, float, float | None]] = []
    clock = [100.0]
    phase_budgets = {
        "ledger_setup": 15.0,
        "home": 300.0,
        "scratch_scan": 15.0,
        "scratch_retention": 70.0,
        "artifact_scan": 50.0,
        "candidate_selection": 55.0,
        "deletion": 50.0,
        "home_inventory": 20.0,
        "grok_archive": 10.0,
    }
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def slow_complete_scan(*args, **kwargs):
        phase_events.append(("inventory", time.monotonic(), kwargs["deadline"]))
        result = real_scan(*args, **kwargs)
        clock[0] = kwargs["deadline"] + 0.1
        return result

    def record_compress(*args, **kwargs):
        phase_events.append(("delete", time.monotonic(), None))
        result = real_compress(*args, **kwargs)
        clock[0] = 530.8
        return result

    def record_scratch_retention(*args, **kwargs):
        phase_events.append(("scratch_retention", time.monotonic(), kwargs["deadline"]))
        return real_scratch_retention(*args, **kwargs)

    def record_home_maintenance(*args, **kwargs):
        phase_events.append(("home", time.monotonic(), kwargs["deadline"]))
        assert kwargs["deadline"] is None
        clock[0] = 400.1
        return {
            "deleted_count": 0, "deleted_bytes": 0,
            "would_delete_count": 0, "would_delete_bytes": 0,
            "kept_reasons": {}, "phase_timings": {},
        }

    def record_legacy_scan(*args, **kwargs):
        phase_events.append(("candidate", time.monotonic(), kwargs["deadline"]))
        return real_legacy_scan(*args, **kwargs)

    def record_home_snapshot(path, **kwargs):
        if path == home:
            phase_events.append(("home_inventory", time.monotonic(), kwargs["deadline"]))
            assert kwargs["deadline"] is None
            result = real_tree_snapshot(path, **kwargs)
            clock[0] = 550.8
            return result
        return real_tree_snapshot(path, **kwargs)

    def record_grok_archive(**kwargs):
        phase_events.append(("grok", time.monotonic(), kwargs["deadline"]))
        clock[0] = kwargs["deadline"]
        return {"archived_count": 0, "kept_reasons": {}}

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", slow_complete_scan)
    monkeypatch.setattr(reaper, "_compress_dispatch_tail", record_compress)
    monkeypatch.setattr(reaper, "_run_dispatch_scratch_retention", record_scratch_retention)
    monkeypatch.setattr(reaper, "_run_codex_home_maintenance", record_home_maintenance)
    monkeypatch.setattr(reaper, "_scan_legacy_scratch", record_legacy_scan)
    monkeypatch.setattr(reaper, "_tree_snapshot", record_home_snapshot)
    monkeypatch.setattr(reaper, "_run_grok_orphan_archive", record_grok_archive)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=True,
        include_housekeeping=True,
        phase_slices=phase_budgets,
        deadline=clock[0] + sum(phase_budgets.values()),
        sweep_deadline=clock[0] + 900.0,
    )

    assert not tail.exists(), (report, phase_events)
    assert report["dispatch_gc"]["compressed_count"] == 1
    assert Path(str(tail) + ".gz").is_file()
    assert [event[0] for event in phase_events] == [
        "home", "scratch_retention", "inventory", "candidate", "delete",
        "home_inventory", "grok",
    ]
    assert phase_events[0] == ("home", 100.0, None)
    assert phase_events[1] == ("scratch_retention", 400.1, 470.1)
    assert phase_events[2] == ("inventory", 400.1, 450.1)
    assert phase_events[3][0] == "candidate"
    assert phase_events[3][1:] == pytest.approx((450.2, 505.2))
    assert phase_events[5] == ("home_inventory", 530.8, None)
    assert phase_events[6] == ("grok", 550.8, 560.8)
    assert phase_events[3][1] < phase_events[3][2]
    assert phase_events[6][1] < phase_events[6][2]
    assert report["phase_timings"]["candidate_selection"] >= 0


def test_legacy_scratch_scan_stops_at_its_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    legacy = tmp_path / "legacy"
    legacy.mkdir()
    (legacy / "first").mkdir()
    (legacy / "second").mkdir()
    calls = []

    def owner_match(*_args):
        calls.append(time.monotonic())
        time.sleep(0.02)
        return [], False

    monkeypatch.setattr(reaper, "_legacy_owner_matches", owner_match)
    _artifacts, reasons = reaper._scan_legacy_scratch(
        legacy, {}, {}, {}, set(), deadline=time.monotonic() + 0.005,
    )

    assert len(calls) == 1
    assert reasons["sweep_deadline"] == 1


def test_legacy_scratch_scan_reports_lazy_enumeration_error(
    tmp_path: Path, monkeypatch,
) -> None:
    legacy = tmp_path / "legacy"
    legacy.mkdir()
    real_iterdir = Path.iterdir

    def fail_enumeration(path):
        if path == legacy:
            raise PermissionError("fixture enumeration failure")
        return real_iterdir(path)

    monkeypatch.setattr(Path, "iterdir", fail_enumeration)
    artifacts, reasons = reaper._scan_legacy_scratch(
        legacy, {}, {}, {}, set(),
    )

    assert artifacts == {}
    assert reasons == {"scan_error": 1}


def test_scratch_and_tail_share_one_size_ordered_deletion_pass(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "size-ordered-scratch-and-tail"
    scratch = _scratch_dir(
        dispatch, dispatch_id, idle=dt.timedelta(days=10),
        files={"large.bin": b"x" * 32_000},
    )
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    order = []
    real_remove = reaper._remove_dispatch_scratch
    real_compress = reaper._compress_dispatch_tail

    def record_remove(*args, **kwargs):
        order.append("scratch")
        return real_remove(*args, **kwargs)

    def record_compress(*args, **kwargs):
        order.append("tail")
        return real_compress(*args, **kwargs)

    monkeypatch.setattr(reaper, "_remove_dispatch_scratch", record_remove)
    monkeypatch.setattr(reaper, "_compress_dispatch_tail", record_compress)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/System/Library/CoreServices/diagnosticd",
        table_error=errno.EPERM,
    )
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    census_diagnostics = {}
    clear = reaper._legacy_scratch_process_snapshot(
        [scratch], census_diagnostics=census_diagnostics,
        eligible_for_platform_eperm={os.path.abspath(scratch): True},
    )
    assert clear[os.path.abspath(scratch)] == (True, "")
    assert census_diagnostics["process_failures"] == {"apple_platform_eperm": 1}

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=True,
    )

    assert report["deleted_count"] == 1
    assert order == ["scratch", "tail"]
    assert not scratch.exists()
    assert Path(str(tail) + ".gz").is_file()


def test_scratch_non_apple_unattributable_eperm_keeps_all_candidates(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    paths = [
        _scratch_dir(dispatch, "apple-and-nonapple-a"),
        _scratch_dir(dispatch, "apple-and-nonapple-b"),
    ]
    for path in paths:
        _record(ledger, path.name.removesuffix(".scratch"), ended_at=NOW - dt.timedelta(days=10))
    _install_fake_darwin_process_census(
        monkeypatch, pids=(4242, 5000),
        executables={
            4242: "/System/Library/CoreServices/diagnosticd",
            5000: "/Applications/vendor-agent",
        },
        table_errors={4242: errno.EPERM, 5000: errno.EPERM},
        parent_pids={4242: 1, 5000: 1},
        environments={4242: None, 5000: None},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
    )

    result = reaper._legacy_scratch_process_snapshot(
        paths,
        eligible_for_platform_eperm={os.path.abspath(path): True for path in paths},
    )

    assert result == {
        os.path.abspath(path): (False, "lsof_unknown") for path in paths
    }


def test_complete_artifact_census_with_incomplete_ledger_deletes_nothing(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner_id = "partial-ledger-terminal-owner"
    live_id = "partial-ledger-live-owner"
    _record(ledger, owner_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{owner_id}.tail"
    tail.write_bytes(b"must be kept")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    _record(
        ledger, live_id, state="running", ended_at=None,
        stdout_path=str(tail),
    )
    scratch = _scratch_dir(dispatch, owner_id, idle=dt.timedelta(days=10))
    real_records = reaper._records_from_directory

    def omit_live_record(*args, **kwargs):
        return [
            record for record in real_records(*args, **kwargs)
            if record.get("dispatch_id") != live_id
        ]

    monkeypatch.setattr(reaper, "_records_from_directory", omit_live_record)
    scan_statuses = []
    real_scan = reaper._scan_dispatch_artifacts

    def record_scan(*args, scan_status=None, **kwargs):
        result = real_scan(*args, scan_status=scan_status, **kwargs)
        scan_statuses.append(scan_status["complete"])
        return result

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", record_scan)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=True,
    )

    assert scan_statuses == [True]
    assert tail.is_file()
    assert scratch.is_dir()
    assert report["scratch_deleted_count"] == 0
    assert not Path(str(tail) + ".gz").exists()
    assert report["deadline_skipped"] == [
        "dispatch ledger inventory was incomplete",
    ]


def test_record_added_during_inventory_blocks_parent_artifact_deletion(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner_id = "churning-ledger-terminal-owner"
    child_id = "churning-ledger-resume-child"
    _record(ledger, owner_id, ended_at=NOW - dt.timedelta(days=10))
    scratch = _scratch_dir(dispatch, owner_id, idle=dt.timedelta(days=10))
    tail = dispatch / f"{owner_id}.tail"
    tail.write_bytes(b"referenced by a child added during inventory")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    real_diagnose = reaper._diagnose_unloaded_live_rows
    child_added = False

    def add_resume_child(*args, **kwargs):
        nonlocal child_added
        result = real_diagnose(*args, **kwargs)
        if not child_added:
            _record(
                ledger, child_id, state="running", parent_dispatch_id=owner_id,
                stdout_path=str(tail),
            )
            child_added = True
        return result

    monkeypatch.setattr(reaper, "_diagnose_unloaded_live_rows", add_resume_child)

    def probe(record, **_kwargs):
        return (True, "live") if record["dispatch_id"] == child_id else _dead(record)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=probe,
        delete=True, dispatch_gc_apply=True,
    )

    assert child_added
    assert report["deadline_skipped"] == []
    assert scratch.is_dir()
    assert tail.is_file()
    assert not Path(str(tail) + ".gz").exists()
    assert report["scratch_deleted_count"] == 0
    assert report["dispatch_gc"]["classes"]["skipped_live"]["count"] == 1


def test_incomplete_scratch_census_deletes_verified_scratch_only(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    owner_id = "incomplete-scratch-census-owner"
    _record(ledger, owner_id, ended_at=NOW - dt.timedelta(days=10))
    _record(
        ledger, "bad-project-root", ended_at=NOW - dt.timedelta(days=10),
        project_root=str(tmp_path / "removed-project"),
    )
    scratch = _scratch_dir(dispatch, owner_id, idle=dt.timedelta(days=10))
    tail = dispatch / f"{owner_id}.tail"
    tail.write_bytes(b"retained until a complete census")
    os.utime(tail, ((NOW - dt.timedelta(days=10)).timestamp(),) * 2)
    real_scratch_scan = reaper._scan_dispatch_scratch_artifacts

    def incomplete_scratch_scan(*args, **kwargs):
        artifacts, _complete = real_scratch_scan(*args, **kwargs)
        return artifacts, False

    monkeypatch.setattr(
        reaper, "_scan_dispatch_scratch_artifacts", incomplete_scratch_scan,
    )
    dry_report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False,
    )
    apply_report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=True,
    )

    assert dry_report["dispatch_gc"]["classes"]["would_remove"]["count"] == 1
    assert apply_report["deadline_skipped"] == [
        "dispatch scratch census was incomplete",
    ]
    assert not scratch.exists(), (
        apply_report["scratch_kept_reasons"], apply_report["kept_reasons"],
        apply_report["deletion_stop_reason"], apply_report["dispatch_gc"]["classes"],
    )
    assert tail.is_file()
    assert not Path(str(tail) + ".gz").exists()
    assert apply_report["deleted_count"] == dry_report["dispatch_gc"][
        "classes"
    ]["would_remove"]["count"]
    assert apply_report["deleted_count"] == 1


def test_slow_home_inventory_does_not_consume_artifact_census_slice(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "slow-home-inventory")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        ended_at=NOW - dt.timedelta(days=60),
    )
    real_snapshot = reaper._tree_snapshot
    scan_deadlines = []
    scan_statuses = []
    real_scan = reaper._scan_dispatch_artifacts

    def record_scan(*args, **kwargs):
        scan_deadlines.append(kwargs["deadline"])
        result = real_scan(*args, **kwargs)
        scan_statuses.append(kwargs["scan_status"]["complete"])
        return result

    def slow_home_snapshot(path, **kwargs):
        time.sleep(0.08)
        return real_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", record_scan)
    monkeypatch.setattr(reaper, "_tree_snapshot", slow_home_snapshot)
    started = time.monotonic()
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, include_housekeeping=True,
        deadline=started + 1.0,
    )

    assert scan_deadlines and scan_deadlines[0] > started
    assert scan_statuses == [True]
    assert report["phase_timings"]["artifact_scan"] < 0.08


def test_expired_sweep_deadline_does_not_skip_home_inventory(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    _home(homes, "zero-budget-home")
    monkeypatch.setattr(
        reaper, "_run_grok_orphan_archive",
        lambda **_kwargs: pytest.fail("Grok archive loading must be skipped"),
    )
    tree_calls = []
    real_tree_snapshot = reaper._tree_snapshot

    def record_tree_snapshot(path, **kwargs):
        tree_calls.append(path)
        assert kwargs["deadline"] is None
        return real_tree_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", record_tree_snapshot)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, include_housekeeping=True,
        deadline=time.monotonic() - 1.0,
    )

    assert tree_calls and all(path == homes / "zero-budget-home" for path in tree_calls)
    assert "skipped_reason" not in report["codex_home_maintenance"]


def test_codex_home_reclaims_terminal_lineage_past_retention_window(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    child_id = "terminal-lineage-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8), engine="codex",
        codex_session_id=SESSION_A,
        codex_home_owner_dispatch_id=home.name,
    )
    sessions = home / "sessions"
    sessions.mkdir()
    rollout = sessions / "rollout-terminal.jsonl"
    rollout.write_text("resume data", encoding="utf-8")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists(), report["kept_reasons"]
    assert report["would_delete_count"] == 1
    assert report["deleted_count"] == 1
    assert report["deleted_bytes"] > 0


def test_codex_home_cleanup_hold_by_id_keeps_home_and_absence_allows_delete(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{home.name}\n", encoding="utf-8")

    held_report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert held_report["deleted_count"] == 0
    assert held_report["kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert unheld_report["deleted_count"] == 1


def test_codex_home_cleanup_hold_matches_final_component_through_symlinked_parent(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    symlinked_parent = tmp_path / "symlinked-homes"
    symlinked_parent.symlink_to(homes, target_is_directory=True)
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{symlinked_parent / home.name}\n", encoding="utf-8")

    held_report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert held_report["deleted_count"] == 0
    assert held_report["kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert unheld_report["deleted_count"] == 1


def test_codex_home_cleanup_hold_on_resume_chain_member_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    child_id = "codex-maintenance-resume-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8), engine="codex",
        codex_session_id=SESSION_A,
        codex_home_owner_dispatch_id=home.name,
    )
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{child_id}\n", encoding="utf-8")

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["held"] == 1


@pytest.mark.parametrize("contents", [b"codex-maintenance\n", b"\xff\xfe\n"], ids=["mode-000", "invalid-utf8"])
def test_codex_home_cleanup_holds_unreadable_keeps_home(
    tmp_path: Path, monkeypatch, contents: bytes,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_bytes(contents)
    if contents == b"codex-maintenance\n":
        holds.chmod(0o000)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["holds_unreadable"] == 1


def test_codex_home_missing_cleanup_holds_file_changes_nothing(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    assert not (homes.parent / "cleanup-holds.txt").exists()

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert "holds_unreadable" not in report["kept_reasons"]


def test_codex_home_cleanup_hold_comments_blanks_and_scratch_entries_hold_nothing(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(
        f"# {home.name}\n\n{home.name}.scratch\n",
        encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert "held" not in report["kept_reasons"]


def test_dispatch_cleanup_hold_keeps_24_hour_scratch_then_unheld_sweep_removes_it(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "held-24-hour-scratch"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=2))
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert scratch.is_dir()
    assert held_report["scratch_kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert not scratch.exists()
    assert unheld_report["deleted_count"] == 1


@pytest.mark.parametrize(
    ("free_bytes", "idle", "expected_low_space", "expected_floor"),
    [
        (
            reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES + 1,
            dt.timedelta(hours=7), False, 6 * 3600,
        ),
        (
            reaper.DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES - 1,
            dt.timedelta(hours=2), True, 3600,
        ),
    ],
    ids=["six-hour-floor", "one-hour-low-space-floor"],
)
def test_dispatch_cleanup_hold_applies_at_both_scratch_idle_floors(
    tmp_path: Path, monkeypatch, free_bytes: int, idle: dt.timedelta,
    expected_low_space: bool, expected_floor: int,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "held-idle-floor-scratch"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=idle)
    monkeypatch.setattr(
        reaper.shutil, "disk_usage",
        lambda _path: SimpleNamespace(free=free_bytes),
    )
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=0,
    )

    assert scratch.is_dir()
    assert held_report["scratch_low_space"] is expected_low_space
    assert held_report["scratch_minimum_idle_seconds"] == expected_floor
    assert held_report["scratch_kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=0,
    )

    assert not scratch.exists()
    assert unheld_report["deleted_count"] == 1


@pytest.mark.parametrize("hold_spelling", ["name", "trailing-path"], ids=["scratch-name", "scratch-path-trailing-slash"])
def test_dispatch_cleanup_hold_matches_scratch_name_or_path_with_trailing_slash(
    tmp_path: Path, monkeypatch, hold_spelling: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "held-scratch-spelling"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(hours=7))
    hold_entry = scratch.name if hold_spelling == "name" else f"{scratch}/"
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{hold_entry}\n", encoding="utf-8")

    held_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=0,
    )

    assert scratch.is_dir()
    assert held_report["scratch_kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=0,
    )

    assert not scratch.exists()
    assert unheld_report["deleted_count"] == 1


def test_dispatch_cleanup_hold_on_chain_member_keeps_parent_scratch(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "held-chain-parent"
    child_id = "held-chain-child"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    _record(
        ledger, child_id, parent_dispatch_id=dispatch_id,
        ended_at=NOW - dt.timedelta(days=2),
    )
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=2))
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{child_id}\n", encoding="utf-8")

    held_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert scratch.is_dir()
    assert held_report["scratch_kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert not scratch.exists()
    assert unheld_report["deleted_count"] == 1


def test_dispatch_cleanup_hold_keeps_tombstoned_scratch_until_unheld(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "held-tombstone"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    tombstone = _scratch_tombstone(
        dispatch, dispatch_id, created_at=NOW - dt.timedelta(minutes=11),
    )
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert tombstone.is_dir()
    assert held_report["scratch_kept_reasons"]["held"] >= 1

    holds.unlink()
    unheld_report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert not tombstone.exists()
    assert unheld_report["scratch_tombstones_removed_count"] == 1


def test_dispatch_cleanup_hold_added_after_scratch_eligibility_blocks_staging(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "late-held-scratch"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=2))
    holds = homes.parent / "cleanup-holds.txt"
    real_open_parent = reaper._open_dispatch_parent
    opens = 0

    def add_hold_at_staging(path: Path, dispatch_root: Path):
        nonlocal opens
        if path == scratch:
            opens += 1
            if opens == 2:
                holds.write_text(f"{dispatch_id}\n", encoding="utf-8")
        return real_open_parent(path, dispatch_root)

    monkeypatch.setattr(reaper, "_open_dispatch_parent", add_hold_at_staging)

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert opens >= 2
    assert scratch.is_dir()
    assert not list(dispatch.glob(".scratch-staging-*"))
    assert report["scratch_kept_reasons"]["held"] == 1


def test_dispatch_cleanup_hold_added_after_scratch_promotion_restores_original_name(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "late-held-after-promotion"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=3))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=2))
    holds = homes.parent / "cleanup-holds.txt"
    real_rename = os.rename
    promotions = []

    def add_hold_after_tombstone_rename(src, dst, *args, **kwargs):
        real_rename(src, dst, *args, **kwargs)
        if ".reaping-" in Path(dst).name:
            promotions.append((src, dst))
            holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    monkeypatch.setattr(reaper.os, "rename", add_hold_after_tombstone_rename)

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1,
    )

    assert promotions
    assert scratch.is_dir()
    assert not list(dispatch.glob(".scratch-staging-*"))
    assert not [path for path in dispatch.iterdir() if ".reaping-" in path.name]
    assert report["scratch_kept_reasons"]["held"] == 1


def test_dispatch_cleanup_hold_keeps_tail_from_compression_then_unheld_compresses(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "held-tail"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail output")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(tail, (old, old))
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, tail_days=0,
    )

    assert tail.is_file()
    assert not Path(f"{tail}.gz").exists()
    assert held_report["kept_reasons"]["held"] >= 1

    holds.unlink()
    unheld_report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, tail_days=0,
    )

    archive = Path(f"{tail}.gz")
    assert not tail.exists()
    assert gzip.decompress(archive.read_bytes()) == b"tail output"
    assert unheld_report["dispatch_gc"]["compressed_count"] == 1


def test_dispatch_cleanup_hold_added_after_tail_eligibility_blocks_unlink(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "late-held-tail"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail output")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(tail, (old, old))
    holds = homes.parent / "cleanup-holds.txt"

    def hold_before_unlink(
        path, _dispatch_dir, *, before_compress=None, before_unlink,
        before_delete=None,
    ):
        if before_compress is not None:
            before_compress()
        before_unlink()
        holds.write_text(f"{dispatch_id}\n", encoding="utf-8")
        if before_delete is not None:
            before_delete()
        path.unlink()
        return 0

    monkeypatch.setattr(reaper, "_compress_dispatch_tail", hold_before_unlink)
    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, tail_days=0,
    )

    assert tail.is_file()
    assert report["kept_reasons"]["held"] == 1


def test_dispatch_cleanup_hold_added_before_regular_artifact_unlink_keeps_file(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "late-held-prompt"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    prompt = dispatch / f"{dispatch_id}.prompt"
    prompt.write_bytes(b"prompt output")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(prompt, (old, old))
    holds = homes.parent / "cleanup-holds.txt"
    real_delete_artifact = reaper._delete_artifact
    hold_installed = False

    def add_hold_before_regular_unlink(path, kind, **kwargs):
        nonlocal hold_installed
        if path == prompt:
            holds.write_text(f"{dispatch_id}\n", encoding="utf-8")
            hold_installed = True
        return real_delete_artifact(path, kind, **kwargs)

    monkeypatch.setattr(reaper, "_delete_artifact", add_hold_before_regular_unlink)

    report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert hold_installed
    assert prompt.is_file()
    assert report["kept_reasons"]["held"] == 1


def test_dispatch_cleanup_unreadable_holds_keep_scratch_tail_and_dispatch_file(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "unreadable-hold-everything"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    scratch = _scratch_dir(dispatch, dispatch_id, idle=dt.timedelta(days=2))
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail output")
    prompt = dispatch / f"{dispatch_id}.prompt"
    prompt.write_bytes(b"prompt output")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    for path in (tail, prompt):
        os.utime(path, (old, old))
    (homes.parent / "cleanup-holds.txt").write_bytes(b"\xff\xfe\n")

    report = _run(
        homes, ledger, dispatch, pidfiles, delete=True,
        dispatch_gc_apply=True, scratch_days=1, tail_days=0,
    )

    assert scratch.is_dir()
    assert tail.is_file()
    assert prompt.is_file()
    assert not Path(f"{tail}.gz").exists()
    assert report["scratch_kept_reasons"]["holds_unreadable"] == 1
    assert report["kept_reasons"]["holds_unreadable"] >= 2


def test_dispatch_cleanup_hold_keeps_dispatch_directory_artifact_then_unheld_removes_it(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "held-dispatch-directory-artifact"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    prompt = dispatch / f"{dispatch_id}.prompt"
    prompt.write_bytes(b"prompt output")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    os.utime(prompt, (old, old))
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert prompt.is_file()
    assert held_report["kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(homes, ledger, dispatch, pidfiles, delete=True)

    assert not prompt.exists()
    assert unheld_report["deleted_count"] == 1


def test_dispatch_cleanup_hold_marks_legacy_scratch_while_route_is_report_only(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "legacy-held-owner"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=10))
    legacy = reaper._legacy_claude_scratch_dir() / f"task-{dispatch_id}"
    legacy.mkdir()
    (legacy / "marker").write_bytes(b"legacy scratch")
    holds = homes.parent / "cleanup-holds.txt"
    holds.write_text(f"{dispatch_id}\n", encoding="utf-8")

    held_report = _run(homes, ledger, _dispatch, pidfiles, delete=True)

    assert legacy.is_dir()
    assert held_report["legacy_eligible_count"] == 0
    assert held_report["legacy_kept_reasons"]["held"] == 1

    holds.unlink()
    unheld_report = _run(homes, ledger, _dispatch, pidfiles, delete=True)

    assert legacy.is_dir()
    assert unheld_report["legacy_would_delete_count"] == 1
    assert unheld_report["legacy_deleted_count"] == 0


def test_codex_home_cleanup_hold_added_before_final_refresh_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    holds = homes.parent / "cleanup-holds.txt"
    real_refresh = reaper._refresh_codex_home_eligibility
    refresh_calls = []

    def add_hold_before_refresh(*args, **kwargs):
        refresh_calls.append(True)
        assert not holds.exists()
        holds.write_text(f"{home.name}\n", encoding="utf-8")
        return real_refresh(*args, **kwargs)

    monkeypatch.setattr(
        reaper, "_refresh_codex_home_eligibility", add_hold_before_refresh,
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert refresh_calls
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["held"] == 1


def test_codex_home_cleanup_hold_added_during_directory_final_census_restores_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    child_id = "codex-maintenance-directory-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8), engine="codex",
        codex_session_id=SESSION_A,
        codex_home_owner_dispatch_id=home.name,
    )
    holds = homes.parent / "cleanup-holds.txt"
    real_refresh = reaper._refresh_codex_home_eligibility
    refresh_complete = False
    census_paths = []
    tombstone_paths = []
    real_write_tombstone = reaper._write_codex_home_tombstone

    def track_refresh(*args, **kwargs):
        nonlocal refresh_complete
        result = real_refresh(*args, **kwargs)
        refresh_complete = True
        return result

    def add_hold_during_census(paths, **_kwargs):
        assert refresh_complete
        census_paths.extend(Path(path) for path in paths)
        assert any(path.name.startswith(f".reaping-{home.name}-") for path in census_paths)
        holds.write_text(f"{home.name}\n", encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    def track_tombstone(*args, **kwargs):
        result = real_write_tombstone(*args, **kwargs)
        tombstone_paths.append(result[0])
        return result

    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(reaper, "_refresh_codex_home_eligibility", track_refresh)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", add_hold_during_census)
    monkeypatch.setattr(reaper, "_write_codex_home_tombstone", track_tombstone)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert refresh_complete
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["held"] == 1
    assert any(path.name.startswith(f".reaping-{home.name}-") for path in census_paths)
    assert tombstone_paths
    assert all(not path.exists() for path in tombstone_paths)
    assert not list(homes.glob(f".reaping-{home.name}-*"))


def test_codex_home_cleanup_hold_added_during_symlink_final_census_restores_link(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    target = homes.parent / "codex-maintenance-link-target"
    home.rename(target)
    home.symlink_to(target, target_is_directory=True)
    _set_tree_mtime(target, (NOW - dt.timedelta(days=8)).timestamp())
    child_id = "codex-maintenance-symlink-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8), engine="codex",
        codex_session_id=SESSION_A,
        codex_home_owner_dispatch_id=home.name,
    )
    holds = homes.parent / "cleanup-holds.txt"
    real_refresh = reaper._refresh_codex_home_eligibility
    refresh_complete = False
    census_paths = []
    tombstone_paths = []
    real_write_tombstone = reaper._write_codex_home_tombstone

    def track_refresh(*args, **kwargs):
        nonlocal refresh_complete
        result = real_refresh(*args, **kwargs)
        refresh_complete = True
        return result

    def add_hold_during_census(paths, **_kwargs):
        assert refresh_complete
        census_paths.extend(Path(path) for path in paths)
        assert any(path.name.startswith(f".reaping-{home.name}-") for path in census_paths)
        holds.write_text(f"{home.name}\n", encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    def track_tombstone(*args, **kwargs):
        result = real_write_tombstone(*args, **kwargs)
        tombstone_paths.append(result[0])
        return result

    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(reaper, "_refresh_codex_home_eligibility", track_refresh)
    monkeypatch.setattr(reaper, "_final_home_process_snapshot", add_hold_during_census)
    monkeypatch.setattr(reaper, "_write_codex_home_tombstone", track_tombstone)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert refresh_complete
    assert home.is_symlink()
    assert home.resolve() == target
    assert (target / "state.sqlite").read_bytes() == b"database"
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["held"] == 1
    assert any(path.name.startswith(f".reaping-{home.name}-") for path in census_paths)
    assert tombstone_paths
    assert all(not path.exists() for path in tombstone_paths)
    assert not list(homes.glob(f".reaping-{home.name}-*"))


@pytest.mark.parametrize(
    "path_spelling",
    [
        lambda home: f"/System/Volumes/Data{home}",
        lambda home: f"/unrelated/parent/{home.name}/",
    ],
    ids=["data-volume-path", "trailing-slash"],
)
def test_codex_home_cleanup_hold_matches_path_last_component(
    tmp_path: Path, monkeypatch, path_spelling,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    (homes.parent / "cleanup-holds.txt").write_text(
        f"{path_spelling(home)}\n", encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["held"] == 1


def test_codex_home_cleanup_hold_with_embedded_nul_does_not_hold_other_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    (homes.parent / "cleanup-holds.txt").write_text(
        f"/other/path\0{home.name}\n", encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert "held" not in report["kept_reasons"]


def test_codex_home_cleanup_hold_for_unrelated_absolute_path_holds_nothing(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    (homes.parent / "cleanup-holds.txt").write_text(
        "/unrelated/path/different-home\n", encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert "held" not in report["kept_reasons"]


@pytest.mark.parametrize("state", [
    "blocked", "quota_exhausted", "worker_dead",
    "blocked_task_breadcrumb", "blocked_capacity", "released",
    "transient_throttle", "limit_unknown", "rate_limited",
])
# Straddle the retention window: one hour inside, exactly at it, one hour past.
@pytest.mark.parametrize("offset_hours", [-1, 0, 1])
@pytest.mark.parametrize("liveness", ["dead", "alive", "unknown"])
def test_codex_home_terminal_vocabulary_requires_age_and_dead_worker(
    tmp_path: Path, monkeypatch, state, offset_hours, liveness,
) -> None:
    window_hours = reaper.CODEX_HOME_RETENTION_WINDOW / dt.timedelta(hours=1)
    age_hours = window_hours + offset_hours
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    import goalflight_worktree_pool
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kw: [])
    # A terminal resume child used to classify even a complete owner as live.
    _record(
        ledger, "terminal-child", parent_dispatch_id=home.name, state=state,
        ended_at=NOW - dt.timedelta(hours=age_hours), engine="codex",
        codex_home_owner_dispatch_id=home.name, codex_session_id=SESSION_A,
    )
    outcomes = {
        "dead": (False, "dead"), "alive": (True, "alive"),
        "unknown": (False, "liveness_indeterminate"),
    }
    report = _run_codex_maintenance(
        homes, ledger, probe=lambda _row: outcomes[liveness], delete=True,
    )
    reclaimable = age_hours >= window_hours and liveness == "dead"
    assert report["deleted_count"] == int(reclaimable), report["kept_reasons"]
    assert home.exists() is not reclaimable


def test_codex_home_global_lsof_snapshot_matches_prefix_and_fails_closed(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    candidates = [_home(homes, name) for name in ("closed", "held", "held-sibling")]
    for home in candidates:
        _record(
            ledger, home.name, engine="codex", codex_home=str(home),
            codex_session_id=SESSION_A,
        )
    clock = [100.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kw: None)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kw: [])
    calls = []
    fail = [False]

    def lsof(args, **kwargs):
        assert args[0] == "lsof"
        calls.append(args)
        clock[0] += 1
        return SimpleNamespace(
            returncode=1 if fail[0] else 0, stderr="",
            stdout=f"p123\0cworker\0\nf3\0tREG\0n{candidates[1]}/state.sqlite\0\n",
        )

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", lsof)
    report = _run_codex_maintenance(homes, ledger)
    assert len(calls) == 1, report["kept_reasons"]
    assert report["would_delete_count"] == 2
    assert report["kept_reasons"] == {"open_file": 1}
    fail[0] = True
    report = _run_codex_maintenance(homes, ledger)
    assert len(calls) == 2
    assert report["would_delete_count"] == 0
    assert report["kept_reasons"] == {"lsof_error": 3}


@pytest.mark.parametrize("reference", [
    "parent_dispatch_id", "requeued_from", "request", "argv", "owner_argv",
])
@pytest.mark.parametrize("suffix", [".json", ".json.claimed-123"])
def test_pending_resume_keeps_old_home_until_queue_entry_is_gone(
    tmp_path: Path, monkeypatch, reference, suffix,
) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    queue = goalflight_dispatch_paths.dispatch_queue_dir()
    queue.mkdir()
    entry = {"dispatch_id": "queued-child", "state": "queued", "not_before": "2099-01-01T00:00:00Z"}
    if reference == "request":
        entry["request"] = {"parent_dispatch_id": home.name}
    elif reference in {"argv", "owner_argv"}:
        option = "--parent-dispatch-id" if reference == "argv" else "--codex-home-owner-dispatch-id"
        entry["dispatch_argv"] = [option, home.name, "--", "worker"]
    else:
        entry[reference] = home.name
    path = queue / ("queued-child" + suffix)
    path.write_text(json.dumps(entry), encoding="utf-8")

    # The fixture clock is eight days after the parent finished, with no child ledger row.
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert report["deleted_count"] == 0
    assert report["kept_reasons"] == {"pending_resume": 1}
    assert home.is_dir()

    path.unlink()
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert report["deleted_count"] == 1, report["kept_reasons"]
    assert not home.exists()


@pytest.mark.parametrize("failure", ["listing", "read", "malformed"])
def test_unreadable_resume_queue_keeps_all_homes(tmp_path: Path, monkeypatch, failure) -> None:
    homes, ledger, home, _owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    second = _home(homes, "other-old-home")
    _record(ledger, second.name, engine="codex", codex_home=str(second), codex_session_id=SESSION_B)
    queue = goalflight_dispatch_paths.dispatch_queue_dir()
    queue.mkdir()
    path = queue / "unreadable.json"
    path.write_text("{", encoding="utf-8")
    if failure == "listing":
        original = goalflight_dispatch._queue_dir_listing

        def listing(candidate):
            if candidate == queue:
                raise PermissionError("queue unreadable")
            return original(candidate)

        monkeypatch.setattr(goalflight_dispatch, "_queue_dir_listing", listing)
    elif failure == "read":
        original = Path.read_text

        def read(candidate, *args, **kwargs):
            if candidate == path:
                raise PermissionError("envelope unreadable")
            return original(candidate, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read)
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert report["deleted_count"] == 0
    assert report["kept_reasons"] == {"resume_queue_unreadable": 2}
    assert home.is_dir() and second.is_dir()


def test_home_final_removal_rechecks_pending_resume_queue(tmp_path: Path, monkeypatch) -> None:
    homes, ledger, home, owner = _codex_maintenance_fixture(tmp_path, monkeypatch)
    info = (ledger / f"{home.name}.json").stat()
    item = {
        "ledger_dir": ledger, "ledger_names": {f"{home.name}.json"},
        "ledger_signatures": {f"{home.name}.json": (
            info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
        )},
        "dispatch_id": home.name, "chain_ids": {home.name}, "records": [owner],
    }
    assert reaper._codex_home_final_removal_reason(item, deadline=None) == ""
    queue = goalflight_dispatch_paths.dispatch_queue_dir()
    queue.mkdir()
    path = queue / "late-child.json"
    path.write_text(json.dumps({"parent_dispatch_id": home.name}), encoding="utf-8")
    assert reaper._codex_home_final_removal_reason(item, deadline=None) == "pending_resume"
    path.write_text("{", encoding="utf-8")
    assert reaper._codex_home_final_removal_reason(item, deadline=None) == "resume_queue_unreadable"


def test_codex_home_reclaims_archived_owner_with_live_terminal_child(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, owner = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    archive_month = goalflight_ledger.runs_archive_dir() / "2026-10"
    archive_month.mkdir(parents=True)
    owner_file = ledger / (
        f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json"
    )
    owner_file.replace(archive_month / owner_file.name)
    child_id = "archived-owner-terminal-child"
    _record(
        ledger, child_id, parent_dispatch_id=home.name, state="complete",
        ended_at=NOW - dt.timedelta(days=8), engine="codex",
        codex_session_id=SESSION_A,
        codex_home_owner_dispatch_id=home.name,
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert report["would_delete_count"] == 1


def test_codex_home_retention_uses_latest_terminal_activity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    record["ended_at"] = (NOW - dt.timedelta(hours=5)).isoformat().replace("+00:00", "Z")
    ledger_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json"
    ledger_path.write_text(json.dumps(record), encoding="utf-8")

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["recently_modified"] == 1


def test_codex_home_does_not_treat_reused_pid_as_live(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    pid = record["worker_pid"]
    record["worker_identity"] = {"pid": pid, "start_token": "old-generation"}
    ledger_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json"
    ledger_path.write_text(json.dumps(record), encoding="utf-8")

    def reused_pid_probe(row):
        return reaper.goalflight_ledger.identity_matches(
            row,
            current_identity={"pid": pid, "start_token": "new-generation"},
        )

    assert reused_pid_probe(record) == (False, "pid_reused_start_token")
    report = _run_codex_maintenance(
        homes, ledger, probe=reused_pid_probe, delete=True,
    )

    assert not home.exists()
    assert report["deleted_count"] == 1


@pytest.mark.parametrize(
    "reference", ["codex_home", "codex_home_owner_dispatch_id"],
)
def test_codex_home_maintenance_keeps_home_used_by_each_live_reference(
    tmp_path: Path, monkeypatch, reference: str,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    fields = {reference: str(home) if reference == "codex_home" else home.name}
    _record(ledger, f"live-child-{reference}", state="running", engine="codex", **fields)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["used_by_non_terminal_record"] == 1


def test_codex_home_maintenance_fails_closed_when_open_files_are_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    calls = []

    def unknown_open_state(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        return {os.path.abspath(path): (False, "lsof_error") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", unknown_open_state)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert calls == [[home]]
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["lsof_error"] == 1


def test_codex_home_maintenance_keeps_home_with_open_file(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (False, "lsof_hit") for path in paths},
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["open_file"] == 1


def test_codex_home_uses_fresh_open_file_census_before_removal(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    calls = []

    def clear_open_state(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", clear_open_state)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert len(calls) == 2
    assert calls[0] == [home]
    assert not home.exists()
    assert len(calls[1]) == 2
    assert calls[1][0].name.startswith(".reaping-")
    assert calls[1][1] == home
    assert not home.exists()
    assert report["deleted_count"] == 1


def test_codex_home_writer_during_quarantine_census_is_seen_by_freshness_check(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    calls = 0

    def write_during_quarantine_census(paths, *, deadline=None, **_kwargs):
        nonlocal calls
        calls += 1
        if len(paths) == 2 and Path(paths[0]).name.startswith(f".reaping-{home.name}-") and calls == 2:
            (Path(paths[0]) / "late-session-write").write_bytes(b"writer completed during census")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", write_during_quarantine_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert calls == 2
    assert home.is_dir()
    assert (home / "late-session-write").is_file()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["changed_before_delete"] == 1


def test_codex_home_refresh_reuses_stable_ledger_inventory(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, first_home, _record_row = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    second_home = homes / "codex-maintenance-second"
    second_home.mkdir(mode=0o700)
    (second_home / "state.sqlite").write_bytes(b"second database")
    _set_tree_mtime(second_home, (NOW - dt.timedelta(days=10)).timestamp())
    _set_home_creation_age(
        monkeypatch, second_home, (NOW - dt.timedelta(days=10)).timestamp(),
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    real_read = reaper._records_from_directory
    read_calls = 0

    def count_reads(*args, **kwargs):
        nonlocal read_calls
        read_calls += 1
        return real_read(*args, **kwargs)

    monkeypatch.setattr(reaper, "_records_from_directory", count_reads)
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, records=records, by_id=by_id,
        records_complete=True, now=NOW, identity_probe=_dead, delete=True,
    )

    assert report["deleted_count"] == 2, report
    assert not first_home.exists() and not second_home.exists()
    # One refresh inventory plus one immediate pre-removal ledger read per home.
    assert read_calls == 3


def test_recorded_home_resume_lock_stays_held_through_quarantine_removal(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    lock_path, required = goalflight_dispatch._resume_lock_path_info(record, home.name)
    assert required and lock_path is not None
    original_delete = reaper._delete_artifact
    lock_observed = False

    def check_lock_then_delete(path, kind, **kwargs):
        nonlocal lock_observed
        if path.name.startswith(".reaping-"):
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                lock_observed = True
            finally:
                os.close(fd)
        return original_delete(path, kind, **kwargs)

    monkeypatch.setattr(reaper, "_delete_artifact", check_lock_then_delete)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert lock_observed
    assert not home.exists()
    assert report["deleted_count"] == 1


def test_codex_home_completes_censuses_for_each_deleted_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    batch_homes = [_home(homes, f"batch-delete-{index}") for index in range(4)]
    for home in batch_homes:
        _record(
            ledger, home.name, engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home.name,
        )
        _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())

    census_calls = []

    def clear_batch(paths, *, deadline=None, **_kwargs):
        census_calls.append(tuple(paths))
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", clear_batch)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert report["deleted_count"] == len(batch_homes)
    assert all(not home.exists() for home in batch_homes)
    classifications = [
        paths for paths in census_calls
        if len(paths) == 1 and paths[0] in batch_homes
    ]
    quarantines = [
        paths for paths in census_calls
        if any(path.name.startswith(".reaping-") for path in paths)
    ]
    assert len(classifications) == len(batch_homes)
    assert {paths[0] for paths in classifications} == set(batch_homes)
    assert len(quarantines) == len(batch_homes)
    assert all(len(paths) == 2 for paths in quarantines)
    assert report["final_census_calls"] == len(batch_homes)
    assert report["final_census_homes"] == len(batch_homes)


def test_recorded_home_refreshes_new_resumable_row_before_quarantine(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    census_calls = []

    def publish_during_targeted_census(paths, *, deadline=None, **_kwargs):
        census_calls.append(list(paths))
        if not census_calls[0] or paths == [home]:
            _record(ledger, "late-home-resume", state="running", codex_home=str(home))
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", publish_during_targeted_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert len(census_calls) == 1
    assert census_calls[0] == [home]
    assert home.is_dir()
    assert (home / "state.sqlite").is_file()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["used_by_non_terminal_record"] == 1


def test_codex_home_uses_shared_quarantine_census_after_classification(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    clock = [0.0]
    census_calls = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def slow_census(paths, *, deadline=None, **_kwargs):
        census_calls.append(list(paths))
        if len(census_calls) == 1:
            clock[0] += reaper._DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS + 1
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", slow_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert not home.exists()
    assert report["deleted_count"] == 1
    assert len(census_calls) == 2


def test_codex_home_maintenance_keeps_recent_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    recent = (NOW - dt.timedelta(hours=1)).timestamp()
    _set_tree_mtime(home, recent)
    record["ended_at"] = (NOW - dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    (ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json").write_text(
        json.dumps(record), encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["recently_modified"] == 1


def test_codex_home_maintenance_skips_busy_resume_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_lock_users", lambda *_args, **_kwargs: None)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["resume_lock_busy"] == 1


def test_codex_home_maintenance_skips_unresolvable_required_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(
        goalflight_dispatch, "_resume_lock_path_info", lambda *_args: (None, True),
    )
    monkeypatch.setattr(reaper, "_lock_users", lambda *_args, **_kwargs: ([], set()))

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert report["kept_reasons"]["resume_lock_unresolved"] == 1


def test_codex_home_maintenance_never_follows_a_symlinked_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _home, owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    owner_record["ended_at"] = (
        NOW - dt.timedelta(hours=1)
    ).isoformat().replace("+00:00", "Z")
    (ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(owner_record['dispatch_id'])}.json").write_text(
        json.dumps(owner_record), encoding="utf-8",
    )
    target = tmp_path / "outside-home"
    target.mkdir(mode=0o700)
    protected = target / "state.sqlite"
    protected.write_bytes(b"outside")
    link = homes / "symlink-home"
    link.symlink_to(target, target_is_directory=True)
    _record(ledger, link.name, engine="codex", codex_session_id=SESSION_B)
    monkeypatch.setattr(
        reaper, "_tree_snapshot",
        lambda _path, **_kwargs: {
            "entries": set(), "fingerprints": {}, "newest_mtime": (NOW - dt.timedelta(hours=3)).timestamp(),
            "allocated_bytes": 1, "has_symlink": False,
        },
    )
    monkeypatch.setattr(reaper.shutil, "rmtree", lambda path: Path(path).unlink())
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert link.is_symlink()
    assert protected.read_bytes() == b"outside"
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["not_a_real_directory"] == 1


def test_codex_home_maintenance_unlinks_owned_symlink_without_deleting_target(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    target = homes.parent / "owned-home-target"
    target.mkdir(mode=0o700)
    data = target / "state.sqlite"
    data.write_bytes(b"owned")
    link = homes / "owned-symlink-home"
    link.symlink_to(target, target_is_directory=True)
    _record(
        ledger, link.name, engine="codex", codex_session_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        codex_home=str(link),
    )
    second_link = homes / "second-owned-symlink-home"
    second_target = homes.parent / "second-owned-home-target"
    second_target.mkdir(mode=0o700)
    (second_target / "state.sqlite").write_bytes(b"also owned")
    second_link.symlink_to(second_target, target_is_directory=True)
    _record(
        ledger, second_link.name, engine="codex",
        codex_session_id="bbbbbbbb-cccc-dddd-eeee-ffffffffffff",
        codex_home=str(second_link),
    )
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(target, old)
    _set_tree_mtime(second_target, old)

    cwd_calls = []
    import goalflight_worktree_pool
    real_cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot

    def track_cwd_snapshot(**kwargs):
        cwd_calls.append(1)
        return real_cwd_snapshot(**kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", track_cwd_snapshot)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert report["deleted_count"] == 3
    assert not link.is_symlink()
    assert not second_link.is_symlink()
    assert target.is_dir()
    assert data.read_bytes() == b"owned"
    assert second_target.is_dir()
    assert report["final_census_calls"] == 3
    assert report["final_census_homes"] == 3
    # Cwd and open-file final checks share the system snapshot.
    assert len(cwd_calls) == 1


def test_codex_home_symlink_retarget_during_census_is_restored(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    original_target = homes.parent / "symlink-original-target"
    replacement_target = homes.parent / "symlink-replacement-target"
    original_target.mkdir(mode=0o700)
    replacement_target.mkdir(mode=0o700)
    (original_target / "state.sqlite").write_bytes(b"original")
    (replacement_target / "state.sqlite").write_bytes(b"replacement")
    link = homes / "retargeted-symlink-home"
    link.symlink_to(original_target, target_is_directory=True)
    _record(
        ledger, link.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(link),
    )
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(original_target, old)
    _set_tree_mtime(replacement_target, old)
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False,
    )
    retargeted = False

    def retarget_during_census(paths, **_kwargs):
        nonlocal retargeted
        quarantine = next(
            Path(path) for path in paths
            if Path(path).name.startswith(f".reaping-{link.name}-")
        )
        quarantine.unlink()
        quarantine.symlink_to(replacement_target, target_is_directory=True)
        retargeted = True
        return {os.path.abspath(path): (True, "") for path in paths}, ""

    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot", retarget_during_census,
    )
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert retargeted
    assert link.is_symlink()
    assert link.resolve() == replacement_target
    assert (original_target / "state.sqlite").read_bytes() == b"original"
    assert (replacement_target / "state.sqlite").read_bytes() == b"replacement"
    assert report["kept_reasons"]["changed_before_delete"] == 1


@pytest.mark.parametrize("census_reason", ["lsof_error", "lsof_timeout", "sweep_deadline"])
def test_codex_home_symlinks_each_survive_final_check_failure(
    tmp_path: Path, monkeypatch, census_reason: str,
) -> None:
    homes, ledger, _home, _owner_record = _codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    links = []
    for index, session_id in enumerate((SESSION_A, SESSION_B)):
        target = homes.parent / f"failed-census-target-{index}"
        target.mkdir(mode=0o700)
        (target / "state.sqlite").write_bytes(b"owned")
        link = homes / f"failed-census-link-{index}"
        link.symlink_to(target, target_is_directory=True)
        _record(
            ledger, link.name, engine="codex", codex_session_id=session_id,
            codex_home=str(link),
        )
        _set_tree_mtime(target, (NOW - dt.timedelta(days=8)).timestamp())
        links.append((link, target))

    cwd_calls = []
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot",
        lambda **_kwargs: cwd_calls.append(1) or [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False,
    )

    def failed_final_census(paths, **_kwargs):
        return {os.path.abspath(path): (True, "") for path in paths}, census_reason

    monkeypatch.setattr(reaper, "_final_home_process_snapshot", failed_final_census)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert all(link.is_symlink() and target.is_dir() for link, target in links)
    assert report["deleted_count"] == 0
    reason = census_reason
    assert report["kept_reasons"][reason] >= len(links)
    assert len(cwd_calls) == 1


def test_symlink_reaper_keeps_directory_replacements_at_delete_time(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    before_helper = homes / "symlink-race-before-helper"
    after_classification = homes / "symlink-race-after-classification"
    links = (before_helper, after_classification)
    targets = []
    for index, link in enumerate(links):
        target = homes.parent / f"symlink-race-target-{index}"
        target.mkdir(mode=0o700)
        (target / "state.sqlite").write_bytes(b"target survives")
        link.symlink_to(target, target_is_directory=True)
        _record(
            ledger, link.name, engine="codex", codex_session_id=(
                SESSION_A if index == 0 else SESSION_B
            ), codex_home=str(link),
        )
        _set_tree_mtime(target, (NOW - dt.timedelta(days=8)).timestamp())
        targets.append(target)

    real_delete = reaper._delete_artifact
    replaced: set[str] = set()

    def replace_with_directory(path: Path, name: str) -> None:
        path.unlink()
        path.mkdir(mode=0o700)
        (path / "replacement.sqlite").write_bytes(name.encode())
        replaced.add(name)

    def race_at_delete(path, kind, **kwargs):
        quarantine = Path(path)
        if kind == "home" and quarantine.name.startswith(
            f".reaping-{before_helper.name}-",
        ):
            replace_with_directory(quarantine, before_helper.name)
        elif kind == "home" and quarantine.name.startswith(
            f".reaping-{after_classification.name}-",
        ):
            callback = kwargs["before_delete"]

            def replace_after_callback():
                allowed = callback()
                if allowed:
                    replace_with_directory(quarantine, after_classification.name)
                return allowed

            kwargs["before_delete"] = replace_after_callback
        return real_delete(path, kind, **kwargs)

    monkeypatch.setattr(reaper, "_delete_artifact", race_at_delete)
    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={
            link.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds()
            for link in links
        },
    )

    assert replaced == {link.name for link in links}
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["changed_before_delete"] == 2
    for link, target in zip(links, targets):
        assert link.is_dir()
        assert (link / "replacement.sqlite").read_bytes() == link.name.encode()
        assert (target / "state.sqlite").read_bytes() == b"target survives"


def test_home_artifact_size_does_not_follow_symlink_target(
    tmp_path: Path,
) -> None:
    homes = tmp_path / "state" / "dispatch-homes"
    homes.mkdir(parents=True)
    target = homes.parent / "home-data"
    target.mkdir(mode=0o700)
    (target / "state.sqlite").write_bytes(b"allocated home data" * 100)
    link = homes / "linked-home"
    link.symlink_to(target, target_is_directory=True)
    artifacts = {}

    reaper._add_artifact(artifacts, link, "home", {link.name})

    assert artifacts[os.path.abspath(link)]["bytes"] == 0
    outside = tmp_path / "outside-home"
    outside.mkdir()
    outside_link = homes / "outside-home-link"
    outside_link.symlink_to(outside, target_is_directory=True)
    reaper._add_artifact(artifacts, outside_link, "home", {outside_link.name})
    assert artifacts[os.path.abspath(outside_link)]["bytes"] == 0


def test_codex_home_symlink_to_state_root_is_refused(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    link = homes / "state-root-link"
    link.symlink_to(homes.parent, target_is_directory=True)
    report = _run_codex_maintenance(homes, ledger, delete=True)
    assert link.is_symlink()
    assert homes.is_dir()
    assert report["kept_reasons"]["not_a_real_directory"] == 1


def test_delete_artifact_refuses_owned_root(
    tmp_path: Path,
) -> None:
    root = tmp_path / "owned-root"
    root.mkdir()
    (root / "keep").write_text("keep", encoding="utf-8")
    assert not reaper._delete_artifact(root, "home", owned_roots=(root,))
    assert (root / "keep").read_text(encoding="utf-8") == "keep"


def test_missing_record_home_with_unknown_awake_age_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "lost-ledger-row"
    home.mkdir(mode=0o700)
    marker = home / "state.sqlite"
    marker.write_text("old", encoding="utf-8")
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=NOW, identity_probe=_dead, delete=True,
        awake_age_by_home={home.name: None},
    )
    assert home.is_dir(), report["kept_reasons"]
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["awake_age_unknown"] == 1


def test_missing_record_home_accepts_dead_sidecar_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-dead-worker"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_text("old", encoding="utf-8")
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({
            "dispatch_id": home.name,
            "worker_pid": 987654321,
            "expected_worker_identity": {
                "pid": 987654321, "start_token": "departed-worker",
            },
        }),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    deadline = time.monotonic() + 5
    direct_probe_pids = []
    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_snapshot",
        lambda *_args, **_kwargs: {},
    )

    def direct_identity_probe(pid: int, *, deadline: float | None = None):
        direct_probe_pids.append((pid, deadline))
        return None

    monkeypatch.setattr(
        reaper.goalflight_ledger, "_process_identity_before_deadline",
        direct_identity_probe,
    )
    identity_probe = reaper._sweep_identity_snapshot_probe(
        [], reaper.goalflight_ledger.identity_matches, deadline=deadline,
    )
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=identity_probe, dispatch_dir=dispatch,
        cwd_snapshot=[], scan_tree=True, deadline=deadline,
    )
    assert not gate["eligible"], gate
    assert gate["reason"] == "awake_age_unknown"
    assert direct_probe_pids == [(987654321, deadline)]


def test_missing_record_home_uses_dates_for_unknown_sidecar_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-unknown-worker"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({
            "dispatch_id": home.name,
            "worker_pid": 123,
            "expected_worker_identity": {"pid": 123, "start_token": "unknown"},
        }),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=lambda _record: (False, "identity_probe_error"),
        dispatch_dir=dispatch, cwd_snapshot=[], scan_tree=False,
    )
    assert gate["eligible"], gate


def test_missing_record_home_counts_post_creation_file_write_as_activity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-newer-than-boot"
    home.mkdir(mode=0o700)
    state = home / "state.sqlite"
    state.write_bytes(b"touched after home creation")
    old = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, old)
    recent = (NOW - dt.timedelta(hours=1)).timestamp()
    os.utime(state, (recent, recent))
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    _set_missing_record_clock(
        monkeypatch, boot_time=(NOW - dt.timedelta(days=2)).timestamp(),
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch,
        cwd_snapshot=[], scan_tree=True,
    )
    assert not gate["eligible"], gate
    assert gate["reason"] == "missing_record_home_too_recent"


@pytest.mark.parametrize(
    ("birth_age", "journal_age", "expected"),
    [
        (dt.timedelta(days=10), dt.timedelta(hours=1), "awake_age_unknown"),
        (dt.timedelta(hours=1), dt.timedelta(days=10), "missing_record_home_too_recent"),
        (None, dt.timedelta(days=10), "awake_age_unknown"),
        (None, None, "awake_age_unknown"),
    ],
)
def test_missing_record_home_uses_disk_dates_for_age_instead_of_journal_dates(
    tmp_path: Path, monkeypatch, birth_age: dt.timedelta | None,
    journal_age: dt.timedelta | None, expected: str,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-newest-creation-evidence"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"home state")
    fallback_age = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, fallback_age)
    if birth_age is None:
        monkeypatch.setattr(reaper, "_codex_home_age_timestamp", lambda *_args: None)
    else:
        birth_time = (NOW - birth_age).timestamp()
        _set_home_creation_age(monkeypatch, home, birth_time)
    project = _ledger.parent / "test-project"
    _write_project_registry([project])
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(project)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_journal
    import goalflight_worktree_pool
    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda _root: ("ready", project, project / "journal.sqlite"),
    )
    prepared_at = (
        (NOW - journal_age).isoformat().replace("+00:00", "Z")
        if journal_age is not None else None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda *_args, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL, None, False, prepared_at,
        ),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch,
        cwd_snapshot=[], scan_tree=True,
    )

    assert not gate["eligible"]
    assert gate["reason"] == expected


def _set_missing_record_clock(monkeypatch, *, boot_time, uptime) -> dict[str, int]:
    calls = {"boot": 0, "uptime": 0}

    def read_boot_time():
        calls["boot"] += 1
        return boot_time

    def read_uptime():
        calls["uptime"] += 1
        return ("fixture-boot", uptime) if uptime is not None else None

    monkeypatch.setattr(
        reaper.goalflight_compat, "_current_boot_time", read_boot_time,
    )
    monkeypatch.setattr(reaper.goalflight_awake, "_clock_sample", read_uptime)
    return calls


def test_missing_record_postboot_file_write_keeps_old_directory(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-postboot-file-write"
    home.mkdir(mode=0o700)
    state = home / "state.sqlite"
    state.write_bytes(b"home state")
    old = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    _set_missing_record_clock(
        monkeypatch, boot_time=(NOW - dt.timedelta(days=2)).timestamp(),
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )
    assert gate["eligible"], gate

    recent = (NOW - dt.timedelta(hours=1)).timestamp()
    os.utime(state, (recent, recent))
    refreshed_snapshot = reaper._tree_snapshot(home)
    assert refreshed_snapshot["newest_mtime"] == recent
    final_gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        provisional_gate=gate, tree_snapshot=refreshed_snapshot,
    )

    assert not final_gate["eligible"]
    assert final_gate["reason"] == "missing_record_tree_too_recent"


@pytest.mark.parametrize(("inside_margin", "eligible"), [(True, False), (False, True)])
def test_missing_record_boot_clock_margin_is_strict_and_sampled_once(
    tmp_path: Path, monkeypatch, inside_margin: bool, eligible: bool,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-boot-margin"
    home.mkdir(mode=0o700)
    boot_time = (NOW - dt.timedelta(days=2)).timestamp()
    margin = reaper.CODEX_HOME_BOOT_CLOCK_STEP_MARGIN.total_seconds()
    activity = boot_time - margin + (1 if inside_margin else -1)
    _set_tree_mtime(home, activity)
    _set_home_creation_age(monkeypatch, home, activity)
    calls = _set_missing_record_clock(
        monkeypatch, boot_time=boot_time,
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert gate["eligible"] is eligible, gate
    assert calls == {"boot": 1, "uptime": 1}
    if not eligible:
        assert gate["reason"] == "missing_record_home_too_recent"
    else:
        assert gate["missing_record_awake_age_floor"] == dt.timedelta(days=2).total_seconds()


def test_missing_record_unknown_tree_mtime_defers_but_disables_boot_shortcut(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-unknown-tree-mtime"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    calls = _set_missing_record_clock(
        monkeypatch, boot_time=(NOW - dt.timedelta(days=2)).timestamp(),
        uptime=dt.timedelta(days=2).total_seconds(),
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False,
    )

    assert gate["eligible"]
    assert gate["provisional"]
    assert gate["missing_record_awake_age_floor"] == dt.timedelta(days=2).total_seconds()
    final_gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, provisional_gate=gate, tree_snapshot={},
    )

    assert not final_gate["eligible"]
    assert final_gate["reason"] == "missing_record_tree_too_recent"
    assert calls == {"boot": 1, "uptime": 1}


def test_missing_record_unreadable_clocks_keep_seven_day_fallback(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-old-with-unreadable-clocks"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    calls = _set_missing_record_clock(monkeypatch, boot_time=None, uptime=None)
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert gate["eligible"], gate
    assert gate["missing_record_awake_age_floor"] is None
    assert calls == {"boot": 0, "uptime": 0}


@pytest.mark.parametrize(("age_days", "eligible"), [(3, False), (8, True)])
def test_missing_record_postboot_activity_keeps_seven_day_fallback(
    tmp_path: Path, monkeypatch, age_days: int, eligible: bool,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-after-boot"
    home.mkdir(mode=0o700)
    activity = (NOW - dt.timedelta(days=age_days)).timestamp()
    _set_tree_mtime(home, activity)
    _set_home_creation_age(monkeypatch, home, activity)
    _set_missing_record_clock(
        monkeypatch, boot_time=(NOW - dt.timedelta(days=9)).timestamp(),
        uptime=dt.timedelta(days=9).total_seconds(),
    )
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert gate["eligible"] is eligible, gate
    if not eligible:
        assert gate["reason"] == "missing_record_home_too_recent"


def test_missing_record_recent_journal_does_not_override_preboot_tree_dates(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-new-journal-activity"
    home.mkdir(mode=0o700)
    birth = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, birth)
    _set_home_creation_age(monkeypatch, home, birth)
    boot_time = (NOW - dt.timedelta(days=2)).timestamp()
    _set_missing_record_clock(
        monkeypatch, boot_time=boot_time,
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    project = ledger.parent / "test-project"
    _write_project_registry([project])
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(project)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_journal
    import goalflight_worktree_pool
    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda _root: ("ready", project, project / "journal.sqlite"),
    )
    prepared_at = (NOW - dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda *_args, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL, None, False, prepared_at,
        ),
    )
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert gate["eligible"], gate


@pytest.mark.parametrize("unreadable", ["boot", "uptime"])
def test_missing_record_unreadable_boot_or_uptime_keeps_seven_day_rule(
    tmp_path: Path, monkeypatch, unreadable: str,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-clock-unreadable"
    home.mkdir(mode=0o700)
    activity = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, activity)
    _set_home_creation_age(monkeypatch, home, activity)
    _set_missing_record_clock(
        monkeypatch,
        boot_time=(NOW - dt.timedelta(days=2)).timestamp() if unreadable == "uptime" else None,
        uptime=dt.timedelta(days=2).total_seconds() if unreadable == "boot" else None,
    )
    snapshot = reaper._tree_snapshot(home)

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert not gate["eligible"]
    assert gate["reason"] == "missing_record_home_too_recent"


@pytest.mark.parametrize(
    ("blocker", "expected"),
    [("live", "live_worker"), ("held", "held"),
     ("pending", "pending_resume")],
)
def test_preboot_missing_record_still_obeys_live_hold_and_resume_guards(
    tmp_path: Path, monkeypatch, blocker: str, expected: str,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / f"missing-record-preboot-{blocker}"
    home.mkdir(mode=0o700)
    activity = (NOW - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, activity)
    _set_home_creation_age(monkeypatch, home, activity)
    _set_missing_record_clock(
        monkeypatch, boot_time=(NOW - dt.timedelta(days=2)).timestamp(),
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    snapshot = reaper._tree_snapshot(home)
    pending_resume_ids = None
    identity_probe = _dead
    if blocker == "live":
        worker_identity = {"pid": 12345, "start_token": "live"}
        (dispatch / f"{home.name}.status.json").write_text(
            json.dumps({
                "dispatch_id": home.name, "worker_pid": 12345,
                "expected_worker_identity": worker_identity,
            }),
            encoding="utf-8",
        )
        _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
        identity_probe = lambda _record: (True, "live")
    elif blocker == "held":
        (homes.parent / "cleanup-holds.txt").write_text(home.name + "\n", encoding="utf-8")
    else:
        pending_resume_ids = {home.name}

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=identity_probe, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, pending_resume_ids=pending_resume_ids,
        tree_snapshot=snapshot,
    )

    assert not gate["eligible"]
    assert gate["reason"] == expected


@pytest.mark.parametrize("final_checks", [False, True])
def test_missing_record_sweep_runs_proofs_before_no_identity_boot_block(
    tmp_path: Path, monkeypatch, final_checks: bool,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-no-identity-after-boot"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"fixture home")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    _write_project_registry([tmp_path])
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(tmp_path)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_worktree_pool

    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda raw: ("ready", Path(raw), Path(raw) / "journal.sqlite"),
    )

    journal_checks = []
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda root, dispatch_id, **_kwargs: (
            journal_checks.append((root, dispatch_id))
            or ("missing", None, None)
        ),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    census_paths = []

    def clear_open_file_census(paths, **_kwargs):
        census_paths.extend(Path(path) for path in paths)
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", clear_open_file_census,
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
        final_checks=final_checks,
    )

    maintenance = report["codex_home_maintenance"]
    assert journal_checks
    assert all(check == (tmp_path, home.name) for check in journal_checks)
    assert home in census_paths
    assert home.is_dir()
    assert maintenance["would_delete_count"] == 1
    assert maintenance["reason_histogram"]["would_delete"] == {
        "count": 1,
        "allocated_bytes": reaper.allocated_tree_bytes(home),
        "allocated_gib": round(reaper.allocated_tree_bytes(home) / (1024 ** 3), 3),
        "size_unknown_count": 0,
    }
    assert sum(
        item["count"] for item in maintenance["reason_histogram"].values()
    ) == maintenance["home_count"] == 1


def test_missing_record_home_uses_status_owner_project_journal(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-owner-journal"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    owner = tmp_path / "owner-project"
    other = tmp_path / "other-project"
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(owner)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    calls = []
    import goalflight_journal
    import goalflight_worktree_pool

    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda raw: ("ready", Path(raw), Path(raw) / "journal.sqlite"),
    )
    monkeypatch.setattr(
        reaper, "_read_project_registry_strict",
        lambda: pytest.fail("known owner must bypass the project registry"),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda root, dispatch_id, **_kwargs: (
            calls.append((root, dispatch_id))
            or (goalflight_journal.ATTEMPT_TERMINAL, None, False,
                (NOW - dt.timedelta(days=10)).isoformat())
        ),
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False,
        awake_age_by_home={home.name: 10 * 86400},
    )

    assert gate["eligible"], gate
    assert calls == [(owner, home.name)]
    assert other not in [root for root, _dispatch_id in calls]


def test_vanished_registry_root_is_missing_for_home_attempt(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-vanished-project"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    vanished = tmp_path / "removed-project"
    monkeypatch.setattr(
        reaper, "_read_project_registry_strict",
        lambda: [{"project_root": str(vanished)}],
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False,
        awake_age_by_home={home.name: 10 * 86400},
    )

    assert gate["eligible"], gate


def test_existing_project_without_journal_is_missing_for_home_attempt(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-project-without-journal"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    project = ledger.parent / "test-project"
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(project)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False,
        awake_age_by_home={home.name: 10 * 86400},
    )

    assert gate["eligible"], gate


def test_unreadable_existing_owner_journal_falls_through_to_dates(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-record-unreadable-owner-journal"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    project = ledger.parent / "test-project"
    import goalflight_journal

    journal_path = goalflight_journal.resolve_journal_path(project)
    journal_path.parent.mkdir(parents=True, exist_ok=True)
    journal_path.write_bytes(b"not a sqlite journal")
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(project)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False,
        awake_age_by_home={home.name: 10 * 86400},
    )

    assert gate["eligible"], gate


def test_fallback_reads_each_registered_journal_once_for_multiple_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    roots = [tmp_path / "project-a", tmp_path / "project-b", tmp_path / "project-c"]
    monkeypatch.setattr(
        reaper, "_read_project_registry_strict",
        lambda: [{"project_root": str(root)} for root in roots],
    )
    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda raw: ("ready", Path(raw), Path(raw) / "journal.sqlite"),
    )
    import goalflight_journal

    opened = []

    class Reader:
        def __init__(self, root: Path) -> None:
            self.root = root

        def read_all(self, _query: str) -> list:
            opened.append(self.root)
            if self.root == roots[0]:
                raise TimeoutError("slow journal")
            if self.root == roots[1]:
                return [
                    ("fallback-a", str(self.root), "RUNNING", None, None,
                     '{"pid":123,"start_token":"live"}', None),
                ]
            return [
                ("fallback-b", str(roots[1]), "RUNNING", None, None,
                 '{"pid":123,"start_token":"live"}', None),
            ]

    monkeypatch.setattr(
        reaper.goalflight_compat, "process_identity_matches", lambda *_args: True,
    )
    monkeypatch.setattr(
        goalflight_journal.Journal, "open_reader",
        classmethod(lambda _cls, root, **_kwargs: Reader(Path(root))),
    )

    assert reaper._registered_journal_attempt_evidence(
        {"fallback-a", "fallback-b"},
    ) == {"fallback-a": ("RUNNING", None, True, None)}
    assert opened == roots
    opened.clear()
    assert reaper._registered_journal_attempt_evidence({"fallback-b"}) == {}
    assert opened == roots


def test_missing_record_home_uses_dates_for_running_attempt_without_live_worker(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-journal-live"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({
            "dispatch_id": home.name,
            "project_root": str(tmp_path),
            "worker_pid": 123,
            "expected_worker_identity": {"pid": 123, "start_token": "dead"},
        }),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_worktree_pool
    _write_project_registry([tmp_path])
    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda raw: ("ready", Path(raw), Path(raw) / "journal.sqlite"),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda *_args, **_kwargs: ("RUNNING", None, False),
    )
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch,
        cwd_snapshot=[], scan_tree=False,
    )
    assert gate["eligible"], gate


@pytest.mark.parametrize(
    ("worker_live", "expected_reason"),
    [(True, "journal_worker_live"), (None, "candidate")],
)
def test_missing_record_home_blocks_journal_with_confirmed_live_worker(
    tmp_path: Path, monkeypatch, worker_live: bool | None, expected_reason: str,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-terminal-journal-worker"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    _write_project_registry([tmp_path])
    (dispatch / f"{home.name}.status.json").write_text(
        json.dumps({"dispatch_id": home.name, "project_root": str(tmp_path)}),
        encoding="utf-8",
    )
    _set_tree_mtime(dispatch / f"{home.name}.status.json", (NOW - dt.timedelta(days=2)).timestamp())
    import goalflight_journal
    import goalflight_worktree_pool
    monkeypatch.setattr(
        reaper, "_journal_root_for_read",
        lambda raw: ("ready", Path(raw), Path(raw) / "journal.sqlite"),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_bounded_journal_attempt_evidence",
        lambda *_args, **_kwargs: (
            goalflight_journal.ATTEMPT_TERMINAL, None, worker_live,
        ),
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch,
        cwd_snapshot=[], scan_tree=False,
    )

    assert gate["eligible"] == (worker_live is not True)
    assert gate["reason"] == expected_reason


@pytest.mark.parametrize("failure", ["permission_error", "invalid_json"])
def test_missing_record_home_uses_dates_when_project_registry_is_unreadable(
    tmp_path: Path, monkeypatch, failure: str,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "missing-ledger-invalid-project-registry"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_task
    registry = goalflight_task.project_registry_index_path()
    registry.parent.mkdir(parents=True, exist_ok=True)
    registry.write_text('{"projects": []}', encoding="utf-8")
    if failure == "invalid_json":
        registry.write_text("{invalid", encoding="utf-8")
    else:
        original_read_text = Path.read_text

        def deny_registry_read(path: Path, *args, **kwargs):
            if path == registry:
                raise PermissionError("registry read denied")
            return original_read_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", deny_registry_read)

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, delete=False, cwd_snapshot=[],
    )

    assert report["would_delete_count"] == 1
    assert home.is_dir()


@pytest.mark.parametrize(
    ("blocker", "expected"),
    [("cwd", "working_directory"), ("open", "open_file"),
     ("lock", "resume_lock_busy")],
)
def test_missing_record_backstop_keeps_live_homes(
    tmp_path: Path, monkeypatch, blocker: str, expected: str,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "blocked-old-home"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    cwd_snapshot = [(os.getpid(), str(home))] if blocker == "cwd" else []
    open_snapshot = (
        {os.path.abspath(home): (False, "lsof_hit")}
        if blocker == "open" else None
    )
    if blocker == "lock":
        lock_path = homes / ".resume-locks" / f"{home.name}.retention.lock"
        lock_path.parent.mkdir(parents=True)
        lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        reaper.fcntl.flock(lock_fd, reaper.fcntl.LOCK_EX | reaper.fcntl.LOCK_NB)
        try:
            gate = reaper._codex_home_eligibility(
                home, records=[], by_id={}, records_complete=True, now=NOW,
                identity_probe=_dead, dispatch_dir=dispatch,
                cwd_snapshot=cwd_snapshot, check_open=blocker == "open",
                open_snapshot=open_snapshot, scan_tree=False,
            )
        finally:
            reaper.fcntl.flock(lock_fd, reaper.fcntl.LOCK_UN)
            os.close(lock_fd)
        assert not gate["eligible"]
        assert gate["reason"] == expected
        return
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch,
        cwd_snapshot=cwd_snapshot, check_open=blocker == "open",
        open_snapshot=open_snapshot, scan_tree=False,
    )
    assert not gate["eligible"]
    assert gate["reason"] == expected


def test_missing_record_home_pin_does_not_override_resume_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-pinned-home-without-record"
    home.mkdir(mode=0o700)
    old = (NOW - dt.timedelta(days=8)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
        home.name + "\n", encoding="utf-8",
    )

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=dispatch, cwd_snapshot=[],
        scan_tree=False,
    )

    assert gate["eligible"]
    assert gate["reason"] == "candidate"


def test_retention_measures_recent_home_size_for_histogram(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "pinned-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"home payload" * 4096)
    _set_home_creation_age(monkeypatch, home, (NOW - dt.timedelta(days=1)).timestamp())
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
        home.name + "\n", encoding="utf-8",
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    real_snapshot = reaper._tree_snapshot
    snapshot_paths = []

    def record_snapshot(path, **kwargs):
        if Path(path) == home:
            snapshot_paths.append(Path(path))
        return real_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", record_snapshot)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )

    assert report["codex_home_maintenance"]["kept_reasons"].get(
        "missing_record_home_too_recent"
    ) == 1, report["codex_home_maintenance"]
    assert snapshot_paths == [home, home]
    assert str(home) not in report["size_partial_homes"]
    assert report["codex_home_maintenance"]["reason_histogram"][
        "missing_record_home_too_recent"
    ]["allocated_bytes"] == reaper.allocated_tree_bytes(home)
    assert report["budget_measurable"] is True


def test_reconciled_dead_home_is_reaped_and_live_or_unknown_homes_stay(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    base = dt.datetime(2026, 10, 12, 20, 0, tzinfo=dt.timezone.utc)
    for dispatch_id, state, ended_at in (
        ("reap-after-reconcile-dead", "running", base - dt.timedelta(days=30)),
        ("reap-after-reconcile-live", "running", None),
        ("reap-after-reconcile-unknown", "running", None),
    ):
        home = homes / dispatch_id
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old session")
        _set_tree_mtime(home, (base - dt.timedelta(days=30)).timestamp())
        _record(
            ledger, dispatch_id, state=state, ended_at=ended_at,
            engine="codex", codex_session_id=SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=dispatch_id,
        )

    def reconcile(*, dry_run: bool, now: dt.datetime) -> dict:
        if dry_run:
            return {
                "closed": 0, "would_close": 1, "kept": 2,
                "entries": [
                    {
                        "dispatch_id": "reap-after-reconcile-dead",
                        "action": "would_close",
                        "closed_state": "inconclusive_no_final",
                    },
                    {"dispatch_id": "reap-after-reconcile-live", "reason": "worker_live"},
                    {"dispatch_id": "reap-after-reconcile-unknown", "reason": "worker_unknown"},
                ],
            }
        path = ledger / "reap-after-reconcile-dead.json"
        row = json.loads(path.read_text(encoding="utf-8"))
        ended_at = goalflight_ledger.preserve_first_terminal_time(
            row, now.isoformat().replace("+00:00", "Z"),
        )
        row.update(
            state="inconclusive_no_final",
            terminal_state="inconclusive_no_final",
            ended_at=ended_at,
            worker_still_alive=False,
        )
        path.write_text(json.dumps(row), encoding="utf-8")
        return {
            "closed": 1, "would_close": 0, "kept": 2,
            "entries": [
                {"dispatch_id": "reap-after-reconcile-dead", "action": "closed"},
                {"dispatch_id": "reap-after-reconcile-live", "reason": "worker_live"},
                {"dispatch_id": "reap-after-reconcile-unknown", "reason": "worker_unknown"},
            ],
        }

    monkeypatch.setattr(
        goalflight_dispatch, "reconcile_abandoned_dispatches", reconcile,
    )
    original_records = reaper._records_from_directory(ledger)
    projected_records, complete, dry_summary = reaper._reconcile_codex_home_records(
        ledger_dir=ledger, records=original_records, records_complete=True,
        now=base, delete=False,
    )
    projected_by_id, _children = reaper._relationships(projected_records)
    assert dry_summary["would_close"] == 1
    assert projected_by_id["reap-after-reconcile-dead"]["state"] == "inconclusive_no_final"
    assert projected_by_id["reap-after-reconcile-dead"]["ended_at"] == (
        (base - dt.timedelta(days=30)).isoformat().replace("+00:00", "Z")
    )
    assert projected_by_id["reap-after-reconcile-live"]["state"] == "running"
    assert projected_by_id["reap-after-reconcile-unknown"]["state"] == "running"
    assert json.loads(
        (ledger / "reap-after-reconcile-dead.json").read_text(encoding="utf-8")
    )["state"] == "running"

    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    projected_report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=projected_records, by_id=projected_by_id,
        records_complete=True, now=base, identity_probe=_dead, delete=False,
    )
    assert projected_report["would_delete_count"] == 1
    assert (homes / "reap-after-reconcile-dead").is_dir()

    records = reaper._records_from_directory(ledger)
    records, complete, summary = reaper._reconcile_codex_home_records(
        ledger_dir=ledger, records=records, records_complete=complete,
        now=base, delete=True,
    )

    assert summary["closed"] == 1
    assert complete
    by_id, _children = reaper._relationships(records)
    assert by_id["reap-after-reconcile-dead"]["state"] == "inconclusive_no_final"
    assert by_id["reap-after-reconcile-dead"]["ended_at"] == (
        (base - dt.timedelta(days=30)).isoformat().replace("+00:00", "Z")
    )
    assert by_id["reap-after-reconcile-live"]["state"] == "running"
    assert by_id["reap-after-reconcile-unknown"]["state"] == "running"

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=base, identity_probe=_dead, delete=True,
    )

    assert report["deleted_count"] == 1
    assert not (homes / "reap-after-reconcile-dead").exists()
    assert (homes / "reap-after-reconcile-live").is_dir()
    assert (homes / "reap-after-reconcile-unknown").is_dir()


@pytest.mark.parametrize(
    ("held", "expected"),
    [(True, "seat_lock_held"), (None, "seat_lock_indeterminate"),
     (False, "seat_lock_clear")],
)
def test_abandoned_dispatch_seat_lock_evidence_fails_closed(
    tmp_path: Path, monkeypatch, held: bool | None, expected: str,
) -> None:
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_probe_worktree_seat_flock",
        lambda *_args: (held, "test-holder" if held else None),
    )
    record = {
        "project_root": str(tmp_path),
        "worktree_path": str(tmp_path / "seat"),
    }

    inactive, evidence = goalflight_dispatch._abandoned_seat_lock_evidence(record)

    assert evidence == expected
    assert inactive is (held is False)


def test_old_pinned_codex_home_is_removed_with_resume_tombstone(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "old-pinned-codex-home"
    home = homes / dispatch_id
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old session")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=30)).timestamp())
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=30),
        engine="codex", codex_session_id=SESSION_A, codex_home=str(home),
        codex_home_owner_dispatch_id=dispatch_id,
    )
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
        dispatch_id + "\n", encoding="utf-8",
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )

    report = _run_codex_maintenance(homes, ledger, delete=True)

    tombstone = homes / ".tombstones" / (
        reaper.goalflight_compat.safe_dispatch_filename(dispatch_id) + ".jsonl"
    )
    assert report["deleted_count"] == 1
    assert not home.exists()
    lines = tombstone.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0]) == {
        "dispatch_id": dispatch_id,
        "ended_at": (NOW - dt.timedelta(days=30)).isoformat().replace("+00:00", "Z"),
        "reason": "expired_codex_home_resume_window",
    }


def test_recent_keep_ref_pinned_codex_home_stays_inside_resume_window(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "recent-keep-ref-codex-home"
    home = homes / dispatch_id
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"recent session")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=30)).timestamp())
    project = ledger.parent / "test-project"
    (project / "work.txt").write_text("dispatch work", encoding="utf-8")
    subprocess.run(["git", "-C", str(project), "add", "work.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(project), "-c", "user.name=Test", "-c",
         "user.email=test@example.invalid", "commit", "--quiet", "-m", "work"],
        check=True,
    )
    commit = subprocess.run(
        ["git", "-C", str(project), "rev-parse", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout.strip()
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(hours=5),
        engine="codex", codex_session_id=SESSION_A, codex_home=str(home),
        codex_home_owner_dispatch_id=dispatch_id,
        project_root=str(project), worktree_head=commit,
    )
    subprocess.run(
        ["git", "-C", str(project), "update-ref", "refs/keep/dispatch-work", commit],
        check=True,
    )

    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert home.is_dir()
    assert report["would_delete_count"] == 0
    assert report["kept_reasons"]["recently_modified"] == 1


def test_old_codex_home_in_live_resume_chain_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "live-resume-chain-pinned-home"
    home = homes / dispatch_id
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"resumable session")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=30)).timestamp())
    _record(
        ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=30),
        engine="codex", codex_session_id=SESSION_A, codex_home=str(home),
        codex_home_owner_dispatch_id=dispatch_id,
    )
    _record(
        ledger, "live-resume-chain-child", state="running", ended_at=None,
        parent_dispatch_id=dispatch_id,
    )
    (dispatch / reaper.DISPATCH_GC_PIN_FILE).write_text(
        dispatch_id + "\n", encoding="utf-8",
    )

    report = _run_codex_maintenance(homes, ledger, delete=False)

    assert home.is_dir()
    assert report["would_delete_count"] == 0
    assert report["kept_reasons"]["non_terminal"] == 1


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_native_open_file_census_finds_open_home_file(tmp_path: Path) -> None:
    home = tmp_path / "native-open-home"
    home.mkdir(mode=0o700)
    file_path = home / "state.sqlite"
    file_path.write_bytes(b"state")
    diagnostics = {}

    with file_path.open("rb"):
        result = reaper._legacy_scratch_process_snapshot(
            [home], census_diagnostics=diagnostics,
        )

    assert result[os.path.abspath(home)] == (False, "lsof_hit")
    assert diagnostics["backend"] == "native"
    assert diagnostics["process_count"] > 0


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_native_open_file_census_finds_cwd_only_home_use(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
    )
    home = _home(homes, "cwd-only-home")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    monkeypatch.chdir(home)
    diagnostics = {}
    direct_census = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )
    assert direct_census[os.path.abspath(home)] == (False, "lsof_hit"), diagnostics

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=False, include_housekeeping=True,
    )

    assert home.is_dir(), report["codex_home_maintenance"]
    assert report["codex_home_maintenance"]["kept_reasons"]["open_file"] == 1
    assert report["codex_home_maintenance"]["open_file_census"]["backend"] == "native"


def _install_fake_darwin_process_census(
    monkeypatch, *, executable: str = "/usr/bin/python3",
    descriptors: tuple[tuple[int, int], ...] = ((10, 1), (11, 1)),
    fd_error: int | None = None, table_error: int | None = None,
    cwd: bytes | str | None = None,
    cwd_error: int | None = None,
    vnode_paths: dict[int, bytes | str] | None = None,
    pids: tuple[int, ...] = (4242,), parent_pids: dict[int, int] | None = None,
    statuses: dict[int, int] | None = None,
    executables: dict[int, str | None] | None = None,
    executable_errors: dict[int, int] | None = None,
    table_errors: dict[int, int] | None = None,
    table_error_sequences: dict[int, tuple[int | None, ...]] | None = None,
    bsd_info_error: int | None = None,
    bsd_info_error_sequences: dict[int, tuple[int | None, ...]] | None = None,
    uids: dict[int, int] | None = None,
    process_groups: dict[int, int] | None = None,
    sessions: dict[int, int] | None = None,
    process_names: dict[int, str] | None = None,
    all_uids: bool | None = None,
    start_values: dict[int, tuple[tuple[int, int], ...]] | None = None,
    environments: dict[int, dict[str, str] | None] | None = None,
    sysctl_statuses: dict[int, int] | None = None,
    table_short_bytes: int | None = None,
) -> list[int]:
    class FakeFunction:
        def __init__(self, implementation):
            self.implementation = implementation

        def __call__(self, *args):
            return self.implementation(*args)

    fd_reads: list[int] = []
    bsd_reads: dict[int, int] = {}
    bsd_error_reads: dict[int, int] = {}
    table_error_reads: dict[int, int] = {}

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
            ("gen", ctypes.c_uint32), ("rdev", ctypes.c_uint32),
            ("qspare", ctypes.c_int64 * 2),
        ]

    class VnodeInfo(ctypes.Structure):
        _fields_ = [
            ("stat", VInfoStat), ("vnode_type", ctypes.c_int),
            ("pad", ctypes.c_int), ("fsid", ctypes.c_int32 * 2),
        ]

    class VnodeInfoPath(ctypes.Structure):
        _fields_ = [("info", VnodeInfo), ("path", ctypes.c_char * 1024)]

    class ProcFileInfo(ctypes.Structure):
        _fields_ = [
            ("open_flags", ctypes.c_uint32), ("status", ctypes.c_uint32),
            ("offset", ctypes.c_int64), ("file_type", ctypes.c_int32),
            ("guard_flags", ctypes.c_uint32),
        ]

    class ProcBsdInfo(ctypes.Structure):
        _fields_ = [
            ("flags", ctypes.c_uint32), ("status", ctypes.c_uint32),
            ("xstatus", ctypes.c_uint32), ("pid", ctypes.c_uint32),
            ("ppid", ctypes.c_uint32), ("uid", ctypes.c_uint32),
            ("gid", ctypes.c_uint32), ("ruid", ctypes.c_uint32),
            ("rgid", ctypes.c_uint32), ("svuid", ctypes.c_uint32),
            ("svgid", ctypes.c_uint32), ("reserved", ctypes.c_uint32),
            ("comm", ctypes.c_char * 16), ("name", ctypes.c_char * 32),
            ("nfiles", ctypes.c_uint32), ("pgid", ctypes.c_uint32),
            ("pjobc", ctypes.c_uint32), ("tty_dev", ctypes.c_uint32),
            ("tty_pgid", ctypes.c_uint32), ("nice", ctypes.c_int32),
            ("start_sec", ctypes.c_uint64), ("start_usec", ctypes.c_uint64),
        ]

    class VnodeFdInfoWithPath(ctypes.Structure):
        _fields_ = [("file", ProcFileInfo), ("vnode", VnodeInfoPath)]

    assert ctypes.sizeof(VnodeFdInfoWithPath) == 1200

    def path_bytes(value: bytes | str | None) -> bytes:
        if value is None:
            return b""
        return os.fsencode(value) if isinstance(value, str) else value

    def list_pids(process_type, type_info, buffer, _size):
        if all_uids is not None:
            expected = (1, 0) if all_uids else (4, os.getuid())
            assert (process_type, type_info) == expected
        pid_buffer = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_int))
        for index, pid in enumerate(pids):
            pid_buffer[index] = pid
        return len(pids) * ctypes.sizeof(ctypes.c_int)

    def pid_info(pid, flavor, _arg, buffer, size):
        ctypes.memset(buffer, 0, size)
        if flavor == 3:
            sequence = (bsd_info_error_sequences or {}).get(pid)
            sequence_index = bsd_error_reads.get(pid, 0)
            error = (
                sequence[min(sequence_index, len(sequence) - 1)]
                if sequence else bsd_info_error
            )
            if sequence:
                bsd_error_reads[pid] = sequence_index + 1
            if error is not None:
                ctypes.set_errno(error)
                return -1
            info = ctypes.cast(buffer, ctypes.POINTER(ProcBsdInfo)).contents
            info.pid = pid
            info.ppid = (parent_pids or {}).get(pid, 1)
            info.uid = (uids or {}).get(pid, os.getuid())
            info.pgid = (process_groups or {}).get(pid, 0)
            info.status = (statuses or {}).get(pid, 2)
            name = (process_names or {}).get(pid, "fixture-worker").encode()
            info.comm = name[:15]
            info.name = name[:31]
            identity_sequence = (start_values or {}).get(pid, ((0, 0),))
            identity_index = bsd_reads.get(pid, 0)
            info.start_sec, info.start_usec = identity_sequence[
                min(identity_index, len(identity_sequence) - 1)
            ]
            bsd_reads[pid] = identity_index + 1
            return size
        if flavor == 9:
            if cwd_error is not None:
                ctypes.set_errno(cwd_error)
                return -1
            if cwd is not None:
                ctypes.cast(buffer, ctypes.POINTER(VnodeInfoPath)).contents.path = path_bytes(cwd)
            return size
        if flavor == 1:
            sequence = (table_error_sequences or {}).get(pid)
            sequence_index = table_error_reads.get(pid, 0)
            error = (
                sequence[min(sequence_index, len(sequence) - 1)]
                if sequence else (table_errors or {}).get(pid, table_error)
            )
            if sequence:
                table_error_reads[pid] = sequence_index + 1
            if error is not None:
                ctypes.set_errno(error)
                return -1
            words = ctypes.cast(buffer, ctypes.POINTER(ctypes.c_uint32))
            for index, (fd, fd_type) in enumerate(descriptors):
                words[index * 2] = fd
                words[index * 2 + 1] = fd_type
            if table_short_bytes is not None:
                return table_short_bytes
            return len(descriptors) * ctypes.sizeof(ctypes.c_int32) * 2
        raise AssertionError(flavor)

    def pid_fd_info(_pid, fd, _flavor, buffer, size):
        fd_reads.append(fd)
        if fd_error is not None and fd == descriptors[0][0]:
            ctypes.set_errno(fd_error)
            return 0 if fd_error == errno.EBADF else -1
        ctypes.memset(buffer, 0, size)
        if vnode_paths and fd in vnode_paths:
            ctypes.cast(buffer, ctypes.POINTER(VnodeFdInfoWithPath)).contents.vnode.path = path_bytes(
                vnode_paths[fd],
            )
        return size

    def pid_path(pid, buffer, _size):
        path = (executables or {}).get(pid, executable)
        if path is None:
            error = (executable_errors or {}).get(pid)
            if error is not None:
                ctypes.set_errno(error)
            return 0
        value = path.encode("utf-8") + b"\0"
        ctypes.memmove(buffer, value, len(value))
        return len(value) - 1

    def sysctl_impl(mib_ptr, mib_length, oldp, oldlenp, _newp, _newlen):
        mib = ctypes.cast(mib_ptr, ctypes.POINTER(ctypes.c_int))
        if mib_length == 4 and mib[1] == 14:
            pid = int(mib[3])
            raw = bytearray(128)
            raw[36] = (sysctl_statuses or {}).get(pid, 2)
            length = ctypes.cast(oldlenp, ctypes.POINTER(ctypes.c_size_t))
            if oldp is None:
                length.contents.value = len(raw)
                return 0
            ctypes.memmove(oldp, bytes(raw), len(raw))
            length.contents.value = len(raw)
            return 0
        pid = mib[2]
        values = (environments or {}).get(pid)
        if values is None:
            ctypes.set_errno(errno.EPERM)
            return -1
        env = b"".join(
            key.encode() + b"=" + value.encode() + b"\0"
            for key, value in values.items()
        )
        raw = (
            (1).to_bytes(4, byteorder=sys.byteorder, signed=True)
            + b"/fixture\0/fixture\0\0" + env
        )
        length = ctypes.cast(oldlenp, ctypes.POINTER(ctypes.c_size_t))
        if oldp is None:
            length.contents.value = len(raw)
            return 0
        if length.contents.value < len(raw):
            ctypes.set_errno(errno.ENOMEM)
            return -1
        ctypes.memmove(oldp, raw, len(raw))
        length.contents.value = len(raw)
        return 0

    class FakeLibproc:
        proc_listpids = FakeFunction(list_pids)
        proc_pidinfo = FakeFunction(pid_info)
        proc_pidfdinfo = FakeFunction(pid_fd_info)
        proc_pidpath = FakeFunction(pid_path)

    class FakeLibSystem:
        sysctl = FakeFunction(sysctl_impl)

    monkeypatch.setattr(reaper.sys, "platform", "darwin")
    monkeypatch.setattr(
        reaper.ctypes, "CDLL",
        lambda path, **_kwargs: FakeLibSystem() if "libSystem" in path else FakeLibproc(),
    )
    monkeypatch.setattr(
        reaper.goalflight_compat, "process_start_identity",
        lambda pid: {"pid": pid, "start_token": "fixture"},
    )
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda pid, **_kwargs: {
            "uid": os.getuid(), "ppid": (parent_pids or {}).get(pid, 1),
            "pgid": (process_groups or {}).get(pid, 0),
            "sid": (sessions or {}).get(pid, 0),
            "process_name": f"fixture-{pid}",
        },
    )
    monkeypatch.setattr(reaper, "_lsof_process_paths", lambda *_args, **_kwargs: None)
    return fd_reads


def test_usr_bin_same_uid_fd_holder_blocks_candidate_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "usr-bin-fd-holder-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/bin/git",
        descriptors=((10, 1),),
        vnode_paths={10: str(home / "state.sqlite")},
        all_uids=True,
    )
    diagnostics = {}

    result = _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_hit"), diagnostics
    assert diagnostics["fd_enumeration_count"] == 1


def test_apple_eperm_cache_distinguishes_executable_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "apple-eperm-cache-home"
    home.mkdir(mode=0o700)
    executable_paths = {4242: "/usr/bin/git"}
    _install_fake_darwin_process_census(
        monkeypatch, executables=executable_paths, table_error=errno.EPERM,
        all_uids=True,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    real_stat = os.stat
    executable_inodes = {"/usr/bin/git": 101, "/usr/bin/less": 202}

    def stat_executable_identity(path, *args, **kwargs):
        executable = os.fspath(path)
        if executable in executable_inodes:
            return SimpleNamespace(st_dev=1, st_ino=executable_inodes[executable])
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(reaper.os, "stat", stat_executable_identity)
    cache = {}
    for executable in ("/usr/bin/git", "/usr/bin/less"):
        executable_paths[4242] = executable
        diagnostics = {}
        result = _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT(
            [home], census_diagnostics=diagnostics,
            candidate_home_ids={os.path.abspath(home): home.name},
            eligible_for_platform_eperm=True,
            process_exemption_cache=cache,
        )
        assert result[os.path.abspath(home)] == (True, ""), diagnostics
        assert diagnostics["fd_enumeration_count"] > 0

    assert {key[3] for key in cache} == {"/usr/bin/git", "/usr/bin/less"}
    assert len(cache) == 2


def test_native_process_failure_details_are_limited_to_twenty_examples(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "failure-detail-home"
    home.mkdir(mode=0o700)
    pids = tuple(range(5000, 5030))
    _install_fake_darwin_process_census(
        monkeypatch, pids=pids, fd_error=errno.EPERM,
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    assert diagnostics["process_failures"] == {"EPERM": len(pids)}
    assert diagnostics["process_failure_count"] == len(pids)
    assert len(diagnostics["process_failure_details"]) == 20


def test_process_ps_identity_parses_captured_macos_output(monkeypatch) -> None:
    captured = "1 0 0 1 0 00:00 /sbin/launchd Sat Nov 7 10:12:51 2026\n"
    calls = []

    def run_ps(argv, **kwargs):
        calls.append(argv)
        assert argv == [
            "ps", "-p", "1", "-o",
            "pid=,uid=,ppid=,pgid=,sess=,etime=,comm=,lstart=",
        ]
        return subprocess.CompletedProcess(argv, 0, stdout=captured, stderr="")

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", run_ps)

    identity = reaper._process_ps_identity(1)

    assert calls
    assert identity == {
        "uid": 0, "ppid": 0, "pgid": 1, "sid": 0,
        "elapsed_time": "00:00",
        "process_name": "/sbin/launchd",
        "start_time": "Sat Nov 7 10:12:51 2026",
    }


@pytest.mark.parametrize(
    ("pid", "captured", "uid"),
    [
        (3057, "3057 277 1 3057 0 02-00:32:21 ...\n", 277),
        (99885, "99885 235 1 99885 0 02-00:32:54 ...\n", 235),
    ],
)
def test_process_ps_identity_parses_captured_launchd_child_lines(
    monkeypatch, pid: int, captured: str, uid: int,
) -> None:
    def run_ps(argv, **kwargs):
        assert argv == [
            "ps", "-p", str(pid), "-o",
            "pid=,uid=,ppid=,pgid=,sess=,etime=,comm=,lstart=",
        ]
        return subprocess.CompletedProcess(argv, 0, stdout=captured, stderr="")

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", run_ps)

    identity = reaper._process_ps_identity(pid)

    assert identity == {
        "uid": uid, "ppid": 1, "pgid": pid, "sid": 0,
        "elapsed_time": "02-00:32:21" if pid == 3057 else "02-00:32:54",
        "process_name": "...",
    }


def test_process_ps_identity_rejects_macos_keyword_error(monkeypatch) -> None:
    calls = []

    def run_ps(argv, **kwargs):
        calls.append(argv)
        assert "sess=" in argv[-1]
        assert "sid=" not in argv[-1]
        return subprocess.CompletedProcess(
            argv, 1, stdout="ps: sid: keyword not found\n", stderr="",
        )

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", run_ps)

    assert reaper._process_ps_identity(1) is None
    assert len(calls) == 1


def test_process_ps_identity_retries_after_deadline_and_reports_timeout(monkeypatch) -> None:
    calls = []

    def run_ps(argv, **kwargs):
        calls.append(kwargs)
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", run_ps)

    assert reaper._process_ps_identity(3057, deadline=0) == {"_ps_timeout": True}
    assert len(calls) == 1
    assert calls[0]["timeout"] == 1.0
    assert calls[0]["deadline"] is None


def test_cli_dry_run_classifies_home_during_unrelated_ledger_churn(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "worker-café"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"home data")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
        ended_at=NOW - dt.timedelta(days=40),
    )
    _set_tree_mtime(home, (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=40)).timestamp())
    monkeypatch.setattr(reaper, "_clear_darwin_background_role", lambda: None)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        _REAL_LEGACY_SCRATCH_PROCESS_SNAPSHOT,
    )
    _install_fake_darwin_process_census(
        monkeypatch, descriptors=((3, 2),),
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    assert isinstance(home.name, str) and home.name in by_id
    assert records[0]["dispatch_id"] == home.name

    stop_churn = threading.Event()
    churn_started = threading.Event()

    def churn_unrelated_rows() -> None:
        sequence = 0
        while not stop_churn.is_set() and sequence < 5000:
            dispatch_id = f"unrelated-churn-{sequence}"
            path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
            path.write_text(json.dumps({"dispatch_id": dispatch_id}), encoding="utf-8")
            path.unlink(missing_ok=True)
            sequence += 1
            if sequence == 1:
                churn_started.set()

    churner = threading.Thread(target=churn_unrelated_rows, daemon=True)
    churner.start()
    assert churn_started.wait(timeout=2)
    try:
        assert reaper.main([
            "--dry-run", "--homes-dir", str(homes), "--ledger-dir", str(ledger),
        ]) == 0
    finally:
        stop_churn.set()
        churner.join(timeout=2)
    assert not churner.is_alive()

    output = capsys.readouterr().err
    line = next(line for line in output.splitlines() if line.startswith("retention report Codex homes:"))
    census_text = line.split("open_file_census=", 1)[1].split(" size_partial_homes=", 1)[0]
    census = json.loads(census_text)
    assert census["calls"] > 0, output
    assert '"would_delete"' in line, output
    assert '"ledger_unreadable"' not in line, output


def test_native_fd_failure_keeps_home_with_later_unread_fd(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    _write_project_registry([])
    home = tmp_path / "fd-failure-home"
    home.mkdir(mode=0o700)
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    fd_reads = _install_fake_darwin_process_census(
        monkeypatch, fd_error=errno.EIO,
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=tmp_path, cwd_snapshot=[],
        open_snapshot=result, scan_tree=False,
    )

    assert fd_reads == [10]
    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    assert diagnostics["process_failures"] == {"short_read": 1}
    assert diagnostics["errno_histogram"] == {"EIO": 1}
    detail, = diagnostics["process_failure_details"]
    assert detail["pid"] == 4242
    assert detail["uid"] == os.getuid()
    assert detail["proc_pidpath"] == "/usr/bin/python3"
    assert detail["returned_bytes"] == -1
    assert detail["expected_bytes"] == 1200
    assert diagnostics["unknown_path_count"] == 1
    assert not gate["eligible"]
    assert gate["reason"] == "lsof_unknown"


def test_native_non_vnode_and_empty_vnode_descriptors_are_not_failures(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "non-vnode-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, descriptors=((3, 2), (4, 1)),
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {}
    assert diagnostics["descriptor_counts"] == {
        "non_vnode": 1, "empty_vnode_path": 1, "gone_vnode_fd": 0,
    }


def test_native_ebadf_for_closed_vnode_fd_does_not_taint_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "closed-vnode-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(monkeypatch, fd_error=errno.EBADF)
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EBADF)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {}
    assert diagnostics["descriptor_counts"]["gone_vnode_fd"] == 1
    assert diagnostics["errno_histogram"] == {}


def test_native_non_apple_eperm_reports_process_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "non-apple-eperm-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/local/bin/codex", fd_error=errno.EPERM,
        all_uids=False,
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    assert diagnostics["errno_histogram"] == {"EPERM": 1}
    detail, = diagnostics["process_failure_details"]
    assert detail == {
        "pid": 4242, "uid": os.getuid(), "process_name": "fixture-worker",
        "proc_pidpath": "/usr/local/bin/codex", "reason": "EPERM",
        "attribution": "unknown", "blocked_home_names": [home.name],
        "errno": "EPERM", "fd": 10,
        "returned_bytes": -1, "expected_bytes": 1200,
        "ppid": 1,
    }


def test_native_home_eperm_then_esrch_is_not_a_blocker(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "eperm-then-exit-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch,
        bsd_info_error_sequences={4242: (errno.EPERM, errno.ESRCH)},
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")
    assert diagnostics["process_failures"] == {"exited": 1}
    assert diagnostics["exited_before_read_pids"] == [4242]


def test_native_home_eperm_then_readable_uses_current_descriptors(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "eperm-then-readable-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex",
        table_error_sequences={4242: (errno.EPERM, None)},
        vnode_paths={10: str(home / "state.sqlite")},
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_hit"), diagnostics
    assert diagnostics["errno_histogram"] == {}, diagnostics
    assert diagnostics["process_failure_details"] == [], diagnostics


def test_native_home_persistent_eperm_with_same_start_token_blocks(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "persistent-eperm-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex",
        table_error_sequences={4242: (errno.EPERM,)},
    )
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": os.getuid(), "ppid": 1, "process_name": "codex",
            "start_time": "Tue Nov 11 16:00:00 2026",
        },
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "persistent_eperm"
    assert detail["start_token"] == "darwin:0:0"
    assert detail["start_time"] == "Tue Nov 11 16:00:00 2026"
    assert detail["process_name"] == "codex"
    assert detail["blocked_home_names"] == [home.name]


@pytest.mark.parametrize(
    ("executable", "signature", "ledger_descendant", "is_platform"),
    [
        (
            "/Applications/apple-platform-tool",
            "Authority=Software Signing\nAuthority=Apple Root CA\nTeamIdentifier=not set\n",
            False, True,
        ),
        (
            "/Applications/apple-team-tool",
            "Authority=Apple Code Signing Certification Authority\nTeamIdentifier=Apple\n",
            False, True,
        ),
        ("/System/Library/CoreServices/daemon", None, False, True),
        ("/usr/libexec/daemon", None, False, True),
        (
            "/Applications/codex",
            "Authority=Developer ID Application: Vendor\nTeamIdentifier=VENDOR123\n",
            False, False,
        ),
        (
            "/Applications/apple-platform-tool",
            "Authority=Software Signing\nAuthority=Apple Root CA\nTeamIdentifier=not set\n",
            True, False,
        ),
    ],
)
def test_native_persistent_eperm_exempts_apple_platform_but_not_worker_tree(
    tmp_path: Path, monkeypatch, executable, signature, ledger_descendant, is_platform,
) -> None:
    home = tmp_path / "persistent-system-eperm-home"
    home.mkdir(mode=0o700)
    pid = 5000 if ledger_descendant else 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable=executable,
        table_errors={pid: errno.EPERM},
        parent_pids={pid: 4242} if ledger_descendant else None,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)

    def fake_codesign(args, **kwargs):
        path = args[-1]
        if "--verify" in args:
            return subprocess.CompletedProcess(
                args, 0 if signature is not None else 1, stdout="", stderr="",
            )
        return subprocess.CompletedProcess(
            args, 0 if signature is not None else 1,
            stdout="", stderr=signature or "",
        )

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", fake_codesign)
    workers = None
    if ledger_descendant:
        record = {
            "dispatch_id": "ledger-worker", "engine": "codex", "state": "running",
            "worker_pid": 4242,
            "worker_identity": {"pid": 4242, "start_token": "darwin:0:0"},
            "codex_home": str(home),
        }
        workers = reaper._dispatch_worker_home_index([record])
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        dispatch_workers=workers,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    if is_platform:
        assert result[os.path.abspath(home)] == (True, ""), diagnostics
        assert diagnostics["process_failures"] == {"apple_platform_eperm": 1}
        detail, = diagnostics["process_failure_details"]
        assert detail["attribution"] == "sip_platform_binary"
        assert detail["blocked_home_names"] == []
    else:
        assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
        detail, = diagnostics["process_failure_details"]
        assert detail["attribution"] == (
            "dispatch_worker_ancestry" if ledger_descendant else "persistent_eperm"
        )
        assert detail["blocked_home_names"] == [home.name]


def test_native_home_eperm_with_reused_pid_reprobes_new_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "reused-pid-readable-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex",
        table_error_sequences={4242: (errno.EPERM, errno.EPERM, None)},
        start_values={4242: ((1, 0), (2, 0), (2, 0))},
        vnode_paths={10: str(home / "new-process-file")},
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_hit"), diagnostics
    assert diagnostics["last_process_identities"] == [
        [4242, 1, 0], [4242, 2, 0],
    ]


def test_native_foreign_uid_eperm_does_not_block_private_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "foreign-process-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/foreign-helper",
        bsd_info_error=errno.EPERM, all_uids=True,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    foreign_uid = os.getuid() + 1
    if foreign_uid == 0:
        foreign_uid += 1
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": foreign_uid, "ppid": 1, "process_name": "foreign-helper",
        },
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_lsof_process_paths",
        lambda *_args, **_kwargs: pytest.fail("foreign UID must not be probed for home files"),
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")
    detail, = diagnostics["process_failure_details"]
    assert detail["uid"] == foreign_uid
    assert detail["process_name"] == "foreign-helper"
    assert detail["attribution"] == "other_uid_not_dispatch_worker"
    assert detail["blocked_home_names"] == []


def test_native_unreadable_apple_child_of_ledger_worker_blocks_only_its_home(
    tmp_path: Path, monkeypatch,
) -> None:
    worker_home = tmp_path / "worker-home"
    unrelated_home = tmp_path / "unrelated-home"
    worker_home.mkdir(mode=0o700)
    unrelated_home.mkdir(mode=0o700)
    child_pid, worker_pid = 5000, 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(child_pid,), executable="/usr/bin/git",
        bsd_info_error_sequences={child_pid: (errno.EPERM,)},
        parent_pids={child_pid: worker_pid},
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda pid, **_kwargs: {
            "uid": os.getuid(), "ppid": worker_pid if pid == child_pid else 1,
            "pgid": 9000, "sid": 9000, "process_name": "git",
        },
    )
    worker = {
        "dispatch_id": worker_home.name, "engine": "codex", "state": "running",
        "worker_pid": worker_pid,
        "worker_identity": {"pid": worker_pid, "start_token": "darwin:0:0"},
        "worker_pgid": worker_pid, "codex_home": str(worker_home),
    }
    homes = [worker_home, unrelated_home]
    candidate_ids = {os.path.abspath(home): home.name for home in homes}
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        homes, census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index([worker]),
        candidate_home_ids=candidate_ids,
    )

    assert result[os.path.abspath(worker_home)] == (False, "lsof_unknown")
    assert result[os.path.abspath(unrelated_home)] == (True, "")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "dispatch_worker_ancestry"
    assert detail["blocked_home_names"] == [worker_home.name]


def test_native_unreadable_process_with_unresolved_parent_blocks_all_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    home_a = tmp_path / "unresolved-parent-a"
    home_b = tmp_path / "unresolved-parent-b"
    home_a.mkdir(mode=0o700)
    home_b.mkdir(mode=0o700)
    pid, missing_parent = 5001, 6001
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable="/usr/bin/git",
        bsd_info_error_sequences={
            pid: (errno.EPERM,), missing_parent: (errno.EPERM,),
        },
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda current, **_kwargs: (
            {
                "uid": os.getuid(), "ppid": missing_parent,
                "pgid": 9001, "sid": 9001, "process_name": "git",
            }
            if current == pid else None
        ),
    )
    candidate_ids = {os.path.abspath(home): home.name for home in (home_a, home_b)}
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home_a, home_b], census_diagnostics=diagnostics,
        candidate_home_ids=candidate_ids,
    )

    assert result == {
        os.path.abspath(home_a): (False, "lsof_unknown"),
        os.path.abspath(home_b): (False, "lsof_unknown"),
    }
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "unresolved_process_ancestry"


def test_native_root_setuid_child_of_ledger_worker_blocks_only_its_home(
    tmp_path: Path, monkeypatch,
) -> None:
    worker_home = tmp_path / "root-child-worker-home"
    unrelated_home = tmp_path / "root-child-unrelated-home"
    worker_home.mkdir(mode=0o700)
    unrelated_home.mkdir(mode=0o700)
    child_pid, worker_pid = 5002, 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(child_pid,), executable="/usr/bin/sudo",
        uids={child_pid: 0}, parent_pids={child_pid: worker_pid},
        process_groups={child_pid: 9002}, sessions={child_pid: 9002},
        all_uids=True,
    )
    worker = {
        "dispatch_id": worker_home.name, "engine": "codex", "state": "running",
        "worker_pid": worker_pid,
        "worker_identity": {"pid": worker_pid, "start_token": "darwin:0:0"},
        "worker_pgid": worker_pid, "codex_home": str(worker_home),
    }
    homes = [worker_home, unrelated_home]
    candidate_ids = {os.path.abspath(home): home.name for home in homes}
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        homes, census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index([worker]),
        candidate_home_ids=candidate_ids,
    )

    assert result[os.path.abspath(worker_home)] == (False, "lsof_unknown")
    assert result[os.path.abspath(unrelated_home)] == (True, "")
    assert diagnostics["process_failure_details"][0]["attribution"] == (
        "dispatch_worker_ancestry"
    )


def test_native_root_child_with_zero_session_is_found_by_parent_chain(
    tmp_path: Path, monkeypatch,
) -> None:
    worker_home = tmp_path / "root-session-worker-home"
    unrelated_home = tmp_path / "root-session-unrelated-home"
    worker_home.mkdir(mode=0o700)
    unrelated_home.mkdir(mode=0o700)
    child_pid, worker_pid = 5003, 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(child_pid,), executable="/usr/bin/sudo",
        uids={child_pid: 0}, parent_pids={child_pid: worker_pid},
        process_groups={child_pid: 9003}, sessions={child_pid: 0},
        all_uids=True,
    )
    worker = {
        "dispatch_id": worker_home.name, "engine": "codex", "state": "running",
        "worker_pid": worker_pid,
        "worker_identity": {"pid": worker_pid, "start_token": "darwin:0:0"},
        "worker_pgid": worker_pid, "worker_sid": "0",
        "codex_home": str(worker_home),
    }
    homes = [worker_home, unrelated_home]
    candidate_ids = {os.path.abspath(home): home.name for home in homes}
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        homes, census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index([worker]),
        candidate_home_ids=candidate_ids,
    )

    assert result[os.path.abspath(worker_home)] == (False, "lsof_unknown")
    assert result[os.path.abspath(unrelated_home)] == (True, "")


def test_native_zero_session_does_not_make_foreign_process_ambiguous(
    tmp_path: Path, monkeypatch,
) -> None:
    worker_homes = [tmp_path / "worker-a-home", tmp_path / "worker-b-home"]
    unrelated_home = tmp_path / "unrelated-zero-session-home"
    for home in [*worker_homes, unrelated_home]:
        home.mkdir(mode=0o700)
    pid = 7001
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable="/System/Library/daemon",
        bsd_info_error=errno.EPERM, table_error=errno.EPERM,
        all_uids=True,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": 277, "ppid": 1, "pgid": 9999, "sid": 0,
            "process_name": "launchd-child",
        },
    )
    workers = [
        {
            "dispatch_id": home.name, "engine": "codex", "state": "running",
            "worker_pid": 4242 + index,
            "worker_identity": {
                "pid": 4242 + index, "start_token": f"worker-{index}",
            },
            "worker_pgid": 4242 + index, "worker_sid": "0",
            "codex_home": str(home),
        }
        for index, home in enumerate(worker_homes)
    ]
    homes = [*worker_homes, unrelated_home]
    candidate_ids = {os.path.abspath(home): home.name for home in homes}
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        homes, census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index(workers),
        candidate_home_ids=candidate_ids,
    )

    assert result == {os.path.abspath(home): (True, "") for home in homes}
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "other_uid_not_dispatch_worker"
    assert detail["blocked_home_names"] == []
    assert diagnostics["process_failures"] == {"EPERM": 1}


def test_native_root_platform_daemon_with_launchd_ancestry_is_clear(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "root-launchd-daemon-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, pids=(7000,), executable="/usr/bin/login",
        uids={7000: 0}, parent_pids={7000: 1}, all_uids=True,
    )

    result = reaper._legacy_scratch_process_snapshot(
        [home], candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")


def test_native_captured_launchd_child_ps_lines_are_unblocked(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "captured-launchd-child-home"
    home.mkdir(mode=0o700)
    pids = (3057, 99885)
    captured = {
        3057: "3057 277 1 3057 0 02-00:32:21 ...\n",
        99885: "99885 235 1 99885 0 02-00:32:54 ...\n",
    }
    identity_reader = reaper._process_ps_identity
    _install_fake_darwin_process_census(
        monkeypatch, pids=pids, table_errors={pid: errno.EPERM for pid in pids},
        bsd_info_error_sequences={pid: (errno.EPERM,) for pid in pids},
        all_uids=True,
    )
    monkeypatch.setattr(reaper, "_process_ps_identity", identity_reader)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)

    def run_ps(argv, **kwargs):
        pid = int(argv[2])
        return subprocess.CompletedProcess(argv, 0, stdout=captured[pid], stderr="")

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", run_ps)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")
    assert diagnostics["process_failures"] == {"EPERM": 2}
    assert all(
        detail["blocked_home_names"] == []
        for detail in diagnostics["process_failure_details"]
    )


def test_native_ps_timeouts_are_reported_separately_from_unknown_ancestry(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "ps-timeout-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex", bsd_info_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        reaper, "_process_ps_identity", lambda *_args, **_kwargs: {"_ps_timeout": True},
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    assert diagnostics["process_failures"] == {"ps_timeout": 1}
    detail, = diagnostics["process_failure_details"]
    assert detail["reason"] == "ps_timeout"
    assert detail["attribution"] == "process_ps_timeout"


def test_native_root_processes_do_not_block_private_dispatch_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "root-processes-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, pids=(35134, 1),
        executables={35134: "/usr/bin/login", 1: "/sbin/launchd"},
        process_names={35134: "login", 1: "launchd"},
        uids={35134: 0, 1: 0}, parent_pids={1: 0},
        table_errors={35134: errno.EPERM, 1: errno.EPERM}, all_uids=True,
    )

    result = reaper._legacy_scratch_process_snapshot(
        [home], candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")


def test_native_unreadable_same_uid_unknown_attribution_still_blocks_and_logs(
    tmp_path: Path, monkeypatch,
) -> None:
    home_a = tmp_path / "same-uid-unknown-a"
    home_b = tmp_path / "same-uid-unknown-b"
    home_a.mkdir(mode=0o700)
    home_b.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex", bsd_info_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {"uid": os.getuid(), "process_name": "codex"},
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home_a, home_b], census_diagnostics=diagnostics,
        candidate_home_ids={
            os.path.abspath(home_a): home_a.name,
            os.path.abspath(home_b): home_b.name,
        },
    )

    assert result == {
        os.path.abspath(home_a): (False, "lsof_unknown"),
        os.path.abspath(home_b): (False, "lsof_unknown"),
    }
    detail, = diagnostics["process_failure_details"]
    assert (detail["pid"], detail["uid"], detail["process_name"]) == (
        4242, os.getuid(), "codex",
    )
    assert detail["blocked_home_names"] == [home_a.name, home_b.name]


def test_native_esrch_is_not_a_home_blocker(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "esrch-is-exited-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(monkeypatch, bsd_info_error=errno.ESRCH)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")
    assert diagnostics["process_failures"] == {"exited": 1}
    assert diagnostics["exited_before_read_pids"] == [4242]
    assert diagnostics["last_unidentified_pids"] == [4242]


def test_live_dispatch_persistent_eperm_blocks_candidates_and_home_is_ineligible(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    homes.mkdir(mode=0o700)
    live_home = homes / "live-worker"
    unrelated_home = homes / "old-home"
    live_home.mkdir(mode=0o700)
    unrelated_home.mkdir(mode=0o700)
    record = {
        "dispatch_id": live_home.name, "engine": "codex", "state": "running",
        "worker_pid": 4242, "worker_identity": {"pid": 4242, "start_token": "fixture"},
        "worker_cwd": str(tmp_path / "worktrees" / "live-worker"),
        "codex_home": str(live_home),
        "codex_home_owner_dispatch_id": live_home.name,
    }
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/codex", bsd_info_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper, "_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {"uid": os.getuid(), "process_name": "codex"},
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    workers = reaper._dispatch_worker_home_index([record])
    candidate_ids = {
        os.path.abspath(live_home): live_home.name,
        os.path.abspath(unrelated_home): unrelated_home.name,
    }
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [live_home, unrelated_home], dispatch_workers=workers,
        census_diagnostics=diagnostics,
        candidate_home_ids=candidate_ids,
    )
    gate = reaper._codex_home_eligibility(
        live_home, records=[record], by_id={live_home.name: record},
        records_complete=True, now=NOW, identity_probe=_dead,
        dispatch_dir=tmp_path, cwd_snapshot=[], open_snapshot=result,
        live_home_ids={live_home.name}, scan_tree=False,
    )

    assert result[os.path.abspath(live_home)] == (False, "lsof_unknown")
    assert result[os.path.abspath(unrelated_home)] == (True, "")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "dispatch_worker_ancestry"
    assert detail["blocked_home_names"] == [live_home.name]
    assert not gate["eligible"]


def test_terminal_dispatch_pid_reuse_does_not_attribute_or_block_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "terminal-reused-worker-home"
    home.mkdir(mode=0o700)
    pid = 3057
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable="/System/Library/daemon",
        bsd_info_error=errno.EPERM, all_uids=True,
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": 277, "ppid": 1, "pgid": pid, "sid": 0,
            "process_name": "reused-system-process",
        },
    )
    monkeypatch.setattr(
        reaper.goalflight_compat, "process_start_identity",
        lambda _pid: {"pid": pid, "start_token": "reused-generation"},
    )
    terminal_record = {
        "dispatch_id": "finished-dispatch", "engine": "codex", "state": "blocked",
        "worker_pid": pid, "worker_pgid": str(pid),
        "worker_identity": {"pid": pid}, "codex_home": str(home),
    }
    workers = reaper._dispatch_worker_home_index([terminal_record])
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics, dispatch_workers=workers,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert workers == {}
    assert result[os.path.abspath(home)] == (True, "")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "other_uid_not_dispatch_worker"
    assert detail["blocked_home_names"] == []


def test_live_dispatch_pid_mismatch_does_not_claim_reused_process(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "live-reused-worker-home"
    home.mkdir(mode=0o700)
    pid = 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable="/System/Library/daemon",
        bsd_info_error=errno.EPERM, all_uids=True,
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": 277, "ppid": 1, "pgid": pid, "sid": 0,
            "process_name": "reused-system-process",
        },
    )
    monkeypatch.setattr(
        reaper.goalflight_compat, "process_start_identity",
        lambda _pid: {"pid": pid, "start_token": "current-generation"},
    )
    live_record = {
        "dispatch_id": home.name, "engine": "codex", "state": "running",
        "worker_pid": pid, "worker_pgid": str(pid),
        "worker_identity": {"pid": pid, "start_token": "old-generation"},
        "codex_home": str(home),
    }
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index([live_record]),
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, "")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "other_uid_not_dispatch_worker"
    assert detail["blocked_home_names"] == []


def test_live_pid_only_dispatch_record_remains_ambiguous(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "live-pid-only-worker-home"
    home.mkdir(mode=0o700)
    pid = 4242
    _install_fake_darwin_process_census(
        monkeypatch, pids=(pid,), executable="/System/Library/daemon",
        bsd_info_error=errno.EPERM, all_uids=True,
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(
        reaper, "_process_ps_identity",
        lambda _pid, **_kwargs: {
            "uid": 277, "ppid": 1, "pgid": pid, "sid": 0,
            "process_name": "unidentified-process",
        },
    )
    live_record = {
        "dispatch_id": home.name, "engine": "codex", "state": "running",
        "worker_pid": pid, "worker_pgid": str(pid),
        "worker_identity": {"pid": pid}, "codex_home": str(home),
    }
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        dispatch_workers=reaper._dispatch_worker_home_index([live_record]),
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")
    detail, = diagnostics["process_failure_details"]
    assert detail["attribution"] == "unresolved_process_ancestry"
    assert detail["blocked_home_names"] == [home.name]


@pytest.mark.parametrize(
    ("pids", "parent_pids", "agent_pid"),
    [
        ((4242, 5000), {5000: 4242}, 5000),
        ((4242, 5000, 5001), {5000: 4242, 5001: 5000}, 5001),
    ],
)
def test_native_platform_eperm_from_worker_process_tree_keeps_home(
    tmp_path: Path, monkeypatch, pids, parent_pids, agent_pid,
) -> None:
    home = tmp_path / "worker-descendant-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, pids=pids, parent_pids=parent_pids,
        executables={agent_pid: "/System/Library/CoreServices/diagnosticd"},
        table_errors={agent_pid: errno.EPERM},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failures"] == {"EPERM": 1}
    assert diagnostics["unknown_path_count"] == 1
    detail, = diagnostics["process_failure_details"]
    assert detail["pid"] == agent_pid
    assert detail["ppid"] == parent_pids[agent_pid]


def test_native_null_executable_short_read_still_alive_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "null-executable-live-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, fd_error=errno.EIO,
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failures"] == {"short_read": 1}
    assert diagnostics["process_failure_details"][0]["proc_pidpath"] is None


def test_native_short_fd_read_stays_unknown_with_readable_unrelated_environment(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "crashpad-like-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, fd_error=errno.EIO,
        environments={4242: {"PATH": "/usr/bin", "TMPDIR": "/tmp"}},
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["unknown_path_count"] == 1


def test_native_partial_fd_table_read_keeps_home_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "partial-fd-table-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, table_short_bytes=1,
        environments={4242: {"PATH": "/usr/bin", "TMPDIR": "/tmp"}},
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failures"] == {"short_read": 1}
    assert diagnostics["unknown_path_count"] == 1


def test_native_apple_platform_eperm_requires_eligibility_evidence(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "apple-platform-no-eligibility-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/bin/diagnosticd",
        table_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)

    with pytest.raises(AssertionError, match="eligibility was not supplied"):
        reaper._legacy_scratch_process_snapshot(
            [home], eligible_for_platform_eperm=None,
        )


def test_native_eperm_under_non_sip_path_is_not_exempt(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "non-sip-platform-lookalike-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/local/bin/diagnosticd",
        table_error=errno.EPERM, parent_pids={4242: 1},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    monkeypatch.setattr(reaper.goalflight_compat, "process_start_identity", lambda _pid: None)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)

    result = reaper._legacy_scratch_process_snapshot(
        [home], eligible_for_platform_eperm=True,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")


def test_native_unreadable_process_environment_taints_only_named_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home_a = tmp_path / "home-a"
    home_b = tmp_path / "home-b"
    home_a.mkdir()
    home_b.mkdir()
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, fd_error=errno.EIO,
        environments={4242: {"CODEX_HOME": str(home_a)}},
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home_a, home_b], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home_a)] == (False, "lsof_unknown"), diagnostics
    assert result[os.path.abspath(home_b)] == (True, ""), diagnostics
    detail, = diagnostics["process_failure_details"]
    assert detail["environment_variable_names"] == ["CODEX_HOME"]
    assert detail["environment_home_names"] == [home_a.name]


def test_native_worker_descendant_without_home_pointer_taints_all_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    home_a = tmp_path / "worker-root-home"
    home_b = tmp_path / "other-home"
    home_a.mkdir()
    home_b.mkdir()
    _install_fake_darwin_process_census(
        monkeypatch, pids=(4242, 5000), parent_pids={5000: 4242},
        table_errors={5000: errno.EIO},
        environments={
            4242: {"CODEX_HOME": str(home_a)},
            5000: {"PATH": "/usr/bin"},
        },
    )

    result = reaper._legacy_scratch_process_snapshot([home_a, home_b])

    assert result[os.path.abspath(home_a)] == (False, "lsof_unknown")
    assert result[os.path.abspath(home_b)] == (True, "")


def test_native_unreadable_environment_nonplatform_process_taints_all_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    home_a = tmp_path / "unknown-a"
    home_b = tmp_path / "unknown-b"
    home_a.mkdir()
    home_b.mkdir()
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, fd_error=errno.EIO,
        environments={4242: None},
    )

    result = reaper._legacy_scratch_process_snapshot([home_a, home_b])

    assert result[os.path.abspath(home_a)] == (False, "lsof_unknown")
    assert result[os.path.abspath(home_b)] == (False, "lsof_unknown")


def test_native_platform_agent_with_unreadable_environment_is_exempt(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "launchd-agent-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/System/Library/CoreServices/agent",
        table_error=errno.EPERM, parent_pids={4242: 1},
        environments={4242: None},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        eligible_for_platform_eperm=True,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {"apple_platform_eperm": 1}


def test_native_apple_platform_eperm_eligibility_is_per_home(
    tmp_path: Path, monkeypatch,
) -> None:
    eligible_home = tmp_path / "eligible-apple-eperm-home"
    ineligible_home = tmp_path / "ineligible-apple-eperm-home"
    eligible_home.mkdir(mode=0o700)
    ineligible_home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/usr/libexec/diagnosticd",
        table_error=errno.EPERM, parent_pids={4242: 1},
        environments={4242: {"PATH": "/usr/bin"}},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    paths = [eligible_home, ineligible_home]
    eligibility = {
        os.path.abspath(eligible_home): True,
        os.path.abspath(ineligible_home): False,
    }

    result = reaper._legacy_scratch_process_snapshot(
        paths, eligible_for_platform_eperm=eligibility,
    )

    assert result[os.path.abspath(eligible_home)] == (True, "")
    assert result[os.path.abspath(ineligible_home)] == (False, "lsof_unknown")


def test_native_nonplatform_eperm_keeps_home_even_with_unrelated_environment(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "identity-unreadable-nonplatform-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/Applications/vendor-agent",
        table_error=errno.EPERM, parent_pids={4242: 1},
        environments={4242: {"PATH": "/usr/bin"}},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    monkeypatch.setattr(reaper.goalflight_compat, "process_start_identity", lambda _pid: None)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failures"] == {"EPERM": 1}


def test_native_nonplatform_eperm_with_unreadable_environment_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "reparented-helper-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/opt/homebrew/bin/git",
        table_error=errno.EPERM, parent_pids={4242: 1},
        environments={4242: None},
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)

    result = reaper._legacy_scratch_process_snapshot([home])

    assert result[os.path.abspath(home)] == (False, "lsof_unknown")


def test_native_null_executable_zombie_does_not_taint_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "null-executable-zombie-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, fd_error=errno.EIO, statuses={4242: 5},
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {"exited": 1}
    assert diagnostics["unknown_path_count"] == 0


def test_native_platform_eperm_with_unreadable_parent_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "unreadable-parent-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/System/Library/CoreServices/diagnosticd",
        table_error=errno.EPERM, bsd_info_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_unknown"), diagnostics
    assert diagnostics["process_failures"] == {"EPERM": 1}
    assert diagnostics["unknown_path_count"] == 1


def test_native_process_proven_exited_does_not_taint_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "exited-process-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, bsd_info_error=errno.ESRCH,
    )

    def exited(_pid, _signal):
        raise ProcessLookupError

    monkeypatch.setattr(reaper.os, "kill", exited)
    diagnostics = {}
    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, "")
    assert diagnostics["process_failures"] == {"exited": 1}
    assert diagnostics["exited_before_read_pids"] == [4242]


@pytest.mark.parametrize("failure", ["fd_table", "cwd"])
def test_native_esrch_read_is_not_a_home_blocker(
    tmp_path: Path, monkeypatch, failure: str,
) -> None:
    home = tmp_path / "esrch-process-home"
    home.mkdir(mode=0o700)
    options = {"executable": None}
    if failure == "fd_table":
        options["table_error"] = errno.ESRCH
    elif failure == "cwd":
        options["cwd_error"] = errno.ESRCH
    _install_fake_darwin_process_census(monkeypatch, **options)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {"exited": 1}
    assert diagnostics["exited_before_read_pids"] == [4242]
    assert diagnostics["unknown_path_count"] == 0


def test_native_executable_esrch_still_reads_cwd_and_fd_table(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "null-textvp-live-home"
    home.mkdir(mode=0o700)
    fd_reads = _install_fake_darwin_process_census(
        monkeypatch, executable=None, executable_errors={4242: errno.ESRCH},
        cwd=str(home), descriptors=((10, 1),),
    )

    diagnostics = {}
    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_hit")
    assert fd_reads == [10]
    assert diagnostics["last_exited_before_read_pids"] == []


def test_native_fd_esrch_for_zombie_is_clear(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "zombie-fd-esrch-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable=None, table_error=errno.ESRCH,
        sysctl_statuses={4242: 5},
    )
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["process_failures"] == {"exited": 1}


def _batch_removal_candidate(home: Path) -> dict[str, object]:
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    return {
        "home": home, "snapshot": reaper._tree_snapshot(home),
        "dispatch_id": home.name, "dispatch_dir": home.parent / "dispatch",
        "now": NOW,
        "minimum_age": reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        "awake_age_seconds": reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        "eligible_for_platform_eperm": False,
    }


def test_final_home_batch_censuses_once_and_restores_only_open_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes_dir_parent = homes.parent
    homes_dir_parent.chmod(0o700)
    dispatch = homes.parent / "dispatch"
    dispatch.mkdir()
    candidates = []
    for name in (
        "batch-open-home", "batch-unknown-home", "batch-clear-home",
        "batch-clear-home-2",
    ):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old state")
        candidates.append(_batch_removal_candidate(home))
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    census_calls = 0

    def census(paths, *, census_diagnostics=None, **_kwargs):
        nonlocal census_calls
        census_calls += 1
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = []
        result = {os.path.abspath(path): (True, "") for path in paths}
        for path in paths:
            if ".reaping-batch-open-home-" in str(path):
                result[os.path.abspath(path)] = (False, "lsof_hit")
            elif ".reaping-batch-unknown-home-" in str(path):
                result[os.path.abspath(path)] = (False, "lsof_unknown")
        return result

    monkeypatch.setattr(reaper, "_home_process_snapshot", census)
    diagnostics: dict[str, object] = {}
    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=None,
        census_diagnostics=diagnostics, quarantine_paths=[],
    )

    assert outcomes == [
        (False, "open_file"), (False, "lsof_unknown"), (True, ""), (True, ""),
    ]
    assert census_calls == 1
    assert diagnostics["final_census_calls"] == 1
    assert diagnostics["final_census_homes"] == 4
    assert (homes / "batch-open-home" / "state.sqlite").exists()
    assert (homes / "batch-unknown-home" / "state.sqlite").exists()
    assert not (homes / "batch-clear-home").exists()
    assert not (homes / "batch-clear-home-2").exists()


def test_final_home_batch_keeps_all_when_census_failure_is_unattributed(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    dispatch = homes.parent / "dispatch"
    dispatch.mkdir()
    candidates = []
    for name in ("batch-unknown-home", "batch-unknown-home-2"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old state")
        candidates.append(_batch_removal_candidate(home))
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)

    def unknown_census(paths, *, census_diagnostics=None, **_kwargs):
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = []
        return {os.path.abspath(path): (False, "lsof_unknown") for path in paths}

    monkeypatch.setattr(reaper, "_home_process_snapshot", unknown_census)
    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=None,
        census_diagnostics={}, quarantine_paths=[],
    )

    assert outcomes == [(False, "lsof_unknown"), (False, "lsof_unknown")]
    assert all((homes / candidate["home"].name).is_dir() for candidate in candidates)


def test_final_home_batch_deadline_restores_every_quarantined_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    (homes.parent).chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    candidates = []
    for name in ("batch-deadline-home", "batch-deadline-home-2"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old state")
        candidates.append(_batch_removal_candidate(home))
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    deadline = time.monotonic() + 0.5

    def finish_after_deadline(paths, *, census_diagnostics=None, **_kwargs):
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = []
        time.sleep(max(0.0, deadline - time.monotonic() + 0.01))
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_home_process_snapshot", finish_after_deadline)
    diagnostics: dict[str, object] = {}
    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=deadline,
        census_diagnostics=diagnostics, quarantine_paths=[],
    )

    assert outcomes == [(False, "sweep_deadline"), (False, "sweep_deadline")]
    assert all(candidate["home"].is_dir() for candidate in candidates)
    assert diagnostics["final_census_calls"] == 1


def test_final_home_batch_deadline_during_staging_restores_staged_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    candidates = []
    for name in ("staging-deadline-home", "staging-deadline-home-2"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old")
        candidates.append(_batch_removal_candidate(home))

    clock = [1.0]
    deadline = 2.0
    real_snapshot = reaper._tree_snapshot

    def advance_after_first_snapshot(*args, **kwargs):
        result = real_snapshot(*args, **kwargs)
        clock[0] = 3.0
        return result

    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reaper, "_tree_snapshot", advance_after_first_snapshot)
    real_rename = reaper.os.rename

    def fail_restore(source, destination):
        if Path(source).name.startswith(".reaping-staging-deadline-home-"):
            raise PermissionError("simulated restore denial")
        return real_rename(source, destination)

    monkeypatch.setattr(reaper.os, "rename", fail_restore)
    diagnostics: dict[str, object] = {}
    quarantine_paths: list[str] = []
    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=deadline,
        census_diagnostics=diagnostics, quarantine_paths=quarantine_paths,
    )

    assert outcomes == [
        (False, "quarantine_restore_failed:PermissionError"),
        (False, "sweep_deadline"),
    ]
    assert not candidates[0]["home"].exists()
    assert Path(quarantine_paths[0]).is_dir()
    assert candidates[1]["home"].is_dir()
    assert diagnostics.get("final_census_calls", 0) == 0


def test_final_home_batch_rename_interrupt_reports_quarantine_on_restore_failure(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    home = homes / "interrupt-after-rename"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    candidate = _batch_removal_candidate(home)
    real_rename = reaper.os.rename
    rename_calls = 0

    def interrupt_after_quarantine(source, destination):
        nonlocal rename_calls
        rename_calls += 1
        if rename_calls == 1:
            real_rename(source, destination)
            raise KeyboardInterrupt("between rename and state update")
        raise PermissionError("restore denied")

    monkeypatch.setattr(reaper.os, "rename", interrupt_after_quarantine)
    diagnostics = {}
    quarantine_paths: list[str] = []
    with pytest.raises(KeyboardInterrupt):
        reaper._quarantine_and_remove_home_batch(
            [candidate], homes_dir=homes, deadline=None,
            census_diagnostics=diagnostics, quarantine_paths=quarantine_paths,
        )

    assert len(quarantine_paths) == 1
    assert Path(quarantine_paths[0]).is_dir()
    assert diagnostics["batch_cleanup_errors"][0].endswith("PermissionError: restore denied")
    stderr = capsys.readouterr().err
    assert quarantine_paths[0] in stderr
    assert "restore denied" in stderr


def test_final_home_batch_reports_baseexception_during_finalize_restore(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    (homes.parent / "dispatch").mkdir()
    home = homes / "interrupt-during-restore"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    candidate = _batch_removal_candidate(home)
    real_rename = reaper.os.rename

    def interrupt_restore(source, destination):
        if Path(source).name.startswith(".reaping-"):
            raise KeyboardInterrupt("restore interrupted")
        return real_rename(source, destination)

    monkeypatch.setattr(reaper.os, "rename", interrupt_restore)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(
        reaper, "_home_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (False, "lsof_hit") for path in paths},
    )
    diagnostics = {}
    quarantine_paths: list[str] = []
    with pytest.raises(KeyboardInterrupt, match="restore interrupted"):
        reaper._quarantine_and_remove_home_batch(
            [candidate], homes_dir=homes, deadline=None,
            census_diagnostics=diagnostics, quarantine_paths=quarantine_paths,
        )

    assert quarantine_paths and Path(quarantine_paths[0]).is_dir()
    stderr = capsys.readouterr().err
    assert quarantine_paths[0] in stderr
    assert "restore interrupted" in stderr


def test_sweep_hands_each_phase_its_bounded_slice(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    (project / ".git").mkdir(parents=True)
    import goalflight_seat_dedupe
    import goalflight_worktree_gc
    import goalflight_worktree_pool
    events: list[tuple[str, float, float]] = []
    clock = [1000.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        reaper.time, "sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})

    def consume_home_share(**kwargs):
        home_deadline = kwargs["deadline"]
        started = time.monotonic()
        time.sleep(max(0.0, home_deadline - time.monotonic()))
        events.append(("home", started, home_deadline))
        return {"deadline_skipped": ["home remainder"]}

    monkeypatch.setattr(reaper, "_run_dispatch_retention", consume_home_share)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )

    def run_read_only(_root, *, deadline, **_kwargs):
        started = time.monotonic()
        time.sleep(max(0.0, deadline - time.monotonic()) + 0.05)
        events.append(("read-only", started, deadline))

    def run_gc(_argv, *, deadline, **_kwargs):
        events.append(("gc", time.monotonic(), deadline))
        clock[0] = deadline
        return 0

    def run_dedupe(_roots, *, deadline, **_kwargs):
        events.append(("dedupe", time.monotonic(), deadline))
        clock[0] = deadline
        return {
            "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
            "errors": [], "skip_counts": {},
        }

    monkeypatch.setattr(goalflight_worktree_pool, "reap_read_only_worktrees", run_read_only)
    monkeypatch.setattr(goalflight_worktree_gc, "main", run_gc)
    monkeypatch.setattr(goalflight_seat_dedupe, "_dedupe_pools", run_dedupe)
    monkeypatch.setattr(reaper, "_prune_remint_archive_fleet", lambda *_args, **_kwargs: 0)
    monkeypatch.setattr(reaper, "_prune_task_store_snapshots", lambda: 0)
    sweep_deadline = clock[0] + 900.0
    reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        dispatch_gc_apply=True, deadline=sweep_deadline,
    )

    assert [name for name, _started, _deadline in events] == [
        "home", "read-only", "dedupe", "gc",
    ]
    assert events[0][1:] == (1000.0, 1585.0)
    assert events[1][1:] == (1585.0, 1675.0)
    assert events[2][1:] == (1675.05, 1765.05)
    assert events[3][1:] == (1765.05, 1885.05)
    assert events[2][2] - events[2][1] == reaper._SWEEP_DEDUPE_SLICE_SECONDS
    assert events[3][1] == events[2][2]
    assert events[3][2] == min(
        events[3][1] + reaper._SWEEP_GC_REMINT_SLICE_SECONDS,
        sweep_deadline,
    )
    assert clock[0] == events[3][2]


def test_sweep_reports_gc_skipped_when_read_only_uses_remaining_budget(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    project = tmp_path / "project"
    (project / ".git").mkdir(parents=True)
    import goalflight_worktree_gc
    import goalflight_worktree_pool
    monkeypatch.setattr(reaper, "_project_roots", lambda _records, _errors, **_kwargs: {project})
    monkeypatch.setattr(
        reaper, "_run_dispatch_retention",
        lambda **_kwargs: {"deadline_skipped": []},
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    sweep_deadline = time.monotonic() + 0.5

    def run_read_only(_root, *, deadline, **_kwargs):
        time.sleep(max(0.0, sweep_deadline - time.monotonic()) + 0.02)

    gc_calls = []
    monkeypatch.setattr(goalflight_worktree_pool, "reap_read_only_worktrees", run_read_only)
    monkeypatch.setattr(
        goalflight_worktree_gc, "main", lambda *_args, **_kwargs: gc_calls.append(1) or 0,
    )
    report = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
        dispatch_gc_apply=True, deadline=sweep_deadline,
    )

    assert not gc_calls
    assert "worktree GC (no time remains at phase start)" in report["deadline_skipped"]


@pytest.mark.parametrize("deadline_during_census", [False, True])
def test_final_home_batch_preserves_privacy_outcome_across_batch_exit(
    tmp_path: Path, monkeypatch, deadline_during_census: bool,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    dispatch = homes.parent / "dispatch"
    dispatch.mkdir()
    candidates = []
    for name in ("privacy-batch-a", "privacy-batch-b"):
        home = homes / name
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old")
        candidates.append(_batch_removal_candidate(home) | {"dispatch_dir": dispatch})

    real_private = reaper._private_codex_home

    def privacy_fails_after_a_rename(homes_dir, path):
        if ".reaping-privacy-batch-a-" in path.name:
            return False
        return real_private(homes_dir, path)

    monkeypatch.setattr(reaper, "_private_codex_home", privacy_fails_after_a_rename)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    clock = [1.0]
    deadline = 2.0 if deadline_during_census else None
    if deadline_during_census:
        monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def census(paths, *, census_diagnostics=None, **_kwargs):
        if census_diagnostics is not None:
            census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
            census_diagnostics["last_exited_before_read_pids"] = []
        if deadline_during_census:
            clock[0] = 3.0
            return {os.path.abspath(path): (True, "") for path in paths}
        raise RuntimeError("simulated census failure")

    monkeypatch.setattr(reaper, "_home_process_snapshot", census)
    quarantine_paths: list[str] = []
    outcomes = reaper._quarantine_and_remove_home_batch(
        candidates, homes_dir=homes, deadline=deadline,
        census_diagnostics={}, quarantine_paths=quarantine_paths,
    )

    assert outcomes[0] == (False, "homes_root_not_private")
    assert outcomes[1] == (
        False, "sweep_deadline" if deadline_during_census else "unreadable",
    )
    assert len(quarantine_paths) == 1
    assert Path(quarantine_paths[0]).name.startswith(".reaping-privacy-batch-a-")
    assert Path(quarantine_paths[0]).is_dir()
    assert not candidates[0]["home"].exists()
    assert candidates[1]["home"].is_dir()


def test_final_home_batch_preserves_quarantine_when_privacy_changes_at_delete(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    homes.parent.chmod(0o700)
    dispatch = homes.parent / "dispatch"
    dispatch.mkdir()
    home = homes / "privacy-race-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    candidate = _batch_removal_candidate(home)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False)
    monkeypatch.setattr(
        reaper, "_home_process_snapshot",
        lambda paths, *, census_diagnostics=None, **_kwargs: (
            census_diagnostics.update(calls=1, last_exited_before_read_pids=[])
            if census_diagnostics is not None else None
        ) or {os.path.abspath(path): (True, "") for path in paths},
    )
    quarantine_paths: list[str] = []

    def privacy_changes_before_delete(path, _kind, **kwargs):
        homes.parent.chmod(0o755)
        assert not kwargs["before_delete"]()
        return False

    monkeypatch.setattr(reaper, "_delete_artifact", privacy_changes_before_delete)
    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=None,
        census_diagnostics={}, quarantine_paths=quarantine_paths,
    )

    assert outcomes == [(False, "homes_root_not_private")]
    assert not home.exists()
    assert len(quarantine_paths) == 1
    assert Path(quarantine_paths[0]).is_dir()


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_real_child_holding_home_cwd_and_fd_is_seen_by_system_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    home = homes / "real-child-open-home"
    home.mkdir(mode=0o700)
    open_file = home / "state.sqlite"
    open_file.write_bytes(b"state")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    snapshot = reaper._tree_snapshot(home)
    script = (
        "import os, sys; os.chdir(sys.argv[1]); f=open(sys.argv[2], 'rb'); "
        "print('ready', flush=True); sys.stdin.readline()"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", script, str(home), str(open_file)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        import goalflight_worktree_pool
        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
        )
        diagnostics = {}
        removed, reason = reaper._quarantine_and_remove_home(
            home, dispatch_id=home.name, homes_dir=homes,
            dispatch_dir=dispatch, snapshot=snapshot, now=NOW,
            deadline=None, census_diagnostics=diagnostics,
        )
        assert diagnostics["backend"] == "system_lsof"
        assert not removed
        assert reason == "open_file"
        assert home.is_dir()
    finally:
        if child.stdin is not None:
            child.stdin.write("exit\n")
            child.stdin.flush()
            child.stdin.close()
        child.wait(timeout=5)


def _control_native_pid_list(
    monkeypatch, child: subprocess.Popen, *, exit_after_first_list: bool,
    always_list_child: bool = False,
) -> None:
    real_cdll = reaper.ctypes.CDLL
    list_calls = 0

    class FunctionProxy:
        def __init__(self, function):
            self.function = function

        @property
        def argtypes(self):
            return self.function.argtypes

        @argtypes.setter
        def argtypes(self, value):
            self.function.argtypes = value

        @property
        def restype(self):
            return self.function.restype

        @restype.setter
        def restype(self, value):
            self.function.restype = value

        def __call__(self, *args):
            nonlocal list_calls
            self.function(*args)
            list_calls += 1
            if always_list_child:
                listed_pid = child.pid
            elif list_calls == 1:
                if exit_after_first_list:
                    assert child.stdin is not None and child.stdout is not None
                    child.stdin.write("exit\n")
                    child.stdin.flush()
                    reaper_thread = threading.Thread(target=child.wait, daemon=True)
                    reaper_thread.start()
                    completion = child.stdout.readline().strip()
                    assert completion in {"", "done"}
                    reaper_thread.join(timeout=5)
                    assert not reaper_thread.is_alive()
                listed_pid = child.pid
            elif list_calls == 2:
                # The bounded reaper check must observe that the child has
                # left the process table before the second census starts.
                listed_pid = 0
            else:
                listed_pid = os.getpid()
            output = ctypes.cast(args[2], ctypes.POINTER(ctypes.c_int))
            output[0] = listed_pid
            return ctypes.sizeof(ctypes.c_int)

    class LibprocProxy:
        def __init__(self, library):
            self.library = library
            self.proc_listpids = FunctionProxy(library.proc_listpids)

        def __getattr__(self, name):
            return getattr(self.library, name)

    def load_library(path, *args, **kwargs):
        library = real_cdll(path, *args, **kwargs)
        if path == "/usr/lib/libproc.dylib":
            return LibprocProxy(library)
        return library

    monkeypatch.setattr(reaper.ctypes, "CDLL", load_library)


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_real_child_exit_write_during_final_census_keeps_home_after_rewalk(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    home = homes / "real-exit-write-home"
    home.mkdir(mode=0o700)
    state = home / "state.sqlite"
    state.write_bytes(b"old")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    original_snapshot = reaper._tree_snapshot(home)
    script = (
        "import os, sys; f=open(sys.argv[1], 'r+b', buffering=0); "
        "print('ready', flush=True); sys.stdin.readline(); f.seek(0); "
        "f.truncate(); f.write(b'flushed'); os.fsync(f.fileno()); "
        "print('done', flush=True)"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", script, str(state)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "ready"
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    def snapshot_during_exit(command, **kwargs):
        child.stdin.write("exit\n")
        child.stdin.flush()
        child.wait(timeout=5)
        return subprocess.CompletedProcess(command, 0, "p1\nn/usr/bin/test\n", "")
    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot_during_exit)
    diagnostics = {}
    try:
        removed, reason = reaper._quarantine_and_remove_home(
            home, dispatch_id=home.name, homes_dir=homes,
            dispatch_dir=dispatch, snapshot=original_snapshot, now=NOW,
            deadline=None, census_diagnostics=diagnostics,
        )
    finally:
        if child.poll() is None:
            if child.stdin is not None:
                child.stdin.write("exit\n")
                child.stdin.flush()
            child.wait(timeout=5)

    assert not removed
    assert reason == "changed_before_delete"
    assert home.is_dir() and state.read_bytes() == b"flushed"
    assert diagnostics["calls"] == 1


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin libproc census")
def test_real_unrelated_child_exit_during_final_census_allows_removal(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "dispatch-homes"
    tmp_path.chmod(0o700)
    homes.mkdir(mode=0o700)
    dispatch = tmp_path / "dispatch"
    dispatch.mkdir()
    home = homes / "real-clean-exit-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    candidate = _batch_removal_candidate(home) | {"dispatch_dir": dispatch}
    child = subprocess.Popen(
        [sys.executable, "-c", "import sys; print('ready', flush=True); sys.stdin.readline()"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "ready"
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    def snapshot_during_exit(command, **kwargs):
        child.stdin.write("exit\n")
        child.stdin.flush()
        child.wait(timeout=5)
        return subprocess.CompletedProcess(command, 0, "p1\nn/usr/bin/test\n", "")
    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot_during_exit)
    diagnostics = {}
    try:
        outcomes = reaper._quarantine_and_remove_home_batch(
            [candidate], homes_dir=homes, deadline=None,
            census_diagnostics=diagnostics, quarantine_paths=[],
        )
        removed, reason = outcomes[0]
    finally:
        if child.poll() is None:
            if child.stdin is not None:
                child.stdin.write("exit\n")
                child.stdin.flush()
            child.wait(timeout=5)

    assert removed and reason == ""
    assert not home.exists()
    assert diagnostics["calls"] == 1


def test_native_pid_census_uses_first_start_identity_read(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "reused-process-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, start_values={4242: ((1, 2), (3, 4))},
    )
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (True, "")
    assert diagnostics["process_failures"] == {}
    assert diagnostics["unknown_path_count"] == 0


def test_native_snapshot_expired_deadline_keeps_home(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "expired-native-census-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(monkeypatch)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], deadline=time.monotonic() - 1, census_diagnostics=diagnostics,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_timeout"), diagnostics
    assert diagnostics["backend"] == "native"
    assert diagnostics["unavailable_reason"] == "deadline"


def test_native_apple_platform_eperm_without_worker_ancestry_is_exempt(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "apple-platform-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/System/Library/CoreServices/diagnosticd",
        table_error=errno.EPERM,
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)
    monkeypatch.setattr(reaper.os, "kill", lambda _pid, _signal: None)
    diagnostics = {}

    result = reaper._legacy_scratch_process_snapshot(
        [home], census_diagnostics=diagnostics,
        eligible_for_platform_eperm=True,
        candidate_home_ids={os.path.abspath(home): home.name},
    )

    assert diagnostics["process_failures"] == {"apple_platform_eperm": 1}, diagnostics
    assert result[os.path.abspath(home)] == (True, ""), diagnostics
    assert diagnostics["unknown_path_count"] == 0


def test_native_apple_platform_eperm_keeps_known_cwd_home_hit(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "apple-cwd-home"
    home.mkdir(mode=0o700)
    _install_fake_darwin_process_census(
        monkeypatch, executable="/System/Library/CoreServices/diagnosticd",
        table_error=errno.EPERM, cwd=str(home),
    )
    monkeypatch.setattr(reaper.ctypes, "get_errno", lambda: errno.EPERM)

    result = reaper._legacy_scratch_process_snapshot([home])
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, dispatch_dir=tmp_path, cwd_snapshot=[],
        open_snapshot=result, scan_tree=False,
    )

    assert result[os.path.abspath(home)] == (False, "lsof_hit")
    assert not gate["eligible"]


def test_native_open_file_census_matches_non_utf8_vnode_path(
    tmp_path: Path, monkeypatch,
) -> None:
    home = tmp_path / "non-utf8-home"
    home.mkdir(mode=0o700)
    raw_home = os.fsencode(home)
    non_utf8_file = raw_home + b"/held-\xff"
    # APFS rejects invalid UTF-8 path components, so model the exact bytes
    # reported by PROC_PIDFDVNODEPATHINFO instead of creating the path.
    _install_fake_darwin_process_census(
        monkeypatch, descriptors=((10, 1),),
        vnode_paths={10: non_utf8_file},
    )

    result = reaper._legacy_scratch_process_snapshot([home])

    assert result[os.path.abspath(home)] == (False, "lsof_hit")


def test_candidate_selection_reuses_one_process_snapshot_for_home_groups(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = _home(homes, "group-snapshot-home")
    _record(ledger, home.name, codex_home=str(home), worker_pgid=4242)
    _set_tree_mtime(home, (NOW - dt.timedelta(days=3)).timestamp())
    marker = [{"pid": 4242}]
    snapshot_calls = []
    group_calls = []
    monkeypatch.setattr(
        reaper, "_dispatch_process_snapshot",
        lambda _records: snapshot_calls.append(True) or marker,
    )

    def group_alive(_record, *, process_snapshot, **_kwargs):
        group_calls.append(process_snapshot)
        return False

    monkeypatch.setattr(reaper, "_scratch_process_group_alive", group_alive)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False,
    )

    assert snapshot_calls == [True]
    assert group_calls == [marker]


def test_legacy_lsof_fallback_runs_when_native_census_is_unavailable(
    tmp_path: Path, monkeypatch,
) -> None:
    candidate = tmp_path / "fallback-candidate"
    candidate.mkdir()
    output = f"p123\0cPython\0\nf0\0n{candidate / 'state.sqlite'}\0\n"
    monkeypatch.setattr(reaper, "_native_open_file_snapshot", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda argv, **_kwargs: subprocess.CompletedProcess(argv, 0, output, ""),
    )

    assert reaper._legacy_scratch_process_snapshot([candidate]) == {
        os.path.abspath(candidate): (False, "lsof_hit")
    }


def test_missing_record_integration_sizes_home_and_reports_would_delete(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "lost-record-old-home"
    home.mkdir(mode=0o700)
    data = home / "state.sqlite"
    data.write_bytes(b"home payload" * 4096)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    recent_home = _home(homes, "lost-record-recent-home")
    _set_home_creation_age(
        monkeypatch, recent_home, (NOW - dt.timedelta(hours=5)).timestamp(),
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    original_eligibility = reaper._codex_home_eligibility
    recent_home_checks = []

    def count_recent_home_eligibility(candidate, **kwargs):
        if candidate == recent_home:
            recent_home_checks.append(candidate)
        return original_eligibility(candidate, **kwargs)

    monkeypatch.setattr(
        reaper, "_codex_home_eligibility", count_recent_home_eligibility,
    )
    real_snapshot = reaper._tree_snapshot
    snapshot_calls = []

    def count_home_snapshot(path, **kwargs):
        if path == home:
            snapshot_calls.append(path)
        return real_snapshot(path, **kwargs)

    monkeypatch.setattr(reaper, "_tree_snapshot", count_home_snapshot)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )

    home_bytes = reaper.allocated_tree_bytes(home)
    assert report["total_allocated_bytes"] >= home_bytes
    assert report["codex_home_maintenance"]["would_delete_count"] == 1
    assert report["codex_home_maintenance"]["would_delete_bytes"] == home_bytes
    histogram = report["codex_home_maintenance"]["reason_histogram"]
    assert report["codex_home_maintenance"]["home_count"] == 2
    assert sum(entry["count"] for entry in histogram.values()) == 2
    assert histogram["missing_record_home_too_recent"]["count"] == 1
    assert recent_home_checks
    assert snapshot_calls == [home] * 4
    assert home.is_dir()


def test_missing_record_home_histogram_uses_recursive_allocated_bytes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "home-size-measurement"
    sessions = home / "sessions"
    sessions.mkdir(parents=True)
    (sessions / "session-a.jsonl").write_bytes(b"session data\n" * 2048)
    (sessions / "session-b.jsonl").write_bytes(b"other session data\n" * 1024)
    (home / "thread_history_1.sqlite").write_bytes(b"database" * 4096)
    (home / "thread_history_1.sqlite-wal").write_bytes(b"wal frame" * 2048)
    os.link(sessions / "session-a.jsonl", sessions / "session-a-copy.jsonl")
    outside = tmp_path / "outside-home-payload"
    outside.write_bytes(b"outside" * 16384)
    (home / "outside-link").symlink_to(outside)

    expected = 0
    seen_inodes = set()
    pending = [home]
    while pending:
        path = pending.pop()
        info = path.lstat()
        inode = (info.st_dev, info.st_ino)
        if inode not in seen_inodes:
            seen_inodes.add(inode)
            expected += (
                info.st_blocks * 512 if hasattr(info, "st_blocks") else info.st_size
            )
        if stat.S_ISDIR(info.st_mode) and not stat.S_ISLNK(info.st_mode):
            pending.extend(path.iterdir())

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )

    maintenance = report["codex_home_maintenance"]
    histogram = maintenance["reason_histogram"]
    assert maintenance["home_count"] == 1
    assert sum(entry["count"] for entry in histogram.values()) == 1
    assert histogram["missing_record_home_too_recent"]["allocated_bytes"] == expected
    assert maintenance["would_delete_count"] == 0


def test_cross_device_home_child_is_kept_with_unknown_size(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "cross-device-home"
    mounted = home / "mounted-subtree"
    mounted.mkdir(parents=True)
    (mounted / "payload").write_bytes(b"must not be counted or removed")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    real_lstat = Path.lstat

    def mounted_on_other_device(path: Path):
        info = real_lstat(path)
        if path == mounted:
            values = list(info)
            values[2] += 1
            return os.stat_result(values)
        return info

    monkeypatch.setattr(Path, "lstat", mounted_on_other_device)
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )

    maintenance = report["codex_home_maintenance"]
    assert home.is_dir()
    assert mounted.is_dir()
    assert maintenance["would_delete_count"] == 0
    assert maintenance["reason_histogram"]["cross_device_entry"] == {
        "count": 1, "allocated_bytes": 0,
        "allocated_gib": 0.0, "size_unknown_count": 1,
    }


@pytest.mark.parametrize("state", [
    "waiting", "waiting_capacity", "running",
])
def test_resumable_dispatch_states_keep_codex_home(
    tmp_path: Path, monkeypatch, state: str,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / f"resumable-{state.replace('_', '-')}"
    home.mkdir(mode=0o700)
    old = NOW - dt.timedelta(days=3)
    _set_tree_mtime(home, old.timestamp())
    record = _record(
        ledger, home.name, state=state, ended_at=old, engine="codex",
        codex_session_id=SESSION_A, codex_home=str(home),
        codex_home_owner_dispatch_id=home.name,
    )

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=[record], by_id={home.name: record}, records_complete=True,
        now=NOW, identity_probe=_dead, delete=True,
    )

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["non_terminal"] == 1


def test_unreadable_archived_row_blocks_only_its_named_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    old = (NOW - dt.timedelta(days=10)).timestamp()
    blocked_home = homes / "prefix:part-owner"
    eligible_home = homes / "clear-old-home"
    for home in (blocked_home, eligible_home):
        home.mkdir(mode=0o700)
        (home / "state.sqlite").write_bytes(b"old")
        _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, eligible_home, old)
    monkeypatch.setattr(
        goalflight_ledger, "_read_archived_records",
        lambda **_kwargs: [{
            "dispatch_id": blocked_home.name, "state": "unreadable",
            "path": str(
                ledger / "archive" /
                f"{reaper.goalflight_compat.safe_dispatch_filename(blocked_home.name)}.json"
            ),
        }],
    )
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )

    codex_report = report["codex_home_maintenance"]
    assert codex_report["unreadable_archived_rows"] == 1
    assert codex_report["would_delete_count"] == 1
    assert codex_report["kept_reasons"]["ledger_unreadable"] == 1


def test_retention_refreshes_home_rows_after_batch_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-home-archive-race"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    published = False

    def census(paths, **_kwargs):
        nonlocal published
        if not published:
            _record(
                ledger, "new-launch", engine="codex", state="running",
                codex_home=str(home), codex_home_owner_dispatch_id=home.name,
            )
            published = True
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, dispatch_gc_apply=False, include_housekeeping=True,
    )

    assert published
    assert home.is_dir()
    assert report["codex_home_maintenance"]["kept_reasons"].get(
        "used_by_non_terminal_record",
    ) == 1, report["codex_home_maintenance"]["kept_reasons"]


def test_quarantine_restores_home_after_unexpected_census_exception(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-home-census-error"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    calls = 0

    def fail_after_rename(paths, **_kwargs):
        nonlocal calls
        calls += 1
        if any(Path(path).name.startswith(f".reaping-{home.name}-") for path in paths):
            raise RuntimeError("simulated census failure")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", fail_after_rename)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert calls >= 2
    assert home.is_dir()
    assert not list(homes.glob(f".reaping-{home.name}-*"))
    assert report["kept_reasons"]["unreadable"] == 1


def test_codex_home_fixture_classification_throughput_for_two_thousand_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    import goalflight_worktree_pool
    old = (NOW - dt.timedelta(days=10)).timestamp()
    fixture_homes = []
    for index in range(2000):
        home = homes / f"old-home-{index:04d}"
        home.mkdir(mode=0o700)
        (home / "state").write_bytes(b"x")
        _set_tree_mtime(home, old)
        _set_home_creation_age(monkeypatch, home, old)
        fixture_homes.append(home)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    started = time.monotonic()
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=tmp_path / "pidfiles", now=NOW, identity_probe=_dead,
        delete=False, dispatch_gc_apply=False, include_housekeeping=True,
    )
    elapsed = time.monotonic() - started
    classified = report["codex_home_maintenance"]["would_delete_count"]
    rate = classified / elapsed
    print(f"codex_home_fixture_classification_homes_per_second={rate:.1f}")
    print(
        "codex_home_fixture_candidate_selection_seconds="
        f"{report['phase_timings']['candidate_selection']:.3f}"
    )
    assert classified == len(fixture_homes) == 2000, report["codex_home_maintenance"]


def test_missing_record_backstop_reuses_held_stale_resume_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-home-with-stale-lock"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    rollout_dir = home / "sessions" / "2026" / "01"
    rollout_dir.mkdir(parents=True)
    (rollout_dir / f"rollout-2026-01-01-{SESSION_A}.jsonl").write_text("session")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_dispatch_paths
    lock_path = goalflight_dispatch_paths.codex_resume_lock_path(home, SESSION_A)
    lock_path.parent.mkdir()
    lock_path.touch()
    lock_dir = lock_path.parent
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=NOW, identity_probe=_dead, delete=False,
    )

    assert report["would_delete_count"] == 1
    assert report["kept_reasons"].get("resume_lock_busy", 0) == 0
    assert report["home_count"] == 1
    assert lock_dir.is_dir()


def test_quarantine_recovery_restores_without_running_another_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "orphaned-before-census-home"
    quarantine = homes / f".reaping-{original.name}-123-456"
    quarantine.mkdir(mode=0o700)
    (quarantine / "state.sqlite").write_bytes(b"keep this home")
    restored_paths: set[str] = set()
    quarantine_paths: list[str] = []
    census_calls = []
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda *args, **kwargs: census_calls.append(args) or ({}, "unreadable"),
    )

    conflicts = reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored_paths,
        quarantine_paths=quarantine_paths,
    )

    assert conflicts == 0
    assert original.is_dir()
    assert (original / "state.sqlite").read_bytes() == b"keep this home"
    assert not quarantine.exists()
    assert restored_paths == {os.path.abspath(original)}
    assert not quarantine_paths
    assert not census_calls


def _interrupt_codex_home_removal(
    homes: Path, home: Path, monkeypatch, interrupt_rmtree,
) -> tuple[Path, Path, object]:
    real_rmtree = reaper.shutil.rmtree
    home.mkdir(mode=0o700)
    (home / "first.sqlite").write_bytes(b"first")
    (home / "second.sqlite").write_bytes(b"second")
    candidate = _batch_removal_candidate(home)
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False,
    )
    monkeypatch.setattr(
        reaper, "_home_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(reaper.shutil, "rmtree", interrupt_rmtree)
    with pytest.raises(KeyboardInterrupt):
        reaper._quarantine_and_remove_home_batch(
            [candidate], homes_dir=homes, deadline=None,
            census_diagnostics={}, quarantine_paths=[],
        )
    quarantine = next(path for path in homes.iterdir() if path.name.startswith(".reaping-"))
    marker = reaper._codex_home_deletion_marker_path(homes, quarantine)
    return quarantine, marker, real_rmtree


@pytest.mark.parametrize("race", ["before_commit", "before_rmtree"])
def test_home_reaper_rechecks_quarantine_inode_at_both_commit_boundaries(
    tmp_path: Path, monkeypatch, race: str,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / f"inode-race-{race}"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"original state")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    replaced = False

    def replace_quarantine() -> None:
        nonlocal replaced
        quarantine = next(
            item for item in homes.iterdir()
            if item.name.startswith(f".reaping-{home.name}-")
        )
        shutil.rmtree(quarantine)
        quarantine.mkdir(mode=0o700)
        (quarantine / "replacement.sqlite").write_bytes(b"replacement state")
        replaced = True

    if race == "before_commit":
        real_hold = reaper._cleanup_hold_reason

        def replace_before_commit(path, *args, **kwargs):
            result = real_hold(path, *args, **kwargs)
            if Path(path) == home and not replaced and any(
                item.name.startswith(f".reaping-{home.name}-")
                for item in homes.iterdir()
            ):
                replace_quarantine()
            return result

        monkeypatch.setattr(reaper, "_cleanup_hold_reason", replace_before_commit)
    else:
        real_set_phase = reaper._set_codex_home_deletion_phase

        def replace_after_commit(marker, **kwargs):
            result = real_set_phase(marker, **kwargs)
            if kwargs.get("phase") == "removing" and not replaced:
                replace_quarantine()
            return result

        monkeypatch.setattr(
            reaper, "_set_codex_home_deletion_phase", replace_after_commit,
        )

    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={
            home.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        },
    )

    assert replaced
    assert report["deleted_count"] == 0
    if race == "before_commit":
        assert home.is_dir()
        assert (home / "replacement.sqlite").read_bytes() == b"replacement state"
    else:
        quarantine = next(
            item for item in homes.iterdir()
            if item.name.startswith(f".reaping-{home.name}-")
        )
        assert quarantine.is_dir()
        assert (quarantine / "replacement.sqlite").read_bytes() == b"replacement state"
        assert os.fspath(quarantine) in report["quarantine_paths"]


def test_home_reaper_deletes_committed_tree_after_directory_fsync_error(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "fsync-after-commit-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"committed state")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    real_replace_record = reaper._replace_codex_home_deletion_record
    real_fsync_directory = reaper._fsync_codex_home_directory
    fail_next_directory_fsync = False

    def track_commit_replace(marker, payload):
        nonlocal fail_next_directory_fsync
        if json.loads(payload).get("phase") == "removing":
            fail_next_directory_fsync = True
        return real_replace_record(marker, payload)

    def fail_after_removing_replace(directory):
        nonlocal fail_next_directory_fsync
        if fail_next_directory_fsync:
            fail_next_directory_fsync = False
            raise OSError("simulated parent directory fsync failure")
        return real_fsync_directory(directory)

    monkeypatch.setattr(
        reaper, "_replace_codex_home_deletion_record", track_commit_replace,
    )
    monkeypatch.setattr(
        reaper, "_fsync_codex_home_directory", fail_after_removing_replace,
    )
    report = _run_codex_maintenance(
        homes, ledger, delete=True,
        awake_age_by_home={
            home.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        },
    )

    assert not fail_next_directory_fsync
    assert report["deleted_count"] == 1
    assert not home.exists()
    assert not any(
        item.name.startswith(".reaping-")
        or item.name.startswith(reaper._CODEX_HOME_DELETION_MARKER_PREFIX)
        for item in homes.iterdir()
    )


def test_interrupted_marker_publish_restores_home_and_cleans_temporary_file(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "crash-before-delete-marker-rename"
    original.mkdir(mode=0o700)
    (original / "state.sqlite").write_bytes(b"keep this home")
    info = original.lstat()
    quarantine = homes / f".reaping-{original.name}-{info.st_ino}-{time.time_ns()}"
    original.rename(quarantine)
    marker = reaper._codex_home_deletion_marker_path(homes, quarantine)
    real_replace = os.replace

    def crash_before_rename(source, destination):
        if Path(destination) == marker:
            raise KeyboardInterrupt("simulated crash before marker rename")
        return real_replace(source, destination)

    monkeypatch.setattr(reaper.os, "replace", crash_before_rename)
    with pytest.raises(KeyboardInterrupt, match="before marker rename"):
        reaper._write_codex_home_deletion_marker(
            homes, original, quarantine,
            expected_identity=(info.st_dev, info.st_ino),
            phase="staged",
        )

    assert not original.exists()
    assert quarantine.is_dir()
    assert not marker.exists()
    assert list(homes.glob(f"{reaper._CODEX_HOME_DELETION_TEMP_PREFIX}*"))

    restored: set[str] = set()
    retained: list[str] = []
    reasons: dict[str, int] = {}
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored,
        quarantine_paths=retained, kept_reasons=reasons,
    )

    assert original.is_dir()
    assert (original / "state.sqlite").read_bytes() == b"keep this home"
    assert not quarantine.exists()
    assert not marker.exists()
    assert not list(homes.glob(f"{reaper._CODEX_HOME_DELETION_TEMP_PREFIX}*"))
    assert restored == {os.path.abspath(original)}
    assert not retained
    assert not reasons


def test_interrupted_completion_replace_keeps_valid_deletion_marker(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "crash-before-completion-rename"
    original.mkdir(mode=0o700)
    info = original.lstat()
    quarantine = homes / f".reaping-{original.name}-{info.st_ino}-{time.time_ns()}"
    original.rename(quarantine)
    marker = reaper._write_codex_home_deletion_marker(
        homes, original, quarantine,
        expected_identity=(info.st_dev, info.st_ino),
        phase="removing",
    )
    shutil.rmtree(quarantine)
    real_replace = os.replace

    def crash_before_rename(source, destination):
        if Path(destination) == marker:
            raise KeyboardInterrupt("simulated crash before completion rename")
        return real_replace(source, destination)

    monkeypatch.setattr(reaper.os, "replace", crash_before_rename)
    with pytest.raises(KeyboardInterrupt, match="before completion rename"):
        reaper._complete_codex_home_deletion(homes, original, quarantine)

    assert marker.is_file()
    marker_data = reaper._read_codex_home_deletion_marker(marker)
    assert marker_data is not None
    assert marker_data["phase"] == "removing"
    assert list(homes.glob(f"{reaper._CODEX_HOME_DELETION_TEMP_PREFIX}*"))

    monkeypatch.setattr(reaper.os, "replace", real_replace)
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=set(), quarantine_paths=[],
    )

    assert not marker.exists()
    assert not list(homes.glob(f"{reaper._CODEX_HOME_DELETION_TEMP_PREFIX}*"))


def test_unreadable_deletion_marker_is_reported_in_home_sweep_summary(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "unreadable-deletion-marker-home"
    quarantine = homes / f".reaping-{original.name}-123-456"
    quarantine.mkdir(mode=0o700)
    (quarantine / "state.sqlite").write_bytes(b"keep and report")
    marker = reaper._codex_home_deletion_marker_path(homes, quarantine)
    marker.write_bytes(b"{")

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, delete=False,
    )

    assert quarantine.is_dir()
    assert not original.exists()
    assert report["kept_reasons"]["deletion_marker_unreadable"] >= 1
    assert os.fspath(quarantine) in report["quarantine_paths"]


def test_quarantine_recovery_finishes_when_crash_follows_deletion_marker(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "crash-after-delete-marker"

    def crash_before_first_unlink(_path):
        raise KeyboardInterrupt("crash before first unlink")

    quarantine, marker, real_rmtree = _interrupt_codex_home_removal(
        homes, original, monkeypatch, crash_before_first_unlink,
    )
    assert marker.is_file()
    marker_data = reaper._read_codex_home_deletion_marker(marker)
    assert marker_data == {
        "schema": reaper._CODEX_HOME_DELETION_MARKER_SCHEMA,
        "original": original.name,
        "staged": quarantine.name,
        "device": quarantine.stat().st_dev,
        "inode": quarantine.stat().st_ino,
        "phase": "removing",
    }
    assert not original.exists()
    assert (quarantine / "first.sqlite").is_file()

    monkeypatch.setattr(reaper.shutil, "rmtree", real_rmtree)
    restored: set[str] = set()
    retained: list[str] = []
    reasons: dict[str, int] = {}
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored,
        quarantine_paths=retained, kept_reasons=reasons,
    )

    assert not original.exists()
    assert not quarantine.exists()
    assert not marker.exists()
    assert not restored
    assert not retained


@pytest.mark.parametrize(
    "phase", ["deleting", None], ids=["deployed-deleting", "legacy-no-phase"],
)
def test_home_reaper_restores_markers_without_a_removing_commit(
    tmp_path: Path, monkeypatch, phase: str | None,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / f"uncommitted-{phase or 'no-phase'}-home"
    original.mkdir(mode=0o700)
    (original / "state.sqlite").write_bytes(b"must survive recovery")
    info = original.lstat()
    quarantine = homes / f".reaping-{original.name}-{info.st_ino}-{time.time_ns()}"
    original.rename(quarantine)
    marker = reaper._codex_home_deletion_marker_path(homes, quarantine)
    marker_data = {
        "schema": reaper._CODEX_HOME_DELETION_MARKER_SCHEMA,
        "original": original.name,
        "staged": quarantine.name,
        "device": info.st_dev,
        "inode": info.st_ino,
    }
    if phase is not None:
        marker_data["phase"] = phase
    marker.write_text(json.dumps(marker_data), encoding="utf-8")
    marker.chmod(0o600)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert original.is_dir()
    assert (original / "state.sqlite").read_bytes() == b"must survive recovery"
    assert not quarantine.exists()
    assert not marker.exists()
    assert report["deleted_count"] == 0


def test_quarantine_recovery_finishes_a_partially_removed_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "crash-mid-delete"

    def crash_after_first_unlink(path):
        (Path(path) / "first.sqlite").unlink()
        raise KeyboardInterrupt("crash during recursive deletion")

    quarantine, marker, real_rmtree = _interrupt_codex_home_removal(
        homes, original, monkeypatch, crash_after_first_unlink,
    )
    assert marker.is_file()
    assert not (quarantine / "first.sqlite").exists()
    assert (quarantine / "second.sqlite").is_file()

    monkeypatch.setattr(reaper.shutil, "rmtree", real_rmtree)
    restored: set[str] = set()
    retained: list[str] = []
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored,
        quarantine_paths=retained,
    )

    assert not original.exists()
    assert not quarantine.exists()
    assert not marker.exists()
    assert not restored
    assert not retained


def test_quarantine_recovery_clears_completion_after_tree_removal(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "crash-after-tree-removal"
    real_complete = reaper._complete_codex_home_deletion

    def crash_before_completion_record(*_args, **_kwargs):
        raise KeyboardInterrupt("crash before completion record")

    # This crash is after the staged directory has disappeared and before the
    # completion record.
    _quarantine: Path | None = None

    def recording_complete(homes_dir, original_path, staged):
        nonlocal _quarantine
        _quarantine = staged
        crash_before_completion_record()

    home = original
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"state")
    candidate = _batch_removal_candidate(home)
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_under_seat", lambda *_args: False,
    )
    monkeypatch.setattr(
        reaper, "_home_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(reaper, "_complete_codex_home_deletion", recording_complete)
    with pytest.raises(KeyboardInterrupt, match="completion record"):
        reaper._quarantine_and_remove_home_batch(
            [candidate], homes_dir=homes, deadline=None,
            census_diagnostics={}, quarantine_paths=[],
        )

    assert _quarantine is not None
    marker = reaper._codex_home_deletion_marker_path(homes, _quarantine)
    assert not original.exists()
    assert not _quarantine.exists()
    assert marker.is_file()

    monkeypatch.setattr(reaper, "_complete_codex_home_deletion", real_complete)
    restored: set[str] = set()
    retained: list[str] = []
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored,
        quarantine_paths=retained,
    )

    assert not original.exists()
    assert not marker.exists()
    assert not restored
    assert not retained


def test_quarantine_recovery_restores_when_session_walk_fails(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "session-walk-error-home"
    quarantine = homes / f".reaping-{original.name}-123-456"
    quarantine.mkdir(mode=0o700)
    (quarantine / "state.sqlite").write_bytes(b"keep this home")
    import goalflight_codex_sessions

    def failed_rollout_index(_home: Path, **_kwargs):
        raise OSError("simulated session walk failure")

    monkeypatch.setattr(
        goalflight_codex_sessions, "rollout_index", failed_rollout_index,
    )
    restored_paths: set[str] = set()
    quarantine_paths: list[str] = []

    conflicts = reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored_paths,
        quarantine_paths=quarantine_paths,
    )

    assert conflicts == 0
    assert original.is_dir()
    assert (original / "state.sqlite").read_bytes() == b"keep this home"
    assert not quarantine.exists()
    assert restored_paths == {os.path.abspath(original)}
    assert not quarantine_paths


def test_quarantine_recovery_contends_with_actual_resume_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "interrupted-resume-home"
    quarantine = homes / f".reaping-{original.name}-123-456"
    quarantine.mkdir(mode=0o700)
    rollout_dir = quarantine / "sessions" / "2026" / "01"
    rollout_dir.mkdir(parents=True)
    (rollout_dir / f"rollout-2026-01-01-{SESSION_A}.jsonl").write_text("session")
    import goalflight_dispatch_paths
    lock_path = goalflight_dispatch_paths.codex_resume_lock_path(original, SESSION_A)
    lock_path.parent.mkdir()
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    reaper.fcntl.flock(lock_fd, reaper.fcntl.LOCK_EX | reaper.fcntl.LOCK_NB)
    restored_paths: set[str] = set()
    quarantine_paths: list[str] = []
    try:
        conflicts = reaper._recover_codex_home_quarantines(
            homes, deadline=None, restored_paths=restored_paths,
            quarantine_paths=quarantine_paths,
        )
    finally:
        reaper.fcntl.flock(lock_fd, reaper.fcntl.LOCK_UN)
        os.close(lock_fd)

    assert conflicts == 0
    assert quarantine.is_dir()
    assert not original.exists()
    assert not restored_paths


def test_quarantine_recovery_keeps_quarantine_if_privacy_fails(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    original = homes / "privacy-changed-during-recovery"
    quarantine = homes / f".reaping-{original.name}-123-456"
    quarantine.mkdir(mode=0o700)
    monkeypatch.setattr(reaper, "_private_codex_home", lambda *_args: False)
    kept_reasons: dict[str, int] = {}
    restored_paths: set[str] = set()
    quarantine_paths: list[str] = []

    conflicts = reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored_paths,
        quarantine_paths=quarantine_paths, kept_reasons=kept_reasons,
    )

    assert conflicts == 0
    assert quarantine.is_dir()
    assert not original.exists()
    assert kept_reasons == {"homes_root_not_private": 1}
    assert not restored_paths


def test_quarantine_recovery_reports_name_conflict_and_keeps_both_copies(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "conflicted-home"
    home.mkdir(mode=0o700)
    (home / "new-session.sqlite").write_bytes(b"new")
    quarantine = homes / ".reaping-conflicted-home-123-456"
    quarantine.mkdir(mode=0o700)
    (quarantine / "old-session.sqlite").write_bytes(b"old")

    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=[], by_id={}, records_complete=True, now=NOW,
        identity_probe=_dead, delete=False,
    )

    assert home.is_dir() and (home / "new-session.sqlite").is_file()
    assert quarantine.is_dir() and (quarantine / "old-session.sqlite").is_file()
    assert report["quarantine_conflicts"] == 1
    assert report["kept_reasons"]["quarantine_conflict"] == 1


def test_missing_record_backstop_holds_a_lock_created_during_census(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-home-late-lock"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    rollout_dir = home / "sessions" / "2026" / "01"
    rollout_dir.mkdir(parents=True)
    (rollout_dir / f"rollout-2026-01-01-{SESSION_A}.jsonl").write_text("session")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    import goalflight_dispatch_paths
    late_lock = goalflight_dispatch_paths.codex_resume_lock_path(home, SESSION_A)
    real_delete = reaper._delete_artifact
    delete_saw_lock_held = False

    def create_lock_during_census(paths, **kwargs):
        late_lock.parent.mkdir(exist_ok=True)
        late_lock.touch(exist_ok=True)
        return {os.path.abspath(path): (True, "") for path in paths}

    def verify_lock_held(path, kind, **kwargs):
        nonlocal delete_saw_lock_held
        if path.parent == homes and path.name.startswith(f".reaping-{home.name}-"):
            fd = os.open(late_lock, os.O_RDWR)
            try:
                with pytest.raises(BlockingIOError):
                    reaper.fcntl.flock(fd, reaper.fcntl.LOCK_EX | reaper.fcntl.LOCK_NB)
                delete_saw_lock_held = True
            finally:
                os.close(fd)
        return real_delete(path, kind, **kwargs)

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", create_lock_during_census)
    monkeypatch.setattr(reaper, "_delete_artifact", verify_lock_held)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert delete_saw_lock_held
    assert not home.exists(), report["kept_reasons"]
    assert report["deleted_count"] == 1


def test_codex_home_size_walk_limit_keeps_home_and_marks_total_unknown(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "oversized-census-home"
    home.mkdir(mode=0o700)
    (home / "one").write_text("1", encoding="utf-8")
    (home / "two").write_text("2", encoding="utf-8")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=10)).timestamp())
    monkeypatch.setattr(reaper, "DISPATCH_SCRATCH_WALK_MAX_ENTRIES", 1)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=True, include_housekeeping=True,
    )

    assert home.is_dir()
    assert report["budget_measurable"] is False
    assert report["codex_home_maintenance"]["kept_reasons"]["walk_entry_limit"] == 1


def test_missing_record_backstop_reloads_ledger_before_deletion(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-home-ledger-race"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old")
    old = (NOW - dt.timedelta(days=10)).timestamp()
    _set_tree_mtime(home, old)
    _set_home_creation_age(monkeypatch, home, old)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    real_snapshot = reaper._tree_snapshot
    published = False

    def publish_real_row_during_snapshot(path, **kwargs):
        nonlocal published
        snapshot = real_snapshot(path, **kwargs)
        if path == home and not published:
            _record(
                ledger, "new-launch", engine="codex", codex_home=str(home),
                codex_home_owner_dispatch_id=home.name,
            )
            published = True
        return snapshot

    monkeypatch.setattr(reaper, "_tree_snapshot", publish_real_row_during_snapshot)
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=[], by_id={}, records_complete=True,
        now=NOW, identity_probe=_dead, delete=True,
    )

    assert home.is_dir()
    assert published
    assert report["kept_reasons"].get(
        "home_owner_mismatch",
    ) == 1, report["kept_reasons"]


def test_missing_record_with_unresolvable_shared_path_blocks(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "unresolved-home"
    home.symlink_to(homes / "absent-target", target_is_directory=True)
    records = [{"dispatch_id": "other", "codex_home": str(home)}]
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id={"other": records[0]}, records_complete=True,
        now=NOW, identity_probe=_dead, delete=True,
    )
    assert home.is_symlink()
    assert report["kept_reasons"]["home_path_unresolved"] == 1


def test_home_sizes_are_available_when_later_artifact_scan_times_out(
    tmp_path: Path, monkeypatch,
) -> None:
    homes = tmp_path / "state" / "dispatch-homes"
    homes.mkdir(parents=True)
    home = homes / "measured-before-timeout"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"measured home" * 100)
    account_home = tmp_path / "account"
    import goalflight_codex_sessions

    monkeypatch.setattr(
        goalflight_codex_sessions, "canonical_account_home",
        lambda _account: account_home,
    )

    def slow_rollout_index(_account_home, **_kwargs):
        time.sleep(0.02)
        return {}

    monkeypatch.setattr(
        goalflight_codex_sessions, "rollout_index", slow_rollout_index,
    )
    status = {}
    artifacts, _locks = reaper._scan_dispatch_artifacts(
        {"codex-record": {"dispatch_id": "codex-record", "engine": "codex", "account": "test"}},
        homes_dir=homes, dispatch_dir=tmp_path / "dispatch",
        pidfile_dir=tmp_path / "pidfiles", deadline=time.monotonic() + 0.01,
        scan_status=status,
    )

    assert status["complete"] is False
    assert artifacts[os.path.abspath(home)]["bytes"] == reaper.allocated_tree_bytes(home)


def test_rollout_index_deadline_marks_artifact_scan_incomplete(
    tmp_path: Path, monkeypatch,
) -> None:
    import goalflight_codex_sessions

    home = tmp_path / "account"
    sessions = home / "sessions"
    sessions.mkdir(parents=True)
    clock = [1.0]
    homes = tmp_path / "dispatch-homes"
    homes.mkdir()

    real_scandir = os.scandir

    def slow_scandir(directory):
        if Path(directory) == sessions:
            clock[0] = 2.0
        return real_scandir(directory)

    monkeypatch.setattr(
        goalflight_codex_sessions, "canonical_account_home", lambda _account: home,
    )
    monkeypatch.setattr(goalflight_codex_sessions.os, "scandir", slow_scandir)
    monkeypatch.setattr(goalflight_codex_sessions.time, "monotonic", lambda: clock[0])
    status = {}

    reaper._scan_dispatch_artifacts(
        {"codex-record": {
            "dispatch_id": "codex-record", "engine": "codex", "account": "test",
        }},
        homes_dir=homes, dispatch_dir=tmp_path / "dispatch",
        pidfile_dir=tmp_path / "pidfiles", deadline=1.5,
        scan_status=status,
    )

    assert status["complete"] is False


@pytest.mark.parametrize("change", ["live_reference", "live_worker", "recent_terminal", "open_file"])
def test_codex_home_maintenance_revalidates_eligibility_after_lock(
    tmp_path: Path, monkeypatch, change: str,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    real_lock_users = reaper._lock_users
    changed = False
    probe_calls = 0

    def probe(record):
        nonlocal probe_calls
        probe_calls += 1
        if change == "live_worker" and probe_calls > 1:
            return True, "live"
        return _dead(record)

    def lock_then_change(ids, *args, **kwargs):
        nonlocal changed
        if not changed and ids == {home.name}:
            changed = True
            if change == "live_reference":
                _record(
                    ledger, "published-resume", state="running", engine="codex",
                    codex_home=str(home), codex_home_owner_dispatch_id=home.name,
                )
            elif change == "recent_terminal":
                record_path = ledger / (
                    f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json"
                )
                record = json.loads(record_path.read_text(encoding="utf-8"))
                record["ended_at"] = (
                    NOW - dt.timedelta(minutes=30)
                ).isoformat().replace("+00:00", "Z")
                record_path.write_text(json.dumps(record), encoding="utf-8")
            elif change == "open_file":
                monkeypatch.setattr(
                    reaper, "_legacy_scratch_process_snapshot",
                    lambda paths, *, deadline=None, **_kwargs: {
                        os.path.abspath(path): (False, "lsof_hit") for path in paths
                    },
                )
        return real_lock_users(ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_lock_users", lock_then_change)
    monkeypatch.setattr(
        reaper, "_dispatch_gc_is_resumable",
        lambda *_args, **_kwargs: False,
    )
    report = _run_codex_maintenance(homes, ledger, probe=probe, delete=True)

    assert changed
    assert home.is_dir()
    assert (home / "state.sqlite").is_file()
    expected_reason = {
        "live_reference": "used_by_non_terminal_record",
        "live_worker": "live_worker",
        "recent_terminal": "recently_modified",
        "open_file": "open_file",
    }[change]
    assert report["kept_reasons"][expected_reason] == 1


def test_codex_home_maintenance_reloads_ledger_after_lsof(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    sibling = _record(ledger, "lsof-published-resume", engine="codex")
    sibling_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(sibling['dispatch_id'])}.json"
    calls = []

    def rewrite_during_lsof(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        rewritten = json.loads(sibling_path.read_text(encoding="utf-8"))
        rewritten.update(state="running", codex_home=str(home))
        sibling_path.write_text(json.dumps(rewritten), encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", rewrite_during_lsof)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert calls == [[home]]
    assert home.is_dir()
    assert (home / "state.sqlite").is_file()
    assert report["kept_reasons"]["used_by_non_terminal_record"] == 1


def test_codex_home_delete_rechecks_ledger_after_final_identity_probe(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    published = False

    def census_with_late_child(paths, **_kwargs):
        nonlocal published
        if not published:
            _record(
                ledger, "home-late-child", state="running", engine="codex",
                codex_home=str(home), codex_home_owner_dispatch_id=home.name,
            )
            published = True
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", census_with_late_child)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert published
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"].get(
        "used_by_non_terminal_record",
    ) == 1, report["kept_reasons"]


def test_codex_home_delete_keeps_tree_changed_during_final_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    def write_during_census(paths, **_kwargs):
        (home / "late-write").write_text("new activity", encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", write_during_census)

    report = _run_codex_maintenance(homes, ledger, delete=True)

    assert home.is_dir()
    assert (home / "late-write").is_file()
    assert report["deleted_count"] == 0


def test_codex_home_final_tree_snapshot_stops_at_sweep_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _owner_record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    real_tree_snapshot = reaper._tree_snapshot
    tree_calls = []

    def count_snapshot(path, **kwargs):
        tree_calls.append(path)
        return real_tree_snapshot(path, **kwargs)

    def expire_stat_verification(_snapshot, *, deadline=None):
        assert deadline is not None
        raise TimeoutError("test sweep deadline")

    monkeypatch.setattr(reaper, "_tree_snapshot", count_snapshot)
    monkeypatch.setattr(reaper, "_tree_snapshot_unchanged", expire_stat_verification)
    report = _run_codex_maintenance(
        homes, ledger, delete=True, deadline=time.monotonic() + 30,
    )

    assert tree_calls == [home, home]
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["sweep_deadline"] == 1


def test_budget_home_deletion_rechecks_codex_safety_without_housekeeping(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-recent-home")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    recent = (NOW - dt.timedelta(minutes=30)).timestamp()
    os.utime(home / "state.sqlite", (recent, recent))
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
    )

    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["kept_reasons"]["home_report_only"] == 1


def test_codex_home_deletion_runs_final_shared_gate_before_rmtree(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-late-child")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _clear_session_open_state(monkeypatch)
    published = False

    def publish_child_at_final_gate(paths, **_kwargs):
        nonlocal published
        if not published:
            _record(
                ledger, "budget-late-child-worker", state="running",
                parent_dispatch_id=home.name,
            )
            published = True
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot", publish_child_at_final_gate,
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert published
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["codex_home_maintenance"]["deleted_count"] == 0
    assert report["codex_home_maintenance"]["kept_reasons"]["eligibility_changed"] == 1


@pytest.mark.parametrize(
    ("open_reason", "expected_reason"),
    [("lsof_hit", "open_file"), ("lsof_error", "lsof_error")],
)
def test_budget_home_deletion_fails_closed_on_open_state(
    tmp_path: Path, monkeypatch, open_reason: str, expected_reason: str,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, f"budget-{expected_reason}")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    calls = []

    def open_state(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        return {
            os.path.abspath(path): (False, open_reason)
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", open_state)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert calls in ([], [[home]])
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["codex_home_maintenance"]["kept_reasons"][expected_reason] == 1


def test_budget_home_deletion_keeps_home_and_reports_lsof_timeout(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "_CODEX_HOME_CHECK_TIMEOUT_SECONDS", 120.0)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-lsof-timeout")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    final_census_calls = []

    def clear_classification_census(paths, **_kwargs):
        return {os.path.abspath(path): (True, "") for path in paths}

    def timeout_final_census(paths, **_kwargs):
        final_census_calls.append(list(paths))
        return {
            os.path.abspath(path): (False, "lsof_timeout") for path in paths
        }, ""

    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, **_kwargs: {
            os.path.abspath(path): (True, "") for path in paths
        },
    )
    monkeypatch.setattr(
        reaper, "_home_process_snapshot", clear_classification_census,
    )
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot", timeout_final_census,
    )
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert final_census_calls
    assert any(
        os.path.abspath(home) in {
            os.path.abspath(path) for path in census_paths
        }
        for census_paths in final_census_calls
    ), final_census_calls
    assert home.is_dir()
    assert report["deleted_count"] == 0
    assert report["codex_home_maintenance"]["kept_reasons"]["lsof_timeout"] == 1


def test_budget_home_deletion_rechecks_existing_row_rewritten_under_lock(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-row-rewrite")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    sibling = _record(ledger, "existing-sibling", engine="codex")
    sibling_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(sibling['dispatch_id'])}.json"
    real_lock_users = reaper._lock_users
    rewrote = False

    def lock_then_rewrite(ids, *args, **kwargs):
        nonlocal rewrote
        if not rewrote and ids == {home.name}:
            rewritten = json.loads(sibling_path.read_text(encoding="utf-8"))
            rewritten.update(state="running", codex_home=str(home))
            sibling_path.write_text(json.dumps(rewritten), encoding="utf-8")
            rewrote = True
        return real_lock_users(ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_lock_users", lock_then_rewrite)
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert rewrote
    assert home.is_dir()
    assert (home / "state.sqlite").is_file()
    assert report["deleted_count"] == 0
    assert report["codex_home_maintenance"]["kept_reasons"]["used_by_non_terminal_record"] == 1


def test_budget_home_deletion_reloads_ledger_after_lsof(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-lsof-row-rewrite")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    sibling = _record(ledger, "budget-existing-sibling", engine="codex")
    sibling_path = ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(sibling['dispatch_id'])}.json"
    calls = []

    def rewrite_during_lsof(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        rewritten = json.loads(sibling_path.read_text(encoding="utf-8"))
        rewritten.update(state="running", codex_home=str(home))
        sibling_path.write_text(json.dumps(rewritten), encoding="utf-8")
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", rewrite_during_lsof)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert calls == [[home]]
    assert home.is_dir()
    assert (home / "state.sqlite").is_file()
    assert report["deleted_count"] == 0
    assert report["codex_home_maintenance"]["kept_reasons"]["used_by_non_terminal_record"] == 1


def test_budget_does_not_delete_a_home_kept_by_maintenance_in_same_sweep(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "same-sweep-protection")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    calls = []

    def open_state(paths, *, deadline=None, **_kwargs):
        calls.append(tuple(paths))
        result = len(calls) > 1
        return {
            os.path.abspath(path): (result, "" if result else "lsof_error")
            for path in paths
        }

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", open_state)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert home.is_dir()
    assert calls == [(home,)]
    assert report["codex_home_maintenance"]["kept_reasons"]["lsof_error"] == 1
    assert report["deleted_count"] == 0


def test_codex_home_retention_deletes_old_rollout_home_without_budget(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-rollout-home")
    sessions = home / "sessions"
    sessions.mkdir()
    rollout = sessions / "rollout-kept.jsonl"
    rollout.write_text("resume", encoding="utf-8")
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert not home.exists()
    assert report["codex_home_maintenance"]["would_delete_count"] == 1
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert report["deleted_count"] == 1


def test_codex_home_retention_unlinks_symlinks_without_following_targets(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "symlinked-cache-home")
    sessions = home / "sessions"
    sessions.mkdir()
    (sessions / "rollout-kept.jsonl").write_text("resume", encoding="utf-8")
    cache = home / "cache"
    cache.mkdir()
    outside = tmp_path / "outside-cache"
    outside.write_text("outside", encoding="utf-8")
    (cache / "link").symlink_to(outside)
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    _clear_session_open_state(monkeypatch)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert not home.exists()
    assert outside.read_text(encoding="utf-8") == "outside"
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert report["deleted_count"] == 1


def test_codex_home_retention_unlinks_sessions_symlink_without_following_target(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    home = _home(homes, "budget-symlink-home")
    (home / "auth.json").write_bytes(b"auth" * 128)
    outside = tmp_path / "outside-session-data"
    outside.mkdir()
    marker = outside / "keep.txt"
    marker.write_text("outside", encoding="utf-8")
    (home / "sessions").symlink_to(outside, target_is_directory=True)
    _record(
        ledger, home.name, engine="codex", codex_session_id=SESSION_A,
        codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    _clear_session_open_state(monkeypatch)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        include_housekeeping=True,
    )

    assert not home.exists()
    assert marker.read_text(encoding="utf-8") == "outside"
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert report["deleted_count"] == 1


def test_scheduled_sweep_reclaims_old_terminal_home_after_slow_work(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "old-terminal-with-session"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"database")
    sessions = home / "sessions"
    sessions.mkdir()
    (sessions / "rollout-old.jsonl").write_text("resume", encoding="utf-8")
    _record(
        ledger, home.name, ended_at=NOW - dt.timedelta(days=8),
        engine="codex", codex_session_id=SESSION_A, codex_home=str(home),
    )
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )

    result = reaper._run_sweep_body(
        homes_dir=homes, ledger_dir=ledger, now=NOW, identity_probe=_dead,
    )

    assert not home.exists()
    maintenance = result["artifacts"]["codex_home_maintenance"]
    assert maintenance["deleted_count"] == 1
    assert maintenance["would_delete_count"] == 1
    assert maintenance["would_delete_bytes"] > 0
    assert result["artifacts"]["deleted_count"] == 1


def test_codex_home_dry_run_keeps_resume_and_disposable_state(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    sessions = home / "sessions"
    sessions.mkdir()
    rollout = sessions / "rollout-kept.jsonl"
    rollout.write_text("resume", encoding="utf-8")
    kept = {
        "auth.json": b"auth", "config.toml": b"config", "hooks.json": b"hooks",
        "installation_id": b"installation",
    }
    for name, content in kept.items():
        (home / name).write_bytes(content)
    targets = (".tmp", "cache", "plugins", "shell_snapshots", "thread-writer-locks")
    for name in targets:
        directory = home / name
        directory.mkdir()
        (directory / "junk").write_bytes(b"junk")
    database = home / "thread.sqlite"
    database.write_bytes(b"db")
    Path(f"{database}-wal").write_bytes(b"wal")
    Path(f"{database}-shm").write_bytes(b"shm")
    orphan_wal = home / "orphan.sqlite-wal"
    orphan_wal.write_bytes(b"orphan wal")
    orphan_shm = home / "orphan.sqlite-shm"
    orphan_shm.write_bytes(b"orphan shm")
    (home / "models_cache.json").write_text("{}", encoding="utf-8")
    _set_tree_mtime(home, (NOW - dt.timedelta(days=8)).timestamp())

    result = _run_codex_maintenance(homes, ledger)

    assert result["would_delete_count"] == 1
    assert result["would_delete_bytes"] > 0
    assert result["deleted_count"] == 0
    assert sessions.is_dir() and rollout.read_text(encoding="utf-8") == "resume"
    assert all((home / name).read_bytes() == content for name, content in kept.items())
    assert database.read_bytes() == b"db"
    assert Path(f"{database}-wal").read_bytes() == b"wal"
    assert Path(f"{database}-shm").read_bytes() == b"shm"
    assert orphan_wal.read_bytes() == b"orphan wal"
    assert orphan_shm.read_bytes() == b"orphan shm"
    assert (home / "models_cache.json").read_text(encoding="utf-8") == "{}"
    assert all((home / name / "junk").read_bytes() == b"junk" for name in targets)
    assert (home / ".tmp" / "junk").read_bytes() == b"junk"


def test_codex_home_keeps_sqlite_and_wal_before_retention_window(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, record = _codex_maintenance_fixture(tmp_path, monkeypatch)
    sessions = home / "sessions"
    sessions.mkdir()
    (sessions / "rollout-kept.jsonl").write_text("resume", encoding="utf-8")
    database = home / "state.sqlite"
    wal = Path(f"{database}-wal")
    shm = Path(f"{database}-shm")
    wal.write_bytes(b"wal")
    shm.write_bytes(b"shm")
    _set_tree_mtime(home, (NOW - dt.timedelta(hours=5)).timestamp())
    record["ended_at"] = (
        NOW - dt.timedelta(hours=5)
    ).isoformat().replace("+00:00", "Z")
    (ledger / f"{reaper.goalflight_compat.safe_dispatch_filename(home.name)}.json").write_text(
        json.dumps(record), encoding="utf-8",
    )
    result = _run_codex_maintenance(homes, ledger, delete=True)

    assert database.is_file()
    assert wal.is_file()
    assert shm.is_file()
    assert result["would_delete_count"] == 0
    assert result["kept_reasons"]["recently_modified"] == 1


def _grok_archive_fixture(
    tmp_path: Path, monkeypatch, *, session_id: str = SESSION_B,
) -> tuple[Path, Path, Path, Path]:
    home = tmp_path / "home"
    home.mkdir(mode=0o700, exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    accounts = home / ".goal-flight" / "accounts"
    session = accounts / "acct" / "grok" / ".grok" / "sessions" / "cwd" / session_id
    session.mkdir(parents=True)
    (session / "chat.json").write_text("chat", encoding="utf-8")
    (session / "nested").mkdir()
    (session / "nested" / "result.json").write_text("result", encoding="utf-8")
    _set_tree_mtime(session, (NOW - dt.timedelta(days=8)).timestamp())
    ledger = tmp_path / "ledger"
    ledger.mkdir()
    _record(
        ledger, "tracked-grok", engine="grok", engine_session_id=SESSION_A,
    )
    return accounts, home / ".goal-flight" / "archive" / "grok-sessions", session, ledger


def _clear_session_open_state(monkeypatch) -> None:
    monkeypatch.setattr(
        reaper, "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, **_kwargs: {os.path.abspath(path): (True, "") for path in paths},
    )


def test_grok_orphan_archive_is_report_only(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    tracked = session.parent / SESSION_A
    tracked.mkdir()
    (tracked / "chat.json").write_text("tracked", encoding="utf-8")
    _set_tree_mtime(tracked, (NOW - dt.timedelta(days=8)).timestamp())
    recent = session.parent / "recent-session"
    recent.mkdir()
    (recent / "chat.json").write_text("recent", encoding="utf-8")
    _set_tree_mtime(recent, (NOW - dt.timedelta(days=1)).timestamp())
    _clear_session_open_state(monkeypatch)
    monkeypatch.setattr(
        reaper.subprocess, "run",
        lambda *args, **kwargs: pytest.fail("report-only mode must not run archive tools"),
    )

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert result["would_archive_count"] == 1
    assert result["would_archive_bytes"] > 0
    assert result["archived_count"] == 0
    assert result["reclaimed_bytes"] == 0
    assert session.is_dir()
    assert tracked.is_dir()
    assert recent.is_dir()
    assert not archive_root.exists()


@pytest.mark.parametrize("reason", ["lsof_hit", "lsof_error"])
def test_grok_orphan_archive_fails_closed_on_initial_open_state(
    tmp_path: Path, monkeypatch, reason: str,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    calls = []

    def open_state(paths, *, deadline=None, **_kwargs):
        calls.append(list(paths))
        return {os.path.abspath(path): (False, reason) for path in paths}

    monkeypatch.setattr(reaper, "_legacy_scratch_process_snapshot", open_state)

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert calls == [[session]]
    assert session.is_dir()
    assert result["archived_count"] == 0
    expected = "session_open" if reason == "lsof_hit" else reason
    assert result["kept_reasons"][expected] == 1


def test_grok_orphan_archive_never_follows_session_symlinks(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    outside = tmp_path / "outside-session-target"
    outside.mkdir()
    outside_file = outside / "keep.txt"
    outside_file.write_text("outside", encoding="utf-8")
    (session / "link-to-outside").symlink_to(outside, target_is_directory=True)
    root_link = session.parent / "session-link"
    root_link.symlink_to(outside, target_is_directory=True)
    _set_tree_mtime(session, (NOW - dt.timedelta(days=8)).timestamp())
    _clear_session_open_state(monkeypatch)

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert result["would_archive_count"] == 1
    assert result["archived_count"] == 0
    assert session.is_dir()
    assert root_link.is_symlink()
    assert outside_file.read_text(encoding="utf-8") == "outside"


def test_grok_orphan_archive_skips_symlinked_session_root_before_snapshot(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    outside = tmp_path / "outside-session-root"
    outside.mkdir()
    root_link = session.parent / "symlink-session"
    root_link.symlink_to(outside, target_is_directory=True)
    _set_tree_mtime(session, (NOW - dt.timedelta(days=1)).timestamp())
    original_snapshot = reaper._tree_snapshot
    snapshot_calls = []

    def accept_symlink_root(path):
        path = Path(path)
        if path == root_link:
            snapshot_calls.append(path)
            return {
                "entries": {root_link.name}, "fingerprints": {root_link.name: ("same",)},
                "newest_mtime": (NOW - dt.timedelta(days=8)).timestamp(),
                "allocated_bytes": 1, "has_symlink": False,
            }
        return original_snapshot(path)

    monkeypatch.setattr(reaper, "_tree_snapshot", accept_symlink_root)
    _clear_session_open_state(monkeypatch)
    archive_commands = []

    def record_archive_command(args, **kwargs):
        archive_commands.append(args)
        raise AssertionError("report-only mode must not run archive tools")

    monkeypatch.setattr(reaper.subprocess, "run", record_archive_command)
    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert snapshot_calls == []
    assert archive_commands == []
    assert root_link.is_symlink()
    assert session.is_dir()
    assert result["archived_count"] == 0
    assert result["kept_reasons"]["symlink_session"] == 1


def test_grok_orphan_archive_refuses_unreadable_ledger_row(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    (ledger / "unreadable.json").write_text("{", encoding="utf-8")
    _clear_session_open_state(monkeypatch)

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert result["refused"] is True
    assert result["refusal_reason"] == "ledger unreadable or incomplete"
    assert session.is_dir()


def test_grok_orphan_archive_refuses_conflicting_session_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    _record(
        ledger, "conflicting-grok", engine="grok",
        engine_session_id=SESSION_A, codex_session_id=SESSION_B,
    )
    _clear_session_open_state(monkeypatch)

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert result["refused"] is True
    assert result["refusal_reason"] == "session identity indeterminate"
    assert session.is_dir()


def test_grok_orphan_archive_refuses_empty_session_id_ledger(
    tmp_path: Path, monkeypatch,
) -> None:
    accounts, archive_root, session, ledger = _grok_archive_fixture(tmp_path, monkeypatch)
    for record_path in ledger.glob("*.json"):
        record_path.unlink()

    result = reaper._run_grok_orphan_archive(
        ledger_dir=ledger, now=NOW, delete=True,
        accounts_dir=accounts, archive_root=archive_root,
    )

    assert result["refused"] is True
    assert result["refusal_reason"] == "ledger returned no session ids"
    assert session.is_dir()


def test_dispatch_retention_reports_housekeeping_counts(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    codex = {
        "deleted_count": 1, "deleted_bytes": 40,
        "would_delete_count": 1, "would_delete_bytes": 40,
        "kept_reasons": {},
    }
    grok = {"archived_count": 3, "archived_bytes": 50, "archive_file_bytes": 20}
    monkeypatch.setattr(reaper, "_run_codex_home_maintenance", lambda **_kwargs: codex)
    monkeypatch.setattr(reaper, "_run_grok_orphan_archive", lambda **_kwargs: grok)

    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        pidfile_dir=pidfiles, now=NOW, identity_probe=_dead,
        delete=False, include_housekeeping=True,
    )

    assert report["codex_home_maintenance"] == codex
    assert report["grok_orphan_archive"] == grok


def test_sweep_deletion_matches_deployed_base(tmp_path: Path, monkeypatch) -> None:
    source = subprocess.check_output(
        ["git", "show", "aa130f1b:scripts/goalflight_reap_dispatch_homes.py"],
        cwd=ROOT, text=True,
    )
    baseline: dict[str, object] = {"__name__": "goalflight_reaper_deployed_base"}
    exec(compile(source, "goalflight_reaper_deployed_base.py", "exec"), baseline)
    revised: dict[str, object] = {"__name__": "goalflight_reaper_revised"}
    revised_source = Path(reaper.__file__).read_text(encoding="utf-8")
    exec(compile(revised_source, "goalflight_reaper_revised.py", "exec"), revised)

    dead_worker = subprocess.Popen(
        [sys.executable, "-c", "pass"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    dead_pid = dead_worker.pid
    dead_worker.wait(timeout=10)
    live_worker = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(120)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        time.sleep(0.05)
        live_identity = reaper.goalflight_ledger.process_identity(live_worker.pid)
        assert live_identity is not None
    except BaseException:
        live_worker.terminate()
        live_worker.wait(timeout=10)
        raise

    def stable_identity(record: dict) -> tuple[bool, str]:
        if record.get("worker_pid") == live_worker.pid:
            return True, "live"
        return False, "dead"

    def fixture(root: Path):
        homes = root / "codex-state" / "dispatch-homes"
        ledger = root / "state" / "runs.d"
        dispatch = root / "state" / "dispatch"
        pidfiles = root / "pidfiles"
        legacy = root / "legacy"
        task_store = root / "task-store"
        project_roots = (root / "project-a", root / "project-b")
        for path in (homes, ledger, dispatch, pidfiles, legacy, task_store):
            path.mkdir(parents=True)
        for project_root in project_roots:
            project_root.mkdir()
            _cow_git("init", "--quiet", "-b", "main", cwd=project_root)
            _cow_git("config", "user.name", "Goal Flight Test", cwd=project_root)
            _cow_git("config", "user.email", "test@example.invalid", cwd=project_root)
            _cow_git("commit", "--quiet", "--allow-empty", "-m", "base", cwd=project_root)
        import goalflight_worktree_pool

        def add_managed_worktree(project_root: Path, dispatch_id: str) -> Path:
            lease = goalflight_worktree_pool.acquire_worktree_seat(
                project_root, dispatch_id,
            )
            path = lease.path
            lease.release()
            return path

        removable = add_managed_worktree(project_roots[0], "gc-removable")
        late_owned = add_managed_worktree(project_roots[0], "gc-late-owned")
        _mark_managed_seat_reclaimable(
            ledger, project_roots[0], removable, "gc-removable",
        )
        _mark_managed_seat_reclaimable(
            ledger, project_roots[0], late_owned, "gc-late-owned",
        )
        live_owned = add_managed_worktree(project_roots[1], "gc-live-owner")
        fixtures = (
            ("old", dt.timedelta(days=5), dead_pid, None, project_roots[0]),
            ("recent", dt.timedelta(hours=12), dead_pid, None, project_roots[1]),
            ("live", dt.timedelta(days=5), live_worker.pid, live_identity, project_roots[1]),
        )
        # Codex-home cleanup has its own tests; this comparison isolates other artifacts.
        for dispatch_id, age, worker_pid, worker_identity, project_root in fixtures:
            record = {
                "schema": "goalflight.dispatch.v1", "dispatch_id": dispatch_id,
                "state": "complete", "ended_at": (NOW - age).isoformat().replace("+00:00", "Z"),
                "worker_pid": worker_pid,
                "project_root": str(project_root),
            }
            if worker_identity is not None:
                record["worker_identity"] = worker_identity
            filename = reaper.goalflight_compat.safe_dispatch_filename(dispatch_id)
            (ledger / f"{filename}.json").write_text(json.dumps(record), encoding="utf-8")
            (dispatch / f"{dispatch_id}.tail").write_text("tail", encoding="utf-8")
            scratch = dispatch / f"{dispatch_id}.scratch"
            scratch.mkdir()
            scratch_time = (NOW - age).timestamp()
            os.utime(scratch, (scratch_time, scratch_time))
        owner = {
            "schema": "goalflight.dispatch.v1",
            "dispatch_id": "gc-live-owner",
            "state": "running",
            "worker_pid": live_worker.pid,
            "worker_identity": live_identity,
            "worker_cwd": str(live_owned),
            "project_root": str(project_roots[1]),
        }
        owner_name = reaper.goalflight_compat.safe_dispatch_filename("gc-live-owner")
        (ledger / f"{owner_name}.json").write_text(json.dumps(owner), encoding="utf-8")
        (legacy / "old").mkdir()
        (legacy / "old" / "scratch.dat").write_bytes(b"legacy scratch")
        return (
            homes, ledger, dispatch, pidfiles, legacy, root,
            removable, live_owned, late_owned, project_roots,
        )

    def run(module_globals: dict[str, object], root: Path):
        calls: list[str] = []
        gc_ledger_reads: list[Path] = []
        gc_reports: list[dict[str, object]] = []
        module_globals["DISPATCH_ARTIFACT_BUDGET_BYTES"] = 0
        delete = module_globals["_delete_artifact"]

        def recording_delete(path, kind):
            calls.append(Path(path).relative_to(relative_root).as_posix())
            return delete(path, kind)

        module_globals["_delete_artifact"] = recording_delete
        real_remint_prune = "_prune_remint_archive_fleet" in module_globals
        if not real_remint_prune:
            # The deployed aa130f1b exec predates fleet pruning and has no call site.
            module_globals["_prune_remint_archive_fleet"] = (
                lambda *_args, **_kwargs: 0
            )
        import goalflight_worktree_gc
        import goalflight_worktree_pool
        import goalflight_seat_dedupe
        import goalflight_task

        with monkeypatch.context() as isolated:
            isolated.setenv("GOALFLIGHT_STATE_DIR", str(root / "state"))
            isolated.setenv("GOALFLIGHT_DISPATCH_DIR", str(root / "state" / "dispatch"))
            isolated.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(root / "codex-state"))
            isolated.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(root / "pidfiles"))
            isolated.setenv("GOALFLIGHT_PIDFILE_DIR", str(root / "pidfiles"))
            isolated.setenv("GOALFLIGHT_TASK_STORE_DIR", str(root / "task-store"))
            isolated.setenv("HOME", str(root / "home"))
            Path(root / "home").mkdir(parents=True)
            homes, ledger, dispatch, pidfiles, legacy, relative_root, removable, live_owned, late_owned, project_roots = fixture(root)
            archive_slot = goalflight_worktree_pool._remint_archive_slot_root(
                project_roots[1], live_owned,
            )
            older_archive = archive_slot / "20260930T000000.000000Z"
            kept_archive = archive_slot / "20261011T000000.000000Z"
            _seed_remint_archive(older_archive, project_roots[1], live_owned)
            _seed_remint_archive(kept_archive, project_roots[1], live_owned)
            late_owner_added = False
            original_index = goalflight_worktree_gc.ledger_index_for_dir

            def count_ledger_read(path, *args, **kwargs):
                nonlocal late_owner_added
                index = original_index(path, *args, **kwargs)
                gc_ledger_reads.append(Path(path))
                if not late_owner_added:
                    owner = {
                        "schema": "goalflight.dispatch.v1",
                        "dispatch_id": "gc-late-owner",
                        "state": "running",
                        "worker_pid": live_worker.pid,
                        "worker_identity": live_identity,
                        "worker_cwd": str(late_owned),
                        "project_root": str(project_roots[0]),
                    }
                    owner_name = reaper.goalflight_compat.safe_dispatch_filename(
                        "gc-late-owner"
                    )
                    (ledger / f"{owner_name}.json").write_text(
                        json.dumps(owner), encoding="utf-8",
                    )
                    late_owner_added = True
                return index

            def capture_gc_report(*args, **kwargs):
                result = original_gc_main(*args, **kwargs)
                try:
                    gc_reports.append(json.loads(sys.stdout.getvalue()))
                except (AttributeError, json.JSONDecodeError):
                    pass
                return result

            module_globals["_legacy_claude_scratch_dir"] = lambda: legacy
            module_globals["_legacy_scratch_process_gate"] = lambda _path: (True, "")
            module_globals["_home_process_snapshot"] = lambda paths, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            }
            module_globals["_legacy_scratch_process_snapshot"] = lambda paths, *, deadline=None, **_kwargs: {
                os.path.abspath(path): (True, "") for path in paths
            }
            original_gc_main = goalflight_worktree_gc.main
            isolated.setattr(
                goalflight_worktree_pool, "_process_cwd_snapshot",
                lambda *, timeout_s, deadline=None: [],
            )
            isolated.setattr(goalflight_worktree_gc, "ledger_index_for_dir", count_ledger_read)
            isolated.setattr(goalflight_worktree_gc, "main", capture_gc_report)
            isolated.setattr(
                goalflight_worktree_pool, "reap_read_only_worktrees",
                lambda _root, *, deadline=None: None,
            )
            isolated.setattr(goalflight_task, "read_project_registry", lambda: [])
            isolated.setattr(
                goalflight_task, "resolve_state_base_dir", lambda: root / "task-store"
            )
            isolated.setattr(
                goalflight_seat_dedupe, "_dedupe_pools",
                lambda roots, **_kwargs: {
                    "seats_scanned": 0, "files_cloned": 0,
                    "bytes_shared": 0, "errors": [],
                },
            )
            isolated.setattr(
                goalflight_seat_dedupe, "_seat_has_open_handles",
                lambda *_args, **_kwargs: False,
            )
            report = module_globals["_run_sweep_body"](
                homes_dir=homes, ledger_dir=ledger, now=NOW,
                identity_probe=stable_identity,
            )
            if real_remint_prune:
                assert report["remint_archives_pruned"] == 1, report["cleanup_errors"]
                assert not older_archive.exists()
            else:
                assert older_archive.is_dir()
            assert kept_archive.is_dir()
        artifacts = report["artifacts"]
        accounting = {
            key: artifacts[key] for key in (
                "budget_measurable", "legacy_eligible_count",
                "legacy_eligible_bytes", "legacy_deleted_count",
                "legacy_deleted_bytes", "legacy_would_delete_count",
                "legacy_would_delete_bytes", "legacy_kept_reasons",
            )
        }
        gc_entries = []
        for gc_report in gc_reports:
            for entry in gc_report.get("entries", []):
                path = Path(entry["path"])
                conditions = entry.get("conditions", {})
                unowned = conditions.get("unowned", {})
                gc_entries.append({
                    "path": path.relative_to(relative_root).as_posix(),
                    "decision": entry.get("decision"),
                    "reason": str(entry.get("reason", "")).replace(
                        str(relative_root), "<root>"
                    ),
                    "outcome": entry.get("outcome"),
                    "unowned_verdict": unowned.get("verdict"),
                    "unowned_reason": str(unowned.get("reason", "")).replace(
                        str(relative_root), "<root>"
                    ),
                })
        sweep = {
            "worktree_gc": report["worktree_gc"],
            "worktree_gc_removals": sorted(
                Path(path).relative_to(relative_root).as_posix()
                for path in report["worktree_gc_removals"]
            ),
            "worktree_gc_entries": sorted(gc_entries, key=lambda entry: entry["path"]),
            "cleanup_errors": report["cleanup_errors"],
        }
        expected_worktrees = {
            name: path.relative_to(relative_root).as_posix()
            for name, path in (
                ("removable", removable),
                ("live_owned", live_owned),
                ("late_owned", late_owned),
            )
        }
        outside_dispatch_gc = [
            path for path in calls if not path.startswith("state/dispatch/")
        ]
        dispatch_gc_deletions = [
            path for path in calls if path.startswith("state/dispatch/")
        ]
        return (
            sorted(outside_dispatch_gc), accounting, sweep, gc_ledger_reads,
            expected_worktrees, sorted(dispatch_gc_deletions), artifacts.get("dispatch_gc"),
        )

    try:
        deployed = run(baseline, tmp_path / "deployed")
        actual = run(revised, tmp_path / "revised")
    finally:
        live_worker.terminate()
        live_worker.wait(timeout=10)
    # The revised legacy-scratch gate intentionally retains this row because
    # its ledger record has no hostname evidence; the deployed base deleted it.
    assert deployed[0] == ["legacy/old"]
    assert actual[0] == []
    changed_legacy_counters = {
        "legacy_eligible_count", "legacy_eligible_bytes", "legacy_deleted_count",
        "legacy_deleted_bytes", "legacy_kept_reasons",
    }
    assert {
        key for key in actual[1] if actual[1][key] != deployed[1][key]
    } == changed_legacy_counters
    assert actual[1]["legacy_eligible_count"] == 0
    assert actual[1]["legacy_eligible_bytes"] == 0
    assert actual[1]["legacy_deleted_count"] == 0
    assert actual[1]["legacy_deleted_bytes"] == 0
    assert actual[1]["legacy_kept_reasons"] == {"hostname_unknown": 1}
    assert {
        key: value for key, value in actual[1].items()
        if key not in changed_legacy_counters
    } == {
        key: value for key, value in deployed[1].items()
        if key not in changed_legacy_counters
    }
    assert actual[2]["worktree_gc"] == deployed[2]["worktree_gc"]
    assert actual[2]["cleanup_errors"] == deployed[2]["cleanup_errors"]
    assert actual[2]["worktree_gc_removals"] == []
    assert actual[2]["worktree_gc_entries"] == []
    # The t-547 apply path performs the required final evaluate_seat pass
    # under its action locks, adding two fresh ledger snapshots to both
    # reaper implementations. The revised sweep still saves one initial read.
    assert len(deployed[3]) == 6
    assert len(actual[3]) == 5
    assert all(path == tmp_path / "deployed" / "state" / "runs.d" for path in deployed[3])
    assert all(path == tmp_path / "revised" / "state" / "runs.d" for path in actual[3])
    assert deployed[4] == actual[4]
    assert actual[5] == []
    assert actual[6]["mode"] == "dry-run"
    assert actual[6]["removed_count"] == 0
    assert actual[6]["compressed_count"] == 0


def test_scratch_short_minimum_age_is_rechecked_under_lock(
    tmp_path: Path, monkeypatch
) -> None:
    homes, ledger, dispatch, pidfiles = _fixture_tree(tmp_path, monkeypatch)
    monkeypatch.setattr(reaper, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    dispatch_id = "locked-seven-hour-scratch"
    scratch = _scratch_dir(dispatch, dispatch_id)
    tail = dispatch / f"{dispatch_id}.tail"
    tail.write_bytes(b"tail")
    home = _home(homes, dispatch_id)
    record_path = ledger / f"{dispatch_id}.json"
    _record(ledger, dispatch_id, ended_at=NOW - dt.timedelta(days=5))
    updated = False

    def age_moves_during_scan(_record: dict) -> tuple[bool, str]:
        nonlocal updated
        if not updated:
            record = json.loads(record_path.read_text(encoding="utf-8"))
            record["ended_at"] = (NOW - dt.timedelta(hours=7)).isoformat().replace("+00:00", "Z")
            record_path.write_text(json.dumps(record), encoding="utf-8")
            updated = True
        return _dead(_record)

    report = _run(homes, ledger, dispatch, pidfiles, probe=age_moves_during_scan)

    assert updated
    assert scratch.is_dir()
    assert home.is_dir() and tail.is_file()
    assert report["scratch_eligible_count"] == 0
    assert report["scratch_would_delete_count"] == 0
    assert report["scratch_deleted_count"] == 0


def test_artifact_scan_exhaustion_cannot_consume_home_deletion_budget(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, home, _record_row = _codex_maintenance_fixture(tmp_path, monkeypatch)
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    scans = []

    def exhaust_artifact_scan(*_args, scan_status=None, **kwargs):
        assert not home.exists()
        scans.append(kwargs["deadline"])
        clock[0] = 1000.0
        scan_status["complete"] = False
        return {}, {}

    monkeypatch.setattr(reaper, "_scan_dispatch_artifacts", exhaust_artifact_scan)
    report = reaper._run_dispatch_retention(
        homes_dir=homes, ledger_dir=ledger, now=NOW,
        identity_probe=_dead, delete=True, include_housekeeping=True,
        deadline=100.0,
    )

    assert scans
    assert report["codex_home_maintenance"]["deleted_count"] == 1
    assert not home.exists()


@pytest.mark.parametrize("apply", [False, True])
def test_homes_only_cli_skips_other_retention_phases(
    tmp_path: Path, monkeypatch, capsys, apply: bool,
) -> None:
    homes, ledger, home, _record_row = _codex_maintenance_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(goalflight_ledger, "identity_matches", _dead)

    def unexpected_phase(*_args, **_kwargs):
        pytest.fail("homes-only must not enter another sweep phase")

    for name in (
        "_run_dispatch_scratch_phase", "_scan_dispatch_artifacts",
        "_run_grok_orphan_archive", "run_retention_sweep",
        "_dry_run_remint_archive_fleet",
    ):
        monkeypatch.setattr(reaper, name, unexpected_phase)
    args = [
        "--homes-only", "--json", "--homes-dir", str(homes),
        "--ledger-dir", str(ledger), "--apply" if apply else "--dry-run",
    ]
    assert reaper.main(args) == 0
    report = json.loads(capsys.readouterr().out)["codex_home_maintenance"]
    assert report["deleted_count" if apply else "would_delete_count"] == 1
    assert home.exists() is not apply


def test_homes_only_resumes_unfinished_cursor(tmp_path, monkeypatch, capsys):
    homes, ledger, home, _row = _codex_maintenance_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(goalflight_ledger, "identity_matches", _dead)
    original = reaper._codex_home_eligibility
    cursor = goalflight_ledger.state_dir() / "homes-retention-cursor.json"

    def paused(*_args, **_kwargs):
        return {"eligible": False, "reason": "home_timeout"}

    args = ["--homes-only", "--homes-dir", str(homes), "--ledger-dir", str(ledger), "--apply"]
    monkeypatch.setattr(reaper, "_codex_home_eligibility", paused)
    assert reaper.main(args) == 1
    captured = capsys.readouterr()
    assert "INCOMPLETE: codex-home-retention" in captured.err
    assert "not_reached=1" in captured.err
    assert json.loads(cursor.read_text())["remaining"] == [home.name]
    assert home.is_dir()

    # A new path is considered on the next full run, after this cursor clears.
    later = homes / "new-home"
    later.mkdir(mode=0o700)
    checked = []

    def check(path, **kwargs):
        checked.append(path)
        return original(path, **kwargs)

    monkeypatch.setattr(reaper, "_codex_home_eligibility", check)
    assert reaper.main(args) == 0
    assert checked and set(checked) == {home}
    assert not home.exists()
    assert later.is_dir()
    assert json.loads(cursor.read_text())["remaining"] == []


def test_homes_only_cli_reports_incomplete_and_exits_nonzero(
    tmp_path: Path, monkeypatch, capsys,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    reports = {
        "schema": reaper.SCHEMA,
        "mode": "dry-run",
        "codex_home_maintenance": {
            "incomplete": True,
            "incomplete_reason": "sweep_deadline",
            "home_count": 3,
            "would_delete_count": 1,
            "would_delete_bytes": 123,
            "deleted_count": 0,
            "deleted_bytes": 0,
            "kept_reasons": {"recent": 1},
            "not_reached_count": 1,
            "resume_from": "home-c",
        },
    }
    observed = {}

    def incomplete(**kwargs):
        observed.update(kwargs)
        return reports

    monkeypatch.setattr(reaper, "_clear_darwin_background_role", lambda: None)
    monkeypatch.setattr(reaper, "_run_dispatch_retention", incomplete)

    result = reaper.main([
        "--homes-only", "--json", "--homes-dir", str(homes),
        "--ledger-dir", str(ledger), "--dry-run",
    ])

    assert result == 1
    assert observed["deadline"] is None
    assert capsys.readouterr().err.count("INCOMPLETE: codex-home-retention") == 1


@pytest.mark.parametrize("postboot_write", [False, True])
def test_homes_only_apply_defers_preboot_recordless_home_until_tree_scan(
    tmp_path: Path, monkeypatch, capsys, postboot_write: bool,
) -> None:
    homes, ledger, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    home = homes / "recordless-preboot-homes-only"
    home.mkdir(mode=0o700)
    state = home / "state.sqlite"
    state.write_bytes(b"home state")
    now = dt.datetime.now(dt.timezone.utc)
    activity = (now - dt.timedelta(days=3)).timestamp()
    _set_tree_mtime(home, activity)
    _set_home_creation_age(monkeypatch, home, activity)
    if postboot_write:
        recent = (now - dt.timedelta(hours=1)).timestamp()
        os.utime(state, (recent, recent))
    _set_missing_record_clock(
        monkeypatch,
        boot_time=(now - dt.timedelta(days=2)).timestamp(),
        uptime=dt.timedelta(days=2).total_seconds(),
    )
    monkeypatch.setattr(goalflight_ledger, "identity_matches", _dead)
    args = [
        "--homes-only", "--json", "--homes-dir", str(homes),
        "--ledger-dir", str(ledger), "--apply",
    ]

    assert reaper.main(args) == 0
    report = json.loads(capsys.readouterr().out)["codex_home_maintenance"]

    if postboot_write:
        assert home.is_dir()
        assert report["deleted_count"] == 0
    else:
        assert not home.exists()
        assert report["deleted_count"] == 1


@pytest.mark.parametrize("apply", [False, True])
def test_homes_only_cli_skips_when_full_sweep_lock_is_held(
    tmp_path: Path, monkeypatch, capsys, apply: bool,
) -> None:
    homes, ledger, home, _record_row = _codex_maintenance_fixture(tmp_path, monkeypatch)
    lock = goalflight_ledger.state_dir() / "retention-sweep.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)

    def unexpected_retention(**_kwargs):
        pytest.fail("a held sweep lock must prevent reconciliation and deletion")

    monkeypatch.setattr(reaper, "_run_dispatch_retention", unexpected_retention)
    with lock.open("a+") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert reaper.main([
            "--homes-only", "--json", "--homes-dir", str(homes),
            "--ledger-dir", str(ledger), "--apply" if apply else "--dry-run",
        ]) == 0

    assert capsys.readouterr().out == "SKIP: homes-only retention: already_running\n"
    assert home.is_dir()
    assert (home / "state.sqlite").read_bytes() == b"database"


@pytest.mark.parametrize("delete", [False, True])
@pytest.mark.parametrize("snapshot_ok", [False, True])
def test_home_pass_bounds_system_snapshots_for_many_homes(tmp_path, monkeypatch, delete, snapshot_ok):
    real_snapshot = reaper._home_process_snapshot
    homes, ledger, _dispatch, candidates = _many_codex_maintenance_homes(
        tmp_path, monkeypatch, 60,
    )
    monkeypatch.setattr(reaper, "_home_process_snapshot", real_snapshot)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **kw: [])
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    calls = []

    def system_snapshot(command, **kwargs):
        calls.append(command)
        clock[0] += 2.7
        return subprocess.CompletedProcess(command, 0 if snapshot_ok else 1, "p1\nn/usr/bin/worker\n", "")

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", system_snapshot)
    report = _run_codex_maintenance(
        homes, ledger, delete=delete, final_checks=True, deadline=180.0,
    )
    if not snapshot_ok:
        assert report["would_delete_count"] == 0
        assert report["deleted_count"] == 0
        assert report["kept_reasons"]["lsof_error"] == len(candidates)
        assert all(home.exists() for home in candidates)
    elif delete:
        assert 0 < report["deleted_count"] < len(candidates)
        assert report["would_delete_count"] >= report["deleted_count"]
        assert report["not_reached_count"] > 0
    else:
        assert report["would_delete_count"] == len(candidates)
        assert report["deleted_count"] == 0
    assert calls
    assert all(command == ["lsof", "-nP", "-F", "n"] for command in calls)
    if delete:
        assert len(calls) <= len(candidates) * (2 if snapshot_ok else 1)
    assert "census_pass_bound" not in report["kept_reasons"]


def test_home_system_snapshot_matches_cwd_files_and_path_boundaries(tmp_path, monkeypatch):
    homes = [tmp_path / name for name in ("cwd", "file", "clear")]
    output = f"p11\nn{homes[0]}\np12\nn{homes[1]}/state.sqlite (deleted)\nn{homes[2]}-sibling/data\n"
    monkeypatch.setattr(
        reaper.goalflight_subprocess, "run_with_deadline",
        lambda command, **kw: subprocess.CompletedProcess(command, 0, output, ""),
    )
    result = reaper._home_process_snapshot(
        homes, deadline=None, census_diagnostics={}, process_path_cache={},
    )
    assert list(result.values()) == [(False, "lsof_hit"), (False, "lsof_hit"), (True, "")]


@pytest.mark.parametrize("failure", ["exit", "stderr", "timeout", "empty", "truncated"])
def test_home_system_snapshot_failure_keeps_every_home_without_retry(tmp_path, monkeypatch, failure):
    calls = []
    def snapshot(command, **kwargs):
        calls.append(command)
        if failure == "timeout":
            raise subprocess.TimeoutExpired(command, 30)
        return subprocess.CompletedProcess(
            command, 1 if failure == "exit" else 0,
            "" if failure == "empty" else "p1\nn/usr/bin/test" + ("" if failure == "truncated" else "\n"),
            "lsof: incomplete census" if failure == "stderr" else "",
        )
    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot)
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    cache = {}
    expected_reason = "lsof_timeout" if failure == "timeout" else "lsof_error"
    for index in range(100):
        clock[0] += 10.0
        home = tmp_path / str(index)
        assert reaper._home_process_snapshot(
            [home], deadline=None, census_diagnostics={}, process_path_cache=cache,
        ) == {str(home): (False, expected_reason)}
    assert len(calls) == 1


def test_home_system_snapshot_refreshes_after_180_seconds(tmp_path, monkeypatch):
    home = tmp_path / "home"
    clock = [0.0]
    calls = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    def snapshot(command, **kwargs):
        calls.append(command)
        path = "/usr/bin/test" if len(calls) == 1 else str(home / "new-reader")
        return subprocess.CompletedProcess(command, 0, f"p1\nn{path}\n", "")
    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot)
    cache = {}
    for instant, expected in ((0, True), (179, True), (180, False), (181, False)):
        clock[0] = instant
        result = reaper._home_process_snapshot(
            [home], deadline=None, census_diagnostics={}, process_path_cache=cache,
        )
        assert result[str(home)][0] is expected
    assert len(calls) == 2


@pytest.mark.parametrize("symlink", [False, True])
@pytest.mark.parametrize("new_reader", [False, True])
def test_home_removal_refreshes_11_second_snapshot_after_ledger_guard(
    tmp_path, monkeypatch, symlink, new_reader,
):
    real_snapshot = reaper._home_process_snapshot
    homes, ledger, home, _record_row = _codex_maintenance_fixture(tmp_path, monkeypatch)
    target = home
    if symlink:
        target = homes.parent / "owned-target"
        home.rename(target)
        home.symlink_to(target, target_is_directory=True)
    monkeypatch.setattr(reaper, "_home_process_snapshot", real_snapshot)
    import goalflight_worktree_pool
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **kw: [])
    clock = [0.0]
    calls = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def snapshot(command, **kwargs):
        calls.append(clock[0])
        path = "/usr/bin/test"
        if new_reader and len(calls) > 1:
            occupied = target if symlink else next(homes.glob(".reaping-*"))
            path = str(occupied / "new-reader")
        clock[0] += 2.7
        return subprocess.CompletedProcess(command, 0, f"p1\nn{path}\n", "")

    real_guard = reaper._codex_home_final_removal_reason
    guard_results = []
    def slow_ledger_guard(item, **kwargs):
        reason = real_guard(item, **kwargs)
        guard_results.append(reason)
        clock[0] = 15.0
        return reason

    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot)
    monkeypatch.setattr(reaper, "_codex_home_final_removal_reason", slow_ledger_guard)
    report = _run_codex_maintenance(homes, ledger, delete=True)

    expected_calls = [0.0, 2.7] if new_reader else [0.0, 2.7, 15.0]
    assert calls == expected_calls, (
        calls, guard_results, report["open_file_census"], clock[0],
    )
    assert guard_results == ([] if new_reader else [""])
    assert report["deleted_count"] == (0 if new_reader else 1)
    assert home.exists() is new_reader
    if new_reader:
        assert report["kept_reasons"]["open_file"] == 1
    if symlink:
        assert target.is_dir()


def test_final_home_snapshot_that_takes_over_10_seconds_keeps_pass_closed(tmp_path, monkeypatch):
    home = tmp_path / "home"
    clock = [0.0]
    calls = []
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    def snapshot(command, **kwargs):
        calls.append(command)
        clock[0] += 11.0
        return subprocess.CompletedProcess(command, 0, "p1\nn/usr/bin/test\n", "")
    monkeypatch.setattr(reaper.goalflight_subprocess, "run_with_deadline", snapshot)
    cache = {}
    opened, reason = reaper._final_home_process_snapshot(
        [home], deadline=None, census_diagnostics={}, process_path_cache=cache, max_age_seconds=10.0,
    )
    assert not reason
    assert opened[str(home)] == (False, "lsof_timeout")
    clock[0] = 100.0
    opened, reason = reaper._final_home_process_snapshot(
        [home], deadline=None, census_diagnostics={}, process_path_cache=cache, max_age_seconds=10.0,
    )
    assert opened[str(home)] == (False, "lsof_error")
    assert len(calls) == 1


@pytest.mark.parametrize("protection", [
    "unharvested_work", "death_cause", "reason", "outcome", "parent_dispatch_id",
    "codex_home_owner_dispatch_id", "requeued_from", "queue", "queue-colon",
])
def test_archive_protected_record_keeps_codex_home(tmp_path, monkeypatch, protection):
    homes, ledger_dir, _dispatch, _pidfiles = _fixture_tree(tmp_path, monkeypatch)
    dispatch_id = "task:123" if protection == "queue-colon" else "archive-protected-home"
    home = _home(homes, dispatch_id)
    fields = {}
    if protection in {"unharvested_work", "death_cause", "reason"}:
        fields[protection] = True if protection == "unharvested_work" else "unharvested_work_dirty"
    if protection == "outcome":
        fields["outcome"] = {"unharvested_work": True}
    _record(ledger_dir, dispatch_id, ended_at=NOW - dt.timedelta(days=8),
            engine="codex", codex_home=str(home), **fields)
    if protection in {"parent_dispatch_id", "codex_home_owner_dispatch_id", "requeued_from"}:
        _record(ledger_dir, "live-resume", state="running", **{protection: dispatch_id})
    if protection in {"queue", "queue-colon"}:
        queue = goalflight_dispatch_paths.dispatch_queue_dir()
        queue.mkdir(parents=True, exist_ok=True)
        (queue / "pending.json").write_text(json.dumps({"request": {"requeued_from": dispatch_id}}))
    result = goalflight_ledger.archive_terminal_records(now=NOW)
    assert result["moved"] == 0
    filename = goalflight_ledger.goalflight_compat.safe_dispatch_filename(dispatch_id)
    assert (ledger_dir / f"{filename}.json").exists()
    inventory = reaper._complete_record_inventory(ledger_dir)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger_dir, records=records, by_id=by_id,
        records_complete=True, now=NOW, identity_probe=_dead, delete=True,
    )
    assert home.is_dir(), report
    assert report["deleted_count"] == 0


def _old_codex_home_reference_index(records):
    by_realpath = {}
    unresolved_by_path = {}
    records_by_owner = {}
    for record in records:
        owner = record.get("codex_home_owner_dispatch_id")
        if isinstance(owner, (str, bytes)) and owner:
            records_by_owner.setdefault(
                reaper._canonical_home_id(owner), [],
            ).append(record)
        raw_home = record.get("codex_home")
        if not isinstance(raw_home, str) or not raw_home:
            continue
        try:
            path = Path(raw_home).expanduser()
            lexical = os.path.abspath(path)
            try:
                resolved = path.resolve(strict=True)
            except (OSError, RuntimeError):
                unresolved_by_path.setdefault(lexical, []).append(record)
                resolved = path.resolve(strict=False)
            by_realpath.setdefault(os.path.realpath(resolved), []).append(record)
        except (OSError, RuntimeError, ValueError):
            unresolved_by_path.setdefault(os.path.abspath(raw_home), []).append(record)
    return by_realpath, unresolved_by_path, records_by_owner


class _ReferenceIndexMutation(dict):
    def __init__(self, record, mutate):
        super().__init__(record)
        self._mutate = mutate
        self._mutated = False

    def get(self, key, default=None):
        if key == "codex_home_owner_dispatch_id" and not self._mutated:
            self._mutated = True
            self._mutate()
        return super().get(key, default)


def test_codex_home_reference_index_matches_old_resolver_randomized(tmp_path, monkeypatch):
    seed = 20261130
    rng = random.Random(seed)
    scenarios = (
        "existing", "missing", "wrong_case", "nfc_nfd", "symlinked_homes",
        "symlinked_ancestor", "symlink_middle", "symlink_leaf", "symlink_chain",
        "relative", "tilde", "non_utf8", "unreadable", "file_leaf", "link_loop",
        "inbuild_delete", "inbuild_create", "inbuild_retarget", "inbuild_recreate",
        "inbuild_parent_rename", "inbuild_parent_symlink", "review_enotdir",
        "review_transient", "review_shared_parent", "review_py312_loop",
        "record_append", "record_rewrite", "record_remove", "record_archive",
    )
    print(f"DIFFERENTIAL_SEED={seed} randomized_states=300")
    base = tmp_path.resolve()
    original_lstat, original_stat = os.lstat, os.stat

    def run(index_fn, state, scenario, token, noise_count):
        root = base / f"reference-state-{state}"
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir()
        user_home = root / "user"
        user_home.mkdir()
        physical_homes = root / "dispatch-homes"
        physical_homes.mkdir()
        homes = physical_homes
        leaf_name = f"home-{token}"
        leaf = homes / leaf_name
        leaf.mkdir()
        target_a, target_b = root / "target-a", root / "target-b"
        target_a.mkdir()
        target_b.mkdir()
        paths, mutations = [], {}
        chdir = False

        def add(path):
            paths.append(os.fspath(path))

        if scenario == "existing":
            add(leaf)
        elif scenario == "missing":
            add(homes / f"missing-{token}")
        elif scenario == "wrong_case":
            name = f"Case-{token}-AbC"
            (homes / name).mkdir()
            add(homes / name.swapcase())
        elif scenario == "nfc_nfd":
            name = unicodedata.normalize("NFC", f"home-é-{token}")
            (homes / name).mkdir()
            add(homes / unicodedata.normalize("NFD", name))
        elif scenario == "symlinked_homes":
            homes = root / "homes-alias"
            homes.symlink_to(physical_homes, target_is_directory=True)
            add(homes / leaf_name)
        elif scenario == "symlinked_ancestor":
            physical_homes = root / "physical" / "dispatch-homes"
            physical_homes.mkdir(parents=True)
            leaf = physical_homes / leaf_name
            leaf.mkdir()
            alias = root / "physical-alias"
            alias.symlink_to(physical_homes.parent, target_is_directory=True)
            homes = alias / "dispatch-homes"
            add(homes / leaf_name)
        elif scenario == "symlink_middle":
            alias = homes / "alias"
            alias.symlink_to(target_a, target_is_directory=True)
            (target_a / "child").mkdir()
            add(alias / "child")
        elif scenario in {"symlink_leaf", "symlink_chain"}:
            leaf.rmdir()
            target = target_a
            if scenario == "symlink_chain":
                target = root / "target-alias"
                target.symlink_to(target_a, target_is_directory=True)
            leaf.symlink_to(target, target_is_directory=True)
            add(leaf)
        elif scenario == "relative":
            add(os.path.relpath(leaf, root))
            chdir = True
        elif scenario == "tilde":
            homes = user_home / ".goal-flight" / "dispatch-homes"
            homes.mkdir(parents=True)
            leaf = homes / leaf_name
            leaf.mkdir()
            add(f"~/.goal-flight/dispatch-homes/{leaf_name}")
        elif scenario == "non_utf8":
            add(homes / os.fsdecode(b"non-utf8-\xff-" + str(token).encode()))
        elif scenario == "unreadable":
            add(leaf)
        elif scenario == "file_leaf":
            leaf.rmdir()
            leaf.write_text("file", encoding="utf-8")
            add(leaf)
        elif scenario == "link_loop":
            leaf.rmdir()
            leaf.symlink_to(leaf.name, target_is_directory=True)
            add(leaf)
        elif scenario == "inbuild_delete":
            add(leaf)
            add(leaf)
            mutations[1] = lambda: leaf.rmdir()
        elif scenario == "inbuild_create":
            leaf.rmdir()
            add(leaf)
            add(leaf)
            mutations[1] = lambda: leaf.mkdir()
        elif scenario in {"inbuild_retarget", "inbuild_recreate"}:
            leaf.rmdir()
            leaf.symlink_to(target_a, target_is_directory=True)
            add(leaf)
            add(leaf)
            if scenario == "inbuild_retarget":
                def retarget():
                    leaf.unlink()
                    leaf.symlink_to(target_b, target_is_directory=True)
                mutations[1] = retarget
            else:
                def recreate():
                    leaf.unlink()
                    leaf.mkdir()
                mutations[1] = recreate
        elif scenario in {"inbuild_parent_rename", "inbuild_parent_symlink"}:
            parent = homes / "parent"
            nested = parent / leaf_name
            parent.mkdir()
            nested.mkdir()
            add(nested)
            add(nested)
            def replace_parent():
                moved = root / "moved-parent"
                parent.rename(moved)
                if scenario == "inbuild_parent_rename":
                    parent.mkdir()
                else:
                    parent.symlink_to(moved, target_is_directory=True)
            mutations[1] = replace_parent
        elif scenario == "review_enotdir":
            route = root / "route"
            route.mkdir()
            (route / "file").write_text("file", encoding="utf-8")
            pivot = route / "pivot"
            pivot.symlink_to(target_a, target_is_directory=True)
            ref = route / "ref"
            ref.symlink_to("file/../pivot", target_is_directory=True)
            add(ref)
            add(ref)
            def retarget_pivot():
                pivot.unlink()
                pivot.symlink_to(leaf, target_is_directory=True)
            mutations[1] = retarget_pivot
        elif scenario in {"review_transient", "review_shared_parent"}:
            route = root / "route"
            route.mkdir()
            pivot = route / "pivot"
            pivot.symlink_to(target_a, target_is_directory=True)
            ref1, ref2 = route / "ref1", route / "ref2"
            ref1.symlink_to(pivot, target_is_directory=True)
            ref2.symlink_to(pivot, target_is_directory=True)
            add(ref1)
            add(ref2)
            if scenario == "review_transient":
                add(ref1)
                def retarget(target):
                    pivot.unlink()
                    pivot.symlink_to(target, target_is_directory=True)
                mutations[1] = lambda: retarget(target_b)
                mutations[2] = lambda: retarget(target_a)
            else:
                def retarget_shared():
                    pivot.unlink()
                    pivot.symlink_to(target_b, target_is_directory=True)
                mutations[1] = retarget_shared
        elif scenario == "review_py312_loop":
            other = root / "other"
            (other / "sub").mkdir(parents=True)
            (other / "H").symlink_to("H", target_is_directory=True)
            (user_home / "door").symlink_to(other / "sub", target_is_directory=True)
            add("~/door/../H")
        elif scenario == "record_append":
            add(leaf)
            add(leaf)
        elif scenario in {"record_rewrite", "record_remove", "record_archive"}:
            add(leaf)
            add(leaf)
            add(target_a)
            if scenario == "record_rewrite":
                def rewrite_record():
                    records[2]["codex_home"] = os.fspath(target_b)
                mutations[1] = rewrite_record
            elif scenario == "record_remove":
                mutations[1] = lambda: records.pop(2)
            else:
                def archive_record():
                    records[2]["_archived_record"] = True
                mutations[1] = archive_record

        paths.extend(os.fspath(homes / f"noise-{token}-{i}") for i in range(noise_count))
        records = [
            {"codex_home": path, "codex_home_owner_dispatch_id": f"owner-{state % 5}"}
            for path in paths
        ]
        if scenario == "record_append":
            def append_record():
                records.append({"codex_home": os.fspath(target_b)})
            mutations[1] = append_record
        for index, mutate in mutations.items():
            records[index] = _ReferenceIndexMutation(records[index], mutate)

        with monkeypatch.context() as local:
            local.setattr(reaper, "default_homes_dir", lambda: homes)
            local.setenv("HOME", os.fspath(user_home))
            if chdir:
                local.chdir(root)
            if scenario == "unreadable":
                denied_path = paths[0]
                def deny(path, *args, **kwargs):
                    if os.fsdecode(os.fspath(path)) == denied_path:
                        raise PermissionError(errno.EACCES, "injected unreadable path", denied_path)
                    return original_lstat(path, *args, **kwargs)
                def deny_stat(path, *args, **kwargs):
                    if os.fsdecode(os.fspath(path)) == denied_path:
                        raise PermissionError(errno.EACCES, "injected unreadable path", denied_path)
                    return original_stat(path, *args, **kwargs)
                local.setattr(os, "lstat", deny)
                local.setattr(os, "stat", deny_stat)
            return index_fn(records)

    for state in range(300):
        scenario = scenarios[state] if state < len(scenarios) else rng.choice(scenarios)
        token = f"{state}-{rng.getrandbits(24):06x}"
        noise_count = rng.randrange(3)
        expected = run(_old_codex_home_reference_index, state, scenario, token, noise_count)
        actual = run(reaper._codex_home_reference_index, state, scenario, token, noise_count)
        assert actual == expected, f"seed={seed} state={state} scenario={scenario}"
