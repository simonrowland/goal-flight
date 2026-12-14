from __future__ import annotations

import datetime as dt
import inspect
import json
import os
from pathlib import Path
import shutil
import socket
import time

import pytest

import test_goalflight_awake as awake_tests
import test_reap_dispatch_homes as reaper_tests


awake = awake_tests.awake
reaper = reaper_tests.reaper


def _identity(home: Path) -> dict[str, int]:
    snapshot_root = home.resolve(strict=True) if home.is_symlink() else home
    snapshot = reaper._tree_snapshot(snapshot_root)
    if hasattr(reaper, "_codex_home_awake_identity"):
        result = reaper._codex_home_awake_identity(home, snapshot)
        assert result is not None
        return result
    info = home.lstat()
    newest_mtime_ns = max(signature[5] for signature in snapshot["fingerprints"].values())
    return {
        "st_dev": info.st_dev,
        "st_ino": info.st_ino,
        "newest_mtime_ns": newest_mtime_ns,
    }


def _entry(age: float, finished_key: str | None, identity: dict[str, int]) -> dict:
    return {
        "awake_seconds": age,
        "finished_key": finished_key,
        **identity,
    }


def _write_age_state(
    state_dir: Path, *, boot_uuid: str, uptime_raw: float, wall_time: float,
    homes: dict[str, dict], legacy: bool = False,
) -> Path:
    path = state_dir / awake._LEGACY_STATE_FILENAME if legacy else (
        awake._namespace_paths(state_dir, "dispatch-homes")[0]
    )
    state = {
        "boot_uuid": boot_uuid,
        "uptime_raw": uptime_raw,
        "wall_time": wall_time,
        "hostname": socket.gethostname(),
        "uid": os.getuid(),
        "homes": homes,
    }
    if legacy:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(state), encoding="utf-8")
    elif not hasattr(awake, "_dispatch_home_record_path"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(state), encoding="utf-8")
    else:
        records_dir = awake._dispatch_home_records_dir(state_dir)
        awake._mark_dispatch_home_store_initialized(records_dir)
        for home_id, old_entry in homes.items():
            entry = dict(old_entry)
            entry.setdefault("sample_boot_uuid", boot_uuid)
            entry.setdefault("sample_uptime_raw", uptime_raw)
            entry.setdefault("sample_wall_time", wall_time)
            awake._write_state(awake._dispatch_home_record_path(state_dir, home_id), {
                **{key: value for key, value in state.items() if key != "homes"},
                "homes": {home_id: entry},
            })
    return path


def _durable_test_state(monkeypatch, tmp_path: Path) -> tuple[Path, Path]:
    user_home = tmp_path / "user-home"
    temporary_state = tmp_path / "temporary-state"
    monkeypatch.setenv("HOME", str(user_home))
    monkeypatch.delenv("GOALFLIGHT_STATE_DIR", raising=False)
    monkeypatch.setattr(
        awake.goalflight_compat, "resolve_state_dir", lambda: temporary_state,
    )
    return user_home / ".goal-flight", temporary_state


def _sweep_compatibly(
    keys: dict[str, str], ids: set[str], identities: dict[str, dict[str, int]],
) -> dict[str, float | None]:
    options = {}
    if "home_identities" in inspect.signature(awake.sweep_home_awake_ages).parameters:
        options.update(home_identities=identities, preserve_unlisted=True)
    return awake.sweep_home_awake_ages(
        keys, ids, namespace="dispatch-homes", **options,
    )


def _assert_home_counts_add_up(report: dict) -> None:
    assert (
        max(report["deleted_count"], report.get("would_delete_count", 0))
        + sum(report["kept_reasons"].values())
        + report["not_reached_count"]
        == report["home_count"]
    )


def _clear_home_batch_census(monkeypatch) -> None:
    monkeypatch.setattr(
        reaper, "_final_home_process_snapshot",
        lambda paths, **_kwargs: (
            {os.path.abspath(path): (True, "") for path in paths}, "",
        ),
    )


def _stage_home(homes: Path, home: Path, *, phase: str) -> tuple[Path, Path]:
    info = home.lstat()
    quarantine = homes / f".reaping-{home.name}-{info.st_ino}-123456"
    home.rename(quarantine)
    marker = reaper._write_codex_home_deletion_marker(
        homes, home, quarantine,
        expected_identity=(info.st_dev, info.st_ino), phase=phase,
    )
    return quarantine, marker


def _recover_home_quarantines(homes: Path) -> tuple[set[str], list[str]]:
    restored: set[str] = set()
    retained: list[str] = []
    reaper._recover_codex_home_quarantines(
        homes, deadline=None, restored_paths=restored,
        quarantine_paths=retained,
    )
    return restored, retained


def _recorded_symlink_home(
    tmp_path: Path, monkeypatch, name: str,
) -> tuple[Path, Path, Path, list[dict], dict[str, dict], dict[str, set[str]], str]:
    homes, ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    monkeypatch.setattr(
        awake, "sweep_home_awake_ages", reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    target = homes.parent / "targets" / f"{name}-target"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.mkdir(mode=0o700)
    (target / "state.sqlite").write_bytes(b"same target")
    reaper_tests._set_tree_mtime(
        target, (reaper_tests.NOW - dt.timedelta(days=8)).timestamp(),
    )
    home = homes / name
    home.symlink_to(target, target_is_directory=True)
    reaper_tests._record(
        ledger, name, state="complete", engine="codex",
        codex_home=str(home),
        ended_at=reaper_tests.NOW - dt.timedelta(days=8),
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, children, _mtime = inventory
    finished_key = reaper._codex_home_finished_key(name, by_id, children)
    assert finished_key is not None
    return homes, ledger, dispatch, records, by_id, children, finished_key


def _assert_symlink_is_kept_recent(
    home: Path, dispatch: Path, records: list[dict], by_id: dict,
    finished_key: str, ages: dict[str, float | None], identity: dict[str, int],
) -> None:
    gate = reaper._codex_home_eligibility(
        home, records=records, by_id=by_id, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
        tree_snapshot=reaper._tree_snapshot(reaper._codex_home_target(home)),
        awake_age_by_home=ages,
        awake_age_identity_by_home={home.name: identity},
        finished_home_key=finished_key,
        pending_resume_ids=set(),
    )
    assert not gate["eligible"], gate
    assert gate["reason"] == "recently_modified", gate


def test_replaced_recorded_home_does_not_inherit_predecessor_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    durable_state, temporary_state = _durable_test_state(monkeypatch, tmp_path)
    home = homes / "replacement-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old home")
    reaper_tests._record(
        ledger, home.name, state="complete", engine="codex",
        codex_home=str(home), ended_at=reaper_tests.NOW - dt.timedelta(days=8),
    )
    old_mtime = (reaper_tests.NOW - dt.timedelta(days=8)).timestamp()
    reaper_tests._set_tree_mtime(home, old_mtime)
    old_identity = _identity(home)
    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages",
        reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    records, by_id, children, _mtime = reaper._complete_record_inventory(ledger)
    assert records is not None
    ended_at = reaper._parse_ended_at(by_id[home.name])
    assert ended_at is not None
    finished_key = json.dumps(
        [[home.name, ended_at.isoformat(timespec="microseconds")]],
        separators=(",", ":"),
    )
    _write_age_state(
        durable_state, boot_uuid="boot-before", uptime_raw=80_000,
        wall_time=180_000,
        homes={home.name: _entry(86_400, finished_key, old_identity)},
    )
    record_path = ledger / f"{home.name}.json"
    record_bytes = record_path.read_bytes()

    retired_home = tmp_path / "retired-home"
    home.rename(retired_home)
    home.mkdir(mode=0o700)
    (home / "fresh.sqlite").write_bytes(b"fresh replacement")
    reaper_tests._set_tree_mtime(home, reaper_tests.NOW.timestamp())
    assert record_path.read_bytes() == record_bytes
    current_identity = _identity(home)
    assert current_identity["st_ino"] != old_identity["st_ino"]
    temporary_state.mkdir(parents=True)
    (temporary_state / "volatile-marker").write_text("wiped at reboot")
    shutil.rmtree(temporary_state)
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-after", 900.0))
    monkeypatch.setattr(awake.time, "time", lambda: 180_900.0)
    ages = _sweep_compatibly(
        {home.name: finished_key}, {home.name},
        {home.name: current_identity},
    )
    assert ages[home.name] == 0

    if "awake_age_identity_by_home" in inspect.signature(
        reaper._codex_home_eligibility,
    ).parameters:
        gate = reaper._codex_home_eligibility(
            home, records=records, by_id=by_id, records_complete=True,
            now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
            dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
            scan_tree=True, tree_snapshot=reaper._tree_snapshot(home),
            awake_age_by_home=ages,
            awake_age_identity_by_home={home.name: current_identity},
            finished_home_key=finished_key,
        )
    else:
        gate = reaper._codex_home_eligibility(
            home, records=records, by_id=by_id, records_complete=True,
            now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
            dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
            scan_tree=True, tree_snapshot=reaper._tree_snapshot(home),
            awake_age_by_home=ages,
        )

    assert not gate["eligible"], gate
    assert gate["reason"] == "recently_modified"
    assert record_path.read_bytes() == record_bytes


def test_current_boot_legacy_reset_clamps_durable_age_to_zero(
    tmp_path: Path, monkeypatch,
) -> None:
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    identity = {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 3}
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=500,
        wall_time=1000,
        homes={"H": _entry(86_400, "terminal-a", identity)},
    )
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=500,
        wall_time=1000, homes={}, legacy=True,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", 500.0))
    monkeypatch.setattr(awake.time, "time", lambda: 1000.0)

    ages = _sweep_compatibly(
        {"H": "terminal-a"}, {"H"}, {"H": identity},
    )

    assert ages["H"] == 0


def test_current_boot_legacy_smaller_age_is_used_without_addition(
    tmp_path: Path, monkeypatch,
) -> None:
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    identity = {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 3}
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=1090,
        wall_time=2000,
        homes={"H": _entry(86_400, "terminal-a", identity)},
    )
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=1000,
        wall_time=2000,
        homes={"H": _entry(1000, "terminal-a", identity)}, legacy=True,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", 1100.0))
    monkeypatch.setattr(awake.time, "time", lambda: 2010.0)

    ages = _sweep_compatibly(
        {"H": "terminal-a"}, {"H"}, {"H": identity},
    )

    assert ages["H"] == 1070


def test_missing_record_age_carries_only_for_matching_tree_identity(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages",
        reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    durable_state, temporary_state = _durable_test_state(monkeypatch, tmp_path)
    matching = reaper_tests._home(homes, "matching-missing-home")
    inode_changed = reaper_tests._home(homes, "inode-changed-missing-home")
    file_changed = reaper_tests._home(homes, "file-changed-missing-home")
    activity = (reaper_tests.NOW - dt.timedelta(days=3)).timestamp()
    for home in (matching, inode_changed, file_changed):
        reaper_tests._set_tree_mtime(home, activity)
        reaper_tests._set_home_creation_age(monkeypatch, home, activity)
    old_identities = {home.name: _identity(home) for home in (matching, inode_changed, file_changed)}
    _write_age_state(
        durable_state, boot_uuid="boot-before", uptime_raw=80_000,
        wall_time=180_000,
        homes={
            home.name: _entry(86_400, None, old_identities[home.name])
            for home in (matching, inode_changed, file_changed)
        },
    )

    retired = tmp_path / "retired-inode-home"
    inode_changed.rename(retired)
    inode_changed.mkdir(mode=0o700)
    (inode_changed / "state.sqlite").write_bytes(b"new inode")
    reaper_tests._set_tree_mtime(inode_changed, activity)
    with (file_changed / "state.sqlite").open("ab") as stream:
        stream.write(b"new tree content")
    os.utime(file_changed / "state.sqlite", (reaper_tests.NOW.timestamp(),) * 2)
    temporary_state.mkdir(parents=True)
    (temporary_state / "volatile-marker").write_text("wiped at reboot")
    shutil.rmtree(temporary_state)
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-after", 900.0))
    monkeypatch.setattr(awake.time, "time", lambda: 180_900.0)
    reaper_tests._set_missing_record_clock(
        monkeypatch,
        boot_time=(reaper_tests.NOW - dt.timedelta(days=2)).timestamp(),
        uptime=900,
    )
    identities = {
        home.name: _identity(home)
        for home in (matching, inode_changed, file_changed)
    }
    ages = _sweep_compatibly({}, set(identities), identities)

    assert ages.get(matching.name, 0) >= 86_400
    assert ages.get(inode_changed.name) == 0
    assert ages.get(file_changed.name) == 0
    monkeypatch.setattr(reaper, "_read_project_registry_strict", lambda: [])
    gates = {
        home.name: reaper._codex_home_eligibility(
            home, records=[], by_id={}, records_complete=True,
            now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
            dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
            tree_snapshot=reaper._tree_snapshot(home),
            awake_age_by_home=ages,
        )
        for home in (matching, inode_changed, file_changed)
    }

    assert gates[matching.name]["eligible"], gates[matching.name]
    assert not gates[inode_changed.name]["eligible"], gates[inode_changed.name]
    assert not gates[file_changed.name]["eligible"], gates[file_changed.name]


def test_recent_status_keeps_home_and_counts_are_disjoint(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    status_home = reaper_tests._home(homes, "recent-status-home")
    unreached_home = reaper_tests._home(homes, "not-reached-home")
    old = (reaper_tests.NOW - dt.timedelta(days=10)).timestamp()
    reaper_tests._set_tree_mtime(status_home, old - 1)
    reaper_tests._set_tree_mtime(unreached_home, old)
    reaper_tests._set_home_creation_age(monkeypatch, status_home, old)
    status = dispatch / f"{status_home.name}.status.json"
    status.write_text("{invalid", encoding="utf-8")
    recent = (reaper_tests.NOW - dt.timedelta(minutes=5)).timestamp()
    os.utime(status, (recent, recent))
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    original_eligibility = reaper._codex_home_eligibility

    def expire_after_recent_status(home, **kwargs):
        result = original_eligibility(home, **kwargs)
        if home == status_home and result.get("reason") == "recent_status":
            clock[0] = 10.0
        return result

    monkeypatch.setattr(reaper, "_codex_home_eligibility", expire_after_recent_status)
    report = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=10.0,
    )

    assert status_home.is_dir()
    assert unreached_home.is_dir()
    assert report["kept_reasons"]["recent_status"] == 1
    assert report["not_reached_count"] == 1
    _assert_home_counts_add_up(report)


@pytest.mark.parametrize("failure", ["rename", "unlink", "mid_rollback"])
def test_staged_home_rollback_failures_remain_recoverable(
    tmp_path: Path, monkeypatch, failure: str,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / f"rollback-{failure}-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"unchanged tree")
    candidate = reaper_tests._batch_removal_candidate(home)
    real_rename = os.rename
    real_unlink = Path.unlink
    rollback_started = False

    monkeypatch.setattr(reaper, "_cleanup_hold_reason", lambda *_a, **_k: "held")
    _clear_home_batch_census(monkeypatch)

    if failure in {"rename", "mid_rollback"}:
        def interrupt_rollback(source, destination):
            nonlocal rollback_started
            if Path(destination) == home and Path(source).name.startswith(".reaping-"):
                rollback_started = True
                if failure == "rename":
                    raise OSError("rollback rename failed")
                real_rename(source, destination)
                raise OSError("rollback interrupted after rename")
            return real_rename(source, destination)

        monkeypatch.setattr(reaper.os, "rename", interrupt_rollback)
    else:
        def interrupt_marker_unlink(path, *args, **kwargs):
            if Path(path).name.startswith(reaper._CODEX_HOME_DELETION_MARKER_PREFIX):
                raise OSError("marker unlink failed")
            return real_unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", interrupt_marker_unlink)

    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=None,
        census_diagnostics={}, quarantine_paths=[],
    )

    assert outcomes[0][0] is False
    assert failure != "rename" or rollback_started
    quarantine = next(
        (path for path in homes.iterdir() if path.name.startswith(".reaping-")),
        None,
    )
    marker = (
        reaper._codex_home_deletion_marker_path(homes, quarantine)
        if quarantine is not None else next(
            path for path in homes.iterdir()
            if path.name.startswith(reaper._CODEX_HOME_DELETION_MARKER_PREFIX)
        )
    )
    assert marker.is_file()
    marker_data = reaper._read_codex_home_deletion_marker(marker)
    assert marker_data is not None and marker_data["phase"] == "staged"
    preserved_tree = home if home.is_dir() else quarantine
    assert preserved_tree is not None
    assert (preserved_tree / "state.sqlite").read_bytes() == b"unchanged tree"

    monkeypatch.setattr(reaper.os, "rename", real_rename)
    monkeypatch.setattr(Path, "unlink", real_unlink)
    restored, retained = _recover_home_quarantines(homes)

    assert home.is_dir()
    assert (home / "state.sqlite").read_bytes() == b"unchanged tree"
    assert not any(path.name.startswith(".reaping-") for path in homes.iterdir())
    assert not marker.exists()
    assert os.path.abspath(home) in restored
    assert not retained


def test_staged_marker_write_that_raises_after_publish_is_recovered(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "marker-publish-error-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"published marker tree")
    candidate = reaper_tests._batch_removal_candidate(home)
    real_replace = reaper._replace_codex_home_deletion_record

    def publish_then_raise(marker, payload):
        real_replace(marker, payload)
        if b'"phase":"staged"' in payload:
            raise OSError("marker publish reported late failure")

    monkeypatch.setattr(
        reaper, "_replace_codex_home_deletion_record", publish_then_raise,
    )
    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=None,
        census_diagnostics={}, quarantine_paths=[],
    )

    quarantine = next(path for path in homes.iterdir() if path.name.startswith(".reaping-"))
    marker = reaper._codex_home_deletion_marker_path(homes, quarantine)
    assert outcomes == [(False, "unreadable")]
    assert (quarantine / "state.sqlite").read_bytes() == b"published marker tree"
    assert reaper._read_codex_home_deletion_marker(marker)["phase"] == "staged"

    monkeypatch.setattr(reaper, "_replace_codex_home_deletion_record", real_replace)
    restored, retained = _recover_home_quarantines(homes)

    assert home.is_dir()
    assert (home / "state.sqlite").read_bytes() == b"published marker tree"
    assert os.path.abspath(home) in restored
    assert not retained


def test_recovery_rolls_back_staged_tree_after_new_write(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "staged-write-home"
    home.mkdir(mode=0o700)
    (home / "before.sqlite").write_bytes(b"before")
    quarantine, marker = _stage_home(homes, home, phase="staged")
    (quarantine / "after.sqlite").write_bytes(b"after staging")

    restored, retained = _recover_home_quarantines(homes)

    assert home.is_dir()
    assert (home / "before.sqlite").read_bytes() == b"before"
    assert (home / "after.sqlite").read_bytes() == b"after staging"
    assert not quarantine.exists()
    assert not marker.exists()
    assert os.path.abspath(home) in restored
    assert not retained


def test_recovery_rolls_back_marker_without_phase(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "old-marker-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old marker tree")
    quarantine, marker = _stage_home(homes, home, phase="staged")
    marker_data = reaper._read_codex_home_deletion_marker(marker)
    assert marker_data is not None
    marker_data.pop("phase")
    marker.write_text(json.dumps(marker_data), encoding="utf-8")
    marker.chmod(0o600)

    restored, retained = _recover_home_quarantines(homes)

    assert home.is_dir()
    assert (home / "state.sqlite").read_bytes() == b"old marker tree"
    assert not quarantine.exists()
    assert not marker.exists()
    assert os.path.abspath(home) in restored
    assert not retained


def test_recovery_completes_removing_marker(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "removing-marker-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"remove after commit")
    quarantine, marker = _stage_home(homes, home, phase="removing")
    assert json.loads(marker.read_text(encoding="utf-8"))["phase"] == "removing"
    import goalflight_codex_sessions
    monkeypatch.setattr(goalflight_codex_sessions, "rollout_index", lambda *_a: [])
    monkeypatch.setattr(reaper, "_lock_users", lambda *_a, **_k: ([], set()))
    monkeypatch.setattr(reaper, "_release_locks", lambda _fds: None)

    restored, retained = _recover_home_quarantines(homes)

    assert not home.exists()
    assert not quarantine.exists()
    assert not marker.exists()
    assert not restored
    assert not retained


def test_replaced_symlink_to_same_target_is_kept_after_long_awake_uptime(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, records, by_id, children, finished_key = (
        _recorded_symlink_home(tmp_path, monkeypatch, "replaced-link-home")
    )
    home = homes / "replaced-link-home"
    target = home.resolve(strict=True)
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    old_identity = _identity(home)
    _write_age_state(
        durable_state, boot_uuid="boot-before", uptime_raw=80_000,
        wall_time=180_000,
        homes={home.name: _entry(86_400, finished_key, old_identity)},
    )
    retired = homes / "retired-link"
    home.rename(retired)
    home.symlink_to(target, target_is_directory=True)
    identity = _identity(home)
    assert identity["st_ino"] != old_identity["st_ino"]
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-after", 100_000.0))
    monkeypatch.setattr(awake.time, "time", lambda: 180_100.0)

    ages = _sweep_compatibly(
        {home.name: finished_key}, {home.name}, {home.name: identity},
    )

    assert ages[home.name] == 0
    _assert_symlink_is_kept_recent(
        home, dispatch, records, by_id, finished_key, ages, identity,
    )


def test_replaced_symlink_target_with_restored_timestamps_is_kept(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, records, by_id, children, finished_key = (
        _recorded_symlink_home(tmp_path, monkeypatch, "replaced-target-home")
    )
    home = homes / "replaced-target-home"
    target = home.resolve(strict=True)
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    old_identity = _identity(home)
    old_snapshot = reaper._tree_snapshot(target)
    _write_age_state(
        durable_state, boot_uuid="boot-before", uptime_raw=80_000,
        wall_time=180_000,
        homes={home.name: _entry(86_400, finished_key, old_identity)},
    )
    target.rename(target.with_name("retired-target"))
    target.mkdir(mode=0o700)
    (target / "state.sqlite").write_bytes(b"same target")
    reaper_tests._set_tree_mtime(
        target, (reaper_tests.NOW - dt.timedelta(days=8)).timestamp(),
    )
    new_snapshot = reaper._tree_snapshot(target)
    assert new_snapshot["newest_mtime_ns"] == old_snapshot["newest_mtime_ns"]
    identity = _identity(home)
    assert identity["st_ino"] == old_identity["st_ino"]
    assert identity["target_st_ino"] != old_identity["target_st_ino"]
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-after", 100_000.0))
    monkeypatch.setattr(awake.time, "time", lambda: 180_100.0)

    ages = _sweep_compatibly(
        {home.name: finished_key}, {home.name}, {home.name: identity},
    )

    assert ages[home.name] == 0
    _assert_symlink_is_kept_recent(
        home, dispatch, records, by_id, finished_key, ages, identity,
    )


def test_unchanged_symlink_and_target_accumulate_awake_age(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _records, _by_id, _children, finished_key = (
        _recorded_symlink_home(tmp_path, monkeypatch, "stable-link-home")
    )
    home = homes / "stable-link-home"
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    identity = _identity(home)
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=80_000,
        wall_time=180_000,
        homes={home.name: _entry(4_000, finished_key, identity)},
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", 82_000.0))
    monkeypatch.setattr(awake.time, "time", lambda: 182_000.0)

    ages = _sweep_compatibly(
        {home.name: finished_key}, {home.name}, {home.name: identity},
    )

    assert ages[home.name] == 6_000


def test_missing_record_symlink_uses_link_identity_and_birth_time_gate(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    target = homes.parent / "targets" / "missing-record-target"
    target.parent.mkdir()
    home = homes / "missing-record-link"
    home.symlink_to(target, target_is_directory=True)
    link_created = getattr(home.lstat(), "st_birthtime", None)
    assert isinstance(link_created, (int, float)) and link_created > 0
    time.sleep(3.1)
    target.mkdir(mode=0o700)
    (target / "state.sqlite").write_bytes(b"target data")
    target_created = getattr(target.stat(), "st_birthtime", None)
    assert isinstance(target_created, (int, float)) and target_created > link_created
    old_mtime = float(target_created) - dt.timedelta(days=8).total_seconds()
    identity = _identity(home)
    old_identity = dict(identity)
    old_identity["target_st_ino"] += 1
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    _write_age_state(
        durable_state, boot_uuid="boot-before", uptime_raw=80_000,
        wall_time=180_000,
        homes={home.name: _entry(86_400, None, old_identity)},
    )
    retention_seconds = reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds()
    boot_time = float(target_created) - 0.5
    boot_margin = dt.timedelta(0)
    # Use real creation times while keeping the pre-boot boundary quick to reach.
    assert float(link_created) < boot_time < float(target_created)
    monkeypatch.setattr(reaper, "CODEX_HOME_BOOT_CLOCK_STEP_MARGIN", boot_margin)
    awake_uptime = retention_seconds - 0.25 + (float(target_created) - boot_time)
    assert awake_uptime >= retention_seconds
    now_timestamp = float(target_created) + retention_seconds - 0.25
    now = dt.datetime.fromtimestamp(now_timestamp, tz=dt.timezone.utc)
    monkeypatch.setattr(
        awake, "sweep_home_awake_ages", reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", awake_uptime))
    monkeypatch.setattr(awake.time, "time", lambda: now_timestamp)
    monkeypatch.setattr(
        reaper.goalflight_compat, "_current_boot_time",
        lambda: boot_time,
    )
    monkeypatch.setattr(reaper, "_pending_codex_home_resume_ids", lambda: set())

    ages = _sweep_compatibly({}, {home.name}, {home.name: identity})
    snapshot = reaper._tree_snapshot(target)
    snapshot["newest_mtime"] = old_mtime
    assert reaper._codex_home_age_timestamp(home, target.stat()) == target_created
    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True,
        now=now, identity_probe=reaper_tests._dead,
        dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
        tree_snapshot=snapshot, awake_age_by_home=ages,
        awake_age_identity_by_home={home.name: identity},
        pending_resume_ids=set(),
    )

    assert ages[home.name] == 0
    assert now_timestamp - float(target_created) < retention_seconds
    assert now_timestamp - float(link_created) >= retention_seconds
    assert not gate["eligible"], gate
    assert gate["reason"] == "missing_record_home_too_recent", gate


def test_deadline_between_stage_and_commit_restores_original_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "deadline-before-commit-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"deadline tree")
    candidate = reaper_tests._batch_removal_candidate(home)
    clock = [1.0]
    deadline = 10.0
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    _clear_home_batch_census(monkeypatch)

    def expire_at_last_check(*_args, **_kwargs):
        clock[0] = deadline
        return ""

    monkeypatch.setattr(reaper, "_cleanup_hold_reason", expire_at_last_check)
    outcomes = reaper._quarantine_and_remove_home_batch(
        [candidate], homes_dir=homes, deadline=deadline,
        census_diagnostics={}, quarantine_paths=[],
    )

    assert outcomes == [(False, "sweep_deadline")]
    assert home.is_dir()
    assert (home / "state.sqlite").read_bytes() == b"deadline tree"
    assert not any(path.name.startswith(".reaping-") for path in homes.iterdir())
    assert not any(
        path.name.startswith(reaper._CODEX_HOME_DELETION_MARKER_PREFIX)
        for path in homes.iterdir()
    )


def test_identity_probe_timeout_counts_each_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    reaper_tests._home(homes, "identity-timeout-home-a")
    reaper_tests._home(homes, "identity-timeout-home-b")

    def identity_timeout(*_args, **_kwargs):
        raise reaper.subprocess.TimeoutExpired("identity probe", 1)

    import goalflight_worktree_pool
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda *_a: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    monkeypatch.setattr(reaper, "_sweep_identity_snapshot_probe", identity_timeout)
    report = reaper_tests._run_codex_maintenance(homes, ledger, delete=True)

    assert report["home_count"] == 2
    assert report["kept_reasons"]["identity_probe_timeout"] == 2
    _assert_home_counts_add_up(report)


def test_quarantine_only_home_is_in_path_map_and_home_count(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, eligible_home, _record = reaper_tests._codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    dispatch = tmp_path / "machine-state" / "dispatch"
    quarantine = homes / ".reaping-retained-home-123-456"
    quarantine.mkdir(mode=0o700)
    (quarantine / "state.sqlite").write_bytes(b"retained quarantine")
    reason_by_path: dict[str, str] = {}
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, _children, _mtime = inventory
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )
    real_lock_users = reaper._lock_users

    def busy_quarantine_lock(ids, *args, **kwargs):
        if ids == {"retained-home"}:
            return None
        return real_lock_users(ids, *args, **kwargs)

    monkeypatch.setattr(reaper, "_lock_users", busy_quarantine_lock)
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        delete=False,
        awake_age_by_home={
            eligible_home.name: reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds(),
        },
        reason_by_path_out=reason_by_path,
    )

    assert report["home_count"] == 2
    assert report["would_delete_count"] == 1, report
    assert reason_by_path[os.path.abspath(homes / "retained-home")] == (
        "quarantine_restore_deferred"
    )
    assert len(reason_by_path) == report["home_count"]
    _assert_home_counts_add_up(report)


@pytest.mark.parametrize("failure_mode", ["record-write", "partial-migration"])
def test_failed_awake_state_write_keeps_home(
    tmp_path: Path, monkeypatch, failure_mode: str,
) -> None:
    homes, ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    reaper_awake = reaper.goalflight_awake
    monkeypatch.setattr(
        reaper_awake, "sweep_home_awake_ages", reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    home = homes / "failed-awake-write-home"
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"retained home")
    reaper_tests._set_tree_mtime(
        home, (reaper_tests.NOW - dt.timedelta(days=8)).timestamp(),
    )
    reaper_tests._record(
        ledger, home.name, state="complete", engine="codex",
        codex_home=str(home),
        ended_at=reaper_tests.NOW - dt.timedelta(days=8),
    )
    inventory = reaper._complete_record_inventory(ledger)
    assert inventory is not None
    records, by_id, children, _mtime = inventory
    finished_key = reaper._codex_home_finished_key(
        home.name, by_id, children,
    )
    assert finished_key is not None
    _prepare_home_awake_gate(monkeypatch)
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    monkeypatch.setattr(
        reaper_awake.goalflight_compat, "resolve_state_dir",
        lambda: _temporary_state,
    )
    retention = reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds()
    identity = _identity(home)
    monkeypatch.setattr(
        reaper, "_codex_home_awake_identity",
        lambda _home, _snapshot: identity,
    )
    previous_entry = _entry(retention - 1_000.0, finished_key, identity)
    if failure_mode == "record-write":
        _write_age_state(
            durable_state, boot_uuid="boot-current", uptime_raw=80_000.0,
            wall_time=1_000.0, homes={home.name: previous_entry},
        )
    else:
        state_path = reaper_awake._namespace_paths(
            durable_state, "dispatch-homes",
        )[0]
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps({
            "boot_uuid": "boot-current",
            "uptime_raw": 80_000.0,
            "wall_time": 1_000.0,
            "hostname": socket.gethostname(),
            "uid": os.getuid(),
            "homes": {
                home.name: previous_entry,
                "zz-migration-home": _entry(100.0, "attempt-z", identity),
            },
        }), encoding="utf-8")
    monkeypatch.setattr(
        reaper_awake, "_clock_sample", lambda: ("boot-current", 82_000.0),
    )
    monkeypatch.setattr(reaper_awake.time, "time", lambda: 3_000.0)

    write_attempts: list[dict] = []

    write_state = reaper_awake._write_state

    def fail_awake_state_write(*args, **kwargs):
        write_attempts.append({"path": str(args[0]), **kwargs})
        if failure_mode == "partial-migration" and len(write_attempts) == 1:
            return write_state(*args, **kwargs)
        raise OSError("simulated awake-state write failure")

    ages: dict[str, float | None] = {}
    identities: dict[str, dict[str, int]] = {}
    snapshot = reaper._tree_snapshot(home)
    monkeypatch.setattr(reaper_awake, "_write_state", fail_awake_state_write)
    error = reaper._update_codex_home_awake_age(
        home, home.name, snapshot, finished_key, ages, identities,
    )
    assert error == "awake_age_unknown"

    assert len(write_attempts) == (2 if failure_mode == "partial-migration" else 1)
    reasons: dict[str, str] = {}
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        delete=False, process_snapshot=[], cwd_snapshot=[],
        awake_age_by_home=ages, awake_age_identity_by_home=identities,
        reason_by_path_out=reasons,
    )

    assert report["kept_reasons"].get("awake_age_unknown") == 1, report
    assert ages[home.name] is None
    assert reasons[os.path.abspath(home)] == "awake_age_unknown"
    assert home.is_dir()
    _assert_home_counts_add_up(report)


def test_missing_record_failed_awake_write_vetoes_floor_until_retry(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, _ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "missing-record-failed-awake-write"
    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages",
        reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    home.mkdir(mode=0o700)
    (home / "state.sqlite").write_bytes(b"old home")
    activity = (reaper_tests.NOW - dt.timedelta(days=9)).timestamp()
    reaper_tests._set_tree_mtime(home, activity)
    _prepare_home_awake_gate(monkeypatch)
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    reaper_awake = reaper.goalflight_awake
    monkeypatch.setattr(
        reaper_awake.goalflight_compat, "resolve_state_dir",
        lambda: _temporary_state,
    )
    uptime = dt.timedelta(days=8).total_seconds()
    reaper_tests._set_missing_record_clock(
        monkeypatch,
        boot_time=(reaper_tests.NOW - dt.timedelta(days=8)).timestamp(),
        uptime=uptime,
    )
    snapshot = reaper._tree_snapshot(home)
    identity = reaper._codex_home_awake_identity(home, snapshot)
    assert identity is not None
    monkeypatch.setattr(
        reaper, "_codex_home_awake_identity",
        lambda _home, _snapshot: identity,
    )
    retention = reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds()
    finished_key = "synthetic-missing-record-finished-key"
    provisional = {
        "eligible": True,
        "applicable": True,
        "home_mtime_ns": home.stat().st_mtime_ns,
        "missing_record_fallback": True,
        "missing_record_awake_age_floor": max(retention, uptime),
        "terminal_activity": activity,
    }
    record_path = reaper_awake._dispatch_home_record_path(
        durable_state, home.name,
    )
    write_state = reaper_awake._write_state

    def fail_home_record(path, state):
        if path == record_path:
            raise OSError("simulated per-home write failure")
        write_state(path, state)

    monkeypatch.setattr(reaper_awake, "_write_state", fail_home_record)
    failed_ages: dict[str, float | None] = {}
    failed_identities: dict[str, dict[str, int]] = {}
    failed = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
        scan_tree=True, provisional_gate=provisional,
        tree_snapshot=snapshot, awake_age_by_home=failed_ages,
        awake_age_identity_by_home=failed_identities,
        finished_home_key=finished_key,
        pending_resume_ids=set(),
    )
    assert not failed["eligible"], failed
    assert failed["reason"] == "awake_age_unknown"
    assert failed_ages[home.name] is None

    cached_failure = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
        scan_tree=True, provisional_gate=provisional,
        tree_snapshot=snapshot, awake_age_by_home=failed_ages,
        awake_age_identity_by_home=failed_identities,
        finished_home_key=finished_key,
        pending_resume_ids=set(),
    )
    assert not cached_failure["eligible"], cached_failure
    assert cached_failure["reason"] == "awake_age_unknown"

    monkeypatch.setattr(reaper_awake, "_write_state", write_state)
    retried_ages: dict[str, float | None] = {}
    retried_identities: dict[str, dict[str, int]] = {}
    retry_error = reaper._update_codex_home_awake_age(
        home, home.name, snapshot, finished_key, retried_ages, retried_identities,
    )
    assert retry_error is None, (retry_error, retried_ages)
    assert retried_ages[home.name] == 0
    retried = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        dispatch_dir=dispatch, cwd_snapshot=[], check_open=False,
        scan_tree=True, provisional_gate=provisional,
        tree_snapshot=snapshot, awake_age_by_home=retried_ages,
        awake_age_identity_by_home=retried_identities,
        finished_home_key=finished_key,
        pending_resume_ids=set(),
    )
    assert retried["eligible"], retried
    assert retried_ages[home.name] == 0


def _prepare_home_awake_gate(monkeypatch) -> None:
    import goalflight_dispatch

    monkeypatch.setattr(reaper, "_read_codex_home_harvest_decisions", lambda: {})
    monkeypatch.setattr(
        reaper, "_codex_home_harvest_decision",
        lambda *_args, **_kwargs: {"harvested": True},
    )
    monkeypatch.setattr(reaper, "_pending_codex_home_resume_ids", lambda: set())
    monkeypatch.setattr(reaper, "_cleanup_hold_reason", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(reaper, "_lock_users", lambda *_args, **_kwargs: ([], set()))
    monkeypatch.setattr(
        goalflight_dispatch, "_resume_lock_path_info",
        lambda *_args, **_kwargs: (None, False),
    )


def test_unreached_home_gets_no_awake_age_entry(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = reaper_tests._home(homes, "unreached-awake-home")
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    monkeypatch.setattr(
        reaper, "_sweep_identity_snapshot_probe",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            reaper.subprocess.TimeoutExpired("identity-probe", 1),
        ),
    )

    report = reaper_tests._run_codex_maintenance(homes, ledger, delete=False)

    assert report["kept_reasons"]["identity_probe_timeout"] == 1
    if hasattr(awake, "_dispatch_home_record_path"):
        assert not awake._dispatch_home_record_path(
            durable_state, home.name,
        ).exists()
    else:
        state = awake._read_state(
            awake._namespace_paths(durable_state, "dispatch-homes")[0],
        )
        assert state is None or home.name not in state["homes"]
    _assert_home_counts_add_up(report)


def test_wall_clock_step_back_is_capped_at_the_home_check(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, records, by_id, _children, finished_key = (
        _recorded_symlink_home(tmp_path, monkeypatch, "clock-step-link")
    )
    home = homes / "clock-step-link"
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    retention = reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds()
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=1_000.0,
        wall_time=1_000.0,
        homes={home.name: _entry(retention - 100.0, finished_key, _identity(home))},
    )
    wall = [2_000.0]
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", 2_000.0))
    monkeypatch.setattr(awake.time, "time", lambda: wall[0])
    _prepare_home_awake_gate(monkeypatch)
    real_probe = reaper._sweep_identity_snapshot_probe

    def step_back_after_probe(*args, **kwargs):
        result = real_probe(*args, **kwargs)
        wall[0] = 900.0
        return result

    monkeypatch.setattr(reaper, "_sweep_identity_snapshot_probe", step_back_after_probe)
    ages: dict[str, float | None] = {}
    identities: dict[str, dict[str, int]] = {}
    reasons: dict[str, str] = {}
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        delete=False, process_snapshot=[], cwd_snapshot=[],
        awake_age_by_home=ages, awake_age_identity_by_home=identities,
        reason_by_path_out=reasons,
    )

    assert ages[home.name] == retention - 40.0
    assert report["kept_reasons"]["recently_modified"] == 1
    assert reasons[os.path.abspath(home)] == "recently_modified"


def test_file_added_after_awake_sample_keeps_symlink_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, dispatch, records, by_id, _children, finished_key = (
        _recorded_symlink_home(tmp_path, monkeypatch, "changed-link-home")
    )
    home = homes / "changed-link-home"
    target = home.resolve(strict=True)
    durable_state, _temporary_state = _durable_test_state(monkeypatch, tmp_path)
    _write_age_state(
        durable_state, boot_uuid="boot-current", uptime_raw=80_000.0,
        wall_time=1_000.0,
        homes={
            home.name: _entry(
                reaper.CODEX_HOME_RETENTION_WINDOW.total_seconds() + 1_000.0,
                finished_key, _identity(home),
            ),
        },
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-current", 82_000.0))
    monkeypatch.setattr(awake.time, "time", lambda: 3_000.0)
    _prepare_home_awake_gate(monkeypatch)
    real_snapshot = reaper._tree_snapshot
    mutated = False

    def add_file_after_sample(path, **kwargs):
        nonlocal mutated
        snapshot = real_snapshot(path, **kwargs)
        if Path(path) == target and not mutated:
            (target / "added-after-sample").write_bytes(b"new")
            mutated = True
        return snapshot

    monkeypatch.setattr(reaper, "_tree_snapshot", add_file_after_sample)
    ages: dict[str, float | None] = {}
    identities: dict[str, dict[str, int]] = {}
    reasons: dict[str, str] = {}
    report = reaper._run_codex_home_maintenance(
        homes_dir=homes, ledger_dir=ledger, dispatch_dir=dispatch,
        records=records, by_id=by_id, records_complete=True,
        now=reaper_tests.NOW, identity_probe=reaper_tests._dead,
        delete=False, process_snapshot=[], cwd_snapshot=[],
        awake_age_by_home=ages, awake_age_identity_by_home=identities,
        reason_by_path_out=reasons,
    )

    assert mutated
    assert home.is_symlink()
    assert reasons[os.path.abspath(home)] == "changed_before_delete"
    assert report["kept_reasons"]["changed_before_delete"] == 1
    _assert_home_counts_add_up(report)
