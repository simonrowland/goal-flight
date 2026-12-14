from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import shutil

import pytest

import test_goalflight_awake as awake_tests
import test_reap_dispatch_homes as reaper_tests


awake = awake_tests.awake
reaper = reaper_tests.reaper


def test_dispatch_home_age_survives_reboot_after_temp_state_is_wiped(
    monkeypatch, tmp_path,
) -> None:
    temporary_state = tmp_path / "tmp-state"
    user_home = tmp_path / "user-home"
    monkeypatch.setenv("HOME", str(user_home))
    monkeypatch.delenv("GOALFLIGHT_STATE_DIR", raising=False)
    monkeypatch.setattr(
        awake.goalflight_compat, "resolve_state_dir", lambda: temporary_state,
    )
    clock = {"boot": "boot-before", "uptime": 1_000.0, "wall": 100_000.0}
    monkeypatch.setattr(
        awake, "_clock_sample", lambda: (clock["boot"], clock["uptime"]),
    )
    monkeypatch.setattr(awake.time, "time", lambda: clock["wall"])

    assert awake.sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"}, namespace="dispatch-homes",
        home_identities={"home-a": {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 3}},
    ) == {"home-a": 0}
    clock.update(uptime=81_000.0, wall=180_000.0)
    assert awake.sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"}, namespace="dispatch-homes",
        home_identities={"home-a": {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 3}},
    ) == {"home-a": 80_000}

    durable_state = user_home / ".goal-flight"
    state_path = (
        awake._dispatch_home_record_path(durable_state, "home-a")
        if hasattr(awake, "_dispatch_home_record_path")
        else awake._namespace_paths(durable_state, "dispatch-homes")[0]
    )
    assert awake._read_state(state_path)["homes"]["home-a"]["awake_seconds"] == 80_000
    temporary_state.mkdir(parents=True, exist_ok=True)
    (temporary_state / "ephemeral-marker").write_text("state wiped on reboot")
    shutil.rmtree(temporary_state)

    clock.update(boot="boot-after", uptime=900.0, wall=180_900.0)
    assert awake.sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"}, namespace="dispatch-homes",
        home_identities={"home-a": {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 3}},
    ) == {"home-a": 80_900}
    state = awake._read_state(state_path)
    assert state["boot_uuid"] == "boot-after"
    assert state["homes"]["home-a"]["awake_seconds"] == 80_900


@pytest.mark.parametrize(("uptime", "eligible"), [(21600, True), (21599, False)])
def test_missing_record_preboot_age_uses_awake_uptime(
    tmp_path: Path, monkeypatch, uptime: float, eligible: bool,
) -> None:
    homes, _ledger, dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home = homes / "missing-record-before-boot"
    home.mkdir(mode=0o700)
    activity = (reaper_tests.NOW - dt.timedelta(days=3)).timestamp()
    reaper_tests._set_tree_mtime(home, activity)
    reaper_tests._set_home_creation_age(monkeypatch, home, activity)
    volatile_state = tmp_path / "volatile-awake-state"
    monkeypatch.delenv("GOALFLIGHT_STATE_DIR", raising=False)
    monkeypatch.setattr(
        reaper.goalflight_compat, "resolve_state_dir", lambda: volatile_state,
    )
    monkeypatch.setattr(
        reaper.goalflight_awake, "sweep_home_awake_ages",
        reaper_tests._REAL_AWAKE_AGE_SWEEP,
    )
    monkeypatch.setattr(
        reaper.goalflight_awake, "_clock_sample", lambda: ("boot-before", 1000.0),
    )
    awake_clock = {"wall": 100_000.0}
    monkeypatch.setattr(
        reaper.goalflight_awake.time, "time", lambda: awake_clock["wall"],
    )
    snapshot = reaper._tree_snapshot(home)
    identity = reaper._codex_home_awake_identity(home, snapshot)
    assert identity is not None
    reaper.goalflight_awake.sweep_home_awake_ages(
        {}, {home.name}, namespace="dispatch-homes",
        home_identities={home.name: identity},
    )
    durable_state_path = (
        reaper.goalflight_awake._dispatch_home_record_path(
            Path.home() / ".goal-flight", home.name,
        ) if hasattr(reaper.goalflight_awake, "_dispatch_home_record_path")
        else reaper.goalflight_awake._namespace_paths(
            Path.home() / ".goal-flight", "dispatch-homes",
        )[0]
    )
    assert json.loads(durable_state_path.read_text())["homes"][home.name]["finished_key"] is None
    volatile_state.mkdir(parents=True, exist_ok=True)
    (volatile_state / "ephemeral-marker").write_text("state wiped on reboot")
    shutil.rmtree(volatile_state)
    reaper_tests._set_missing_record_clock(
        monkeypatch,
        boot_time=(reaper_tests.NOW - dt.timedelta(days=2)).timestamp(),
        uptime=uptime,
    )
    awake_clock["wall"] += uptime
    reaper.goalflight_awake.sweep_home_awake_ages(
        {}, {home.name}, namespace="dispatch-homes",
        home_identities={home.name: identity},
    )
    assert json.loads(durable_state_path.read_text())["homes"][home.name]["awake_seconds"] == uptime

    gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=reaper_tests.NOW,
        identity_probe=reaper_tests._dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, scan_tree=False, tree_snapshot=snapshot,
    )

    assert gate["eligible"] is eligible, gate
    if not eligible:
        assert gate["reason"] == "missing_record_home_too_recent"
        return
    assert gate["missing_record_awake_age_floor"] == uptime
    final_gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=reaper_tests.NOW,
        identity_probe=reaper_tests._dead, dispatch_dir=dispatch, cwd_snapshot=[],
        check_open=False, provisional_gate=gate,
    )
    assert final_gate["eligible"], final_gate
    tree_gate = reaper._codex_home_eligibility(
        home, records=[], by_id={}, records_complete=True, now=reaper_tests.NOW,
        identity_probe=reaper_tests._dead, dispatch_dir=dispatch, cwd_snapshot=[],
        awake_age_by_home={}, check_open=False, scan_tree=True,
        tree_snapshot=snapshot,
    )
    assert tree_gate["eligible"], tree_gate


def test_codex_home_deadline_pause_resumes_at_next_unchecked_home(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    names = ["cursor-home-a", "cursor-home-b", "cursor-home-c"]
    paths = [reaper_tests._home(homes, name) for name in names]
    timestamp = (reaper_tests.NOW - dt.timedelta(days=10)).timestamp()
    for home in paths:
        reaper_tests._set_tree_mtime(home, timestamp)
    clock = [100.0]
    checked: list[str] = []

    def bounded_ineligible(home, **_kwargs):
        checked.append(home.name)
        clock[0] += 6.0
        return {"eligible": False, "reason": "fixture_kept"}

    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reaper, "_codex_home_eligibility", bounded_ineligible)
    monkeypatch.setattr(reaper, "_dispatch_process_snapshot", lambda _records: [])
    import goalflight_worktree_pool
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [],
    )

    cursor = reaper_tests.goalflight_ledger.state_dir() / "homes-retention-cursor.json"
    first = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=110.0, cursor_path=cursor,
    )
    assert first["kept_reasons"]["fixture_kept"] == 2
    assert json.loads(cursor.read_text(encoding="utf-8"))["remaining"] == [names[2]]
    assert first["not_reached_count"] == 1
    assert first["incomplete"] is True
    assert first["resume_from"] == names[2]

    checked.clear()
    clock[0] = 100.0
    second = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=200.0, cursor_path=cursor,
    )

    assert checked == [names[2]]
    assert second["not_reached_count"] == 0
    assert second["incomplete"] is False
    assert json.loads(cursor.read_text(encoding="utf-8"))["remaining"] == []


def test_home_checkpoint_survives_interruption_and_retries_unfinished_homes(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(tmp_path, monkeypatch)
    first = reaper_tests._home(homes, "a-timeout")
    second = reaper_tests._home(homes, "b-interrupted")
    timestamp = (reaper_tests.NOW - dt.timedelta(days=10)).timestamp()
    for home in (first, second):
        reaper_tests._set_tree_mtime(home, timestamp)
    cursor = reaper_tests.goalflight_ledger.state_dir() / "homes-retention-cursor.json"

    def interrupted(home, **_kwargs):
        if home == first:
            return {"eligible": False, "reason": "home_timeout"}
        assert set(json.loads(cursor.read_text(encoding="utf-8"))["remaining"]) == {
            first.name, second.name,
        }
        raise KeyboardInterrupt

    monkeypatch.setattr(reaper, "_codex_home_eligibility", interrupted)
    with pytest.raises(KeyboardInterrupt):
        reaper_tests._run_codex_maintenance(
            homes, ledger, delete=True, cursor_path=cursor,
        )

    seen = []

    def completed(home, **_kwargs):
        seen.append(home.name)
        return {"eligible": False, "reason": "fixture_kept"}

    monkeypatch.setattr(reaper, "_codex_home_eligibility", completed)
    report = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, cursor_path=cursor,
    )
    assert seen == [first.name, second.name]
    assert not report["incomplete"]
    assert json.loads(cursor.read_text(encoding="utf-8"))["remaining"] == []


@pytest.mark.parametrize("stalls", [False, True])
def test_homes_only_watchdog_warns_once_per_stall_and_continues(monkeypatch, capsys, stalls):
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reaper, "_HOME_RETENTION_SLOW_SECONDS", 10_000.0)

    def retention(*, home_progress, deadline, **_kwargs):
        assert deadline is None
        home_progress()
        if stalls:
            handler = reaper.signal.getsignal(reaper.signal.SIGALRM)
            clock[0] += reaper._HOME_RETENTION_STALL_SECONDS + 1
            handler(reaper.signal.SIGALRM, None)
            clock[0] += reaper._HOME_RETENTION_STALL_SECONDS + 1
            handler(reaper.signal.SIGALRM, None)
            reaper.cleanup_progress.advance()
            clock[0] += reaper._HOME_RETENTION_STALL_SECONDS + 1
            handler(reaper.signal.SIGALRM, None)
        return {"codex_home_maintenance": {"incomplete": False}}

    monkeypatch.setattr(reaper, "_run_dispatch_retention", retention)
    report = reaper._run_homes_only_with_watchdog(delete=False)
    home_report = report["codex_home_maintenance"]
    assert home_report["incomplete"] is False
    assert capsys.readouterr().err.count("made no progress") == (2 if stalls else 0)


def test_home_apply_keeps_deletions_before_a_later_census_hits_deadline(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, first, _record_row = reaper_tests._codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    second = reaper_tests._home(homes, "later-home")
    reaper_tests._record(
        ledger, second.name, engine="codex", codex_session_id=reaper_tests.SESSION_B,
        codex_home=str(second), codex_home_owner_dispatch_id=second.name,
    )
    reaper_tests._set_tree_mtime(
        second, (reaper_tests.NOW - dt.timedelta(days=7)).timestamp(),
    )
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def expire_at_second_home(paths, *, deadline=None, **_kwargs):
        paths = list(paths)
        if paths == [second]:
            assert not first.exists(), "the oldest home is removed before the next census"
            clock[0] = 10.0
            return {os.path.abspath(second): (False, "sweep_deadline")}
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_home_process_snapshot", expire_at_second_home)
    report = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=10.0,
    )

    assert not first.exists()
    assert second.is_dir()
    assert report["deleted_count"] == 1
    assert report["kept_reasons"]["sweep_deadline"] == 1
    assert report["not_reached_count"] == 0


def test_slow_home_census_is_bounded_and_later_home_can_progress(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, first, _record_row = reaper_tests._codex_maintenance_fixture(
        tmp_path, monkeypatch,
    )
    second = reaper_tests._home(homes, "later-home")
    reaper_tests._record(
        ledger, second.name, engine="codex", codex_session_id=reaper_tests.SESSION_B,
        codex_home=str(second), codex_home_owner_dispatch_id=second.name,
    )
    reaper_tests._set_tree_mtime(
        second, (reaper_tests.NOW - dt.timedelta(days=7)).timestamp(),
    )
    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])

    def slow_oldest_census(paths, *, deadline=None, **_kwargs):
        paths = list(paths)
        if paths == [first]:
            assert deadline is not None and deadline < 100.0
            clock[0] = deadline
            return {os.path.abspath(first): (False, "sweep_deadline")}
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_home_process_snapshot", slow_oldest_census)
    report = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=100.0,
    )

    assert first.is_dir()
    assert not second.exists()
    assert report["deleted_count"] == 1
    assert report["kept_reasons"]["sweep_deadline"] == 1
    assert report["not_reached_count"] == 0


def test_consecutive_deadline_limited_home_runs_make_cumulative_progress(
    tmp_path: Path, monkeypatch,
) -> None:
    homes, ledger, _dispatch, _pidfiles = reaper_tests._fixture_tree(
        tmp_path, monkeypatch,
    )
    home_ids = ("a-progress-home", "b-progress-home", "c-progress-home")
    home_paths = {}
    for index, home_id in enumerate(home_ids):
        home = reaper_tests._home(homes, home_id)
        home_paths[home_id] = home
        reaper_tests._record(
            ledger, home_id, engine="codex", codex_session_id=reaper_tests.SESSION_A,
            codex_home=str(home), codex_home_owner_dispatch_id=home_id,
        )
        reaper_tests._set_tree_mtime(
            home, (reaper_tests.NOW - dt.timedelta(days=12 - index)).timestamp(),
        )

    clock = [0.0]
    monkeypatch.setattr(reaper.time, "monotonic", lambda: clock[0])
    classification_censuses = [0]
    candidate_names = set(home_ids)

    def expire_second_candidate_census(paths, *, deadline=None, **_kwargs):
        paths = list(paths)
        if paths and all(Path(path).name in candidate_names for path in paths):
            classification_censuses[0] += 1
            if classification_censuses[0] == 2:
                assert deadline == 10.0
                clock[0] = deadline
                return {
                    os.path.abspath(path): (False, "sweep_deadline")
                    for path in paths
                }
        return {os.path.abspath(path): (True, "") for path in paths}

    monkeypatch.setattr(reaper, "_home_process_snapshot", expire_second_candidate_census)
    first_run = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=10.0,
    )
    first_run_deleted = first_run["deleted_count"]

    clock[0] = 0.0
    classification_censuses[0] = 0
    second_run = reaper_tests._run_codex_maintenance(
        homes, ledger, delete=True, deadline=10.0,
    )
    second_run_deleted = second_run["deleted_count"]

    assert first_run_deleted == second_run_deleted == 1
    assert first_run_deleted + second_run_deleted > max(
        first_run_deleted, second_run_deleted,
    )
    assert not home_paths[home_ids[0]].exists()
    assert not home_paths[home_ids[1]].exists()
    assert home_paths[home_ids[2]].is_dir()
    assert first_run["not_reached_count"] == 1
    assert second_run["not_reached_count"] == 0
