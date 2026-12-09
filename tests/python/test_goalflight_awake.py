from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_awake as awake  # noqa: E402


def _state_dir(monkeypatch, state_dir: Path) -> None:
    monkeypatch.setattr(awake.goalflight_compat, "resolve_state_dir", lambda: state_dir)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state_dir))


def _sweep_home_awake_ages(
    finished_home_keys, existing_home_ids, *, persist=True,
    preserve_unlisted=False,
):
    identities = {
        home_id: {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 100}
        for home_id in existing_home_ids
    }
    return awake.sweep_home_awake_ages(
        finished_home_keys, existing_home_ids,
        namespace="dispatch-homes", persist=persist,
        home_identities=identities,
        preserve_unlisted=preserve_unlisted,
    )


def _home_entry(seconds: float, finished_key: str | None = "attempt-a") -> dict:
    return {
        "finished_key": finished_key, "awake_seconds": seconds,
        "st_dev": 1, "st_ino": 2, "newest_mtime_ns": 100,
    }


def _write_state(
    state_dir: Path, *, boot_uuid: str, uptime_raw: float, homes: dict,
    wall_time: float = 1000, hostname: str | None = None, uid: int | None = None,
    legacy: bool = False,
) -> Path:
    path = (
        state_dir / awake._LEGACY_STATE_FILENAME
        if legacy
        else awake._namespace_paths(state_dir, "dispatch-homes")[0]
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "boot_uuid": boot_uuid,
        "uptime_raw": uptime_raw,
        "wall_time": wall_time,
        "hostname": socket.gethostname() if hostname is None else hostname,
        "uid": os.getuid() if uid is None else uid,
        "homes": {
            home_id: entry if isinstance(entry, dict) else _home_entry(entry)
            for home_id, entry in homes.items()
        },
    }))
    return path


def _record_state(state_dir: Path, home_id: str) -> dict | None:
    path = (
        awake._dispatch_home_record_path(state_dir, home_id)
        if hasattr(awake, "_dispatch_home_record_path")
        else awake._namespace_paths(state_dir, "dispatch-homes")[0]
    )
    return awake._read_state(path)


def _record_entry(state_dir: Path, home_id: str) -> dict | None:
    state = _record_state(state_dir, home_id)
    if state is None:
        return None
    entry = state["homes"].get(home_id)
    if entry is None:
        return None
    return {key: value for key, value in entry.items() if not key.startswith("sample_")}


def test_same_boot_adds_raw_uptime_delta(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(20)},
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    monkeypatch.setattr(awake.time, "time", lambda: 1060)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": 80}
    assert _record_state(tmp_path, "home-a")["uptime_raw"] == 160


def test_preview_returns_age_without_writing_state_or_lock(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(20)},
    )
    before = path.read_bytes()
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    monkeypatch.setattr(awake.time, "time", lambda: 1060)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"}, persist=False,
    ) == {"home-a": 80}
    assert path.read_bytes() == before
    assert not awake._namespace_paths(tmp_path, "dispatch-homes")[1].exists()


def test_namespaces_keep_counters_when_swept_alternately(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    clock = {"uptime": 100.0, "wall": 1000.0}
    monkeypatch.setattr(
        awake, "_clock_sample", lambda: ("boot-a", clock["uptime"]),
    )
    monkeypatch.setattr(awake.time, "time", lambda: clock["wall"])

    assert _sweep_home_awake_ages({"home-a": "attempt-a"}, {"home-a"}) == {"home-a": 0}
    assert awake.sweep_home_awake_ages(
        {"seat-a": "seat-a"}, {"seat-a"}, namespace="seats",
    ) == {"seat-a": 0}

    clock.update(uptime=160.0, wall=1060.0)
    assert _sweep_home_awake_ages({"home-a": "attempt-a"}, {"home-a"}) == {"home-a": 60}
    assert awake.sweep_home_awake_ages(
        {"seat-a": "seat-a"}, {"seat-a"}, namespace="seats",
    ) == {"seat-a": 60}

    clock.update(uptime=220.0, wall=1120.0)
    assert _sweep_home_awake_ages({"home-a": "attempt-a"}, {"home-a"}) == {"home-a": 120}
    assert awake.sweep_home_awake_ages(
        {"seat-a": "seat-a"}, {"seat-a"}, namespace="seats",
    ) == {"seat-a": 120}
    assert awake._namespace_paths(tmp_path, "dispatch-homes")[1] != awake._namespace_paths(tmp_path, "seats")[1]


def test_dispatch_home_namespace_migrates_legacy_state(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    legacy_path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(20)}, legacy=True,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    monkeypatch.setattr(awake.time, "time", lambda: 1060)

    assert _sweep_home_awake_ages({"home-a": "attempt-a"}, {"home-a"}) == {"home-a": 80}
    assert _record_entry(tmp_path, "home-a") == _home_entry(80)
    assert json.loads(legacy_path.read_text())["homes"] == {"home-a": _home_entry(20)}


def test_corrupt_legacy_state_invalidates_other_home_records(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    legacy_path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={
            "home-a": _home_entry(82_800, "attempt-a"),
            "home-b": _home_entry(82_800, "attempt-b"),
        },
        wall_time=1000, legacy=True,
    )
    valid_legacy = legacy_path.read_bytes()
    clock = {"uptime": 100.0, "wall": 1000.0}
    monkeypatch.setattr(
        awake, "_clock_sample", lambda: ("boot-a", clock["uptime"]),
    )
    monkeypatch.setattr(awake.time, "time", lambda: clock["wall"])

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a", "home-b": "attempt-b"},
        {"home-a", "home-b"},
    ) == {"home-a": 82_800, "home-b": 82_800}
    legacy_path.write_text("{ unreadable legacy state", encoding="utf-8")
    clock.update(uptime=100.0, wall=1000.0)
    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"}, preserve_unlisted=True,
    ) == {"home-a": 0}

    legacy_path.write_bytes(valid_legacy)
    clock.update(uptime=200.0, wall=1100.0)
    assert _sweep_home_awake_ages(
        {"home-b": "attempt-b"}, {"home-b"}, preserve_unlisted=True,
    ) == {"home-b": 0}


def test_corrupt_legacy_state_is_archived_once_for_per_home_updates(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    home_ids = {"home-a", "home-b", "home-c"}
    finished_keys = {home_id: f"attempt-{home_id}" for home_id in home_ids}
    legacy_path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={
            home_id: _home_entry(82_800, finished_key)
            for home_id, finished_key in finished_keys.items()
        },
        wall_time=1000, legacy=True,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 100))
    monkeypatch.setattr(awake.time, "time", lambda: 1000)

    assert _sweep_home_awake_ages(finished_keys, home_ids) == {
        home_id: 82_800 for home_id in home_ids
    }
    legacy_path.write_text("{ corrupt legacy state", encoding="utf-8")

    for home_id in sorted(home_ids):
        assert _sweep_home_awake_ages(
            {home_id: finished_keys[home_id]}, {home_id},
            preserve_unlisted=True,
        ) == {home_id: 0}

    records_dir = awake._dispatch_home_records_dir(tmp_path)
    record_archives = [
        path for path in tmp_path.iterdir()
        if path.name.startswith(records_dir.name + ".corrupt")
    ]
    assert len(record_archives) == 1, record_archives
    assert not legacy_path.exists()
    assert legacy_path.with_name(legacy_path.name + ".corrupt").read_text(
        encoding="utf-8",
    ) == "{ corrupt legacy state"


def test_dispatch_home_primary_migration_preserves_age_and_archives_source(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    home_id = ".gN"
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={home_id: _home_entry(20)}, wall_time=1000,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    monkeypatch.setattr(awake.time, "time", lambda: 1060)

    assert _sweep_home_awake_ages(
        {home_id: "attempt-a"}, {home_id},
    ) == {home_id: 80}

    record_path = awake._dispatch_home_record_path(tmp_path, home_id)
    assert record_path.parent == awake._dispatch_home_records_dir(tmp_path)
    assert awake._dispatch_home_record_path(
        tmp_path, "../outside",
    ).parent == record_path.parent
    assert _record_entry(tmp_path, home_id) == _home_entry(80)
    record = _record_state(tmp_path, home_id)
    assert record["homes"][home_id]["sample_boot_uuid"] == "boot-a"
    assert record["homes"][home_id]["sample_uptime_raw"] == 160
    assert record["homes"][home_id]["sample_wall_time"] == 1060
    assert not path.exists()
    archived = path.with_name(path.name + ".migrated")
    assert json.loads(archived.read_text())["homes"][home_id] == _home_entry(20)


def test_partial_primary_migration_returns_unknown_age_until_retry(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(20), "home-b": _home_entry(30)},
        wall_time=1000,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    monkeypatch.setattr(awake.time, "time", lambda: 1060)
    write_state = awake._write_state
    writes = 0

    def fail_second_record(path_arg, state):
        nonlocal writes
        if path_arg.parent == awake._dispatch_home_records_dir(tmp_path):
            writes += 1
            if writes == 2:
                raise OSError("simulated partial migration")
        write_state(path_arg, state)

    monkeypatch.setattr(awake, "_write_state", fail_second_record)
    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a", "home-b": "attempt-a"},
        {"home-a", "home-b"},
    ) == {"home-a": None, "home-b": None}
    assert path.exists()
    assert not path.with_name(path.name + ".migrated").exists()

    monkeypatch.setattr(awake, "_write_state", write_state)
    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a", "home-b": "attempt-a"},
        {"home-a", "home-b"},
    ) == {"home-a": 80, "home-b": 90}
    assert not path.exists()


def test_single_home_update_serializes_constant_entries_in_large_store(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    home_ids = [f".g{index:04d}" for index in range(3000)]
    identities = {
        home_id: {"st_dev": 1, "st_ino": 2, "newest_mtime_ns": 100}
        for home_id in home_ids
    }
    _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={home_id: _home_entry(10) for home_id in home_ids},
        wall_time=1000,
    )
    clock = {"uptime": 100.0, "wall": 1000.0}
    monkeypatch.setattr(
        awake, "_clock_sample", lambda: ("boot-a", clock["uptime"]),
    )
    monkeypatch.setattr(awake.time, "time", lambda: clock["wall"])
    assert awake.sweep_home_awake_ages(
        {}, set(), namespace="dispatch-homes", preserve_unlisted=True,
    ) == {}

    serialized_entries = 0
    write_state = awake._write_state

    def count_serialized_entries(path, state):
        nonlocal serialized_entries
        serialized_entries += len(state["homes"])
        write_state(path, state)

    monkeypatch.setattr(awake, "_write_state", count_serialized_entries)
    clock.update(uptime=200.0, wall=1100.0)
    home_id = home_ids[1234]
    assert awake.sweep_home_awake_ages(
        {home_id: "attempt-a"}, {home_id}, namespace="dispatch-homes",
        home_identities={home_id: identities[home_id]}, preserve_unlisted=True,
    ) == {home_id: 110}
    assert serialized_entries == 1


def test_forget_before_first_sweep_migrates_and_resets_legacy_counter(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(9000)}, legacy=True,
    )
    assert awake.forget_home_awake_age(
        "home-a", namespace="dispatch-homes",
    ) is True
    assert _record_entry(tmp_path, "home-a") is None

    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 200))
    assert _sweep_home_awake_ages({"home-a": "attempt-a"}, {"home-a"}) == {"home-a": 0}


def test_calendar_step_does_not_change_raw_delta(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 160))
    for wall_time in (1_000_000, -99_000_000):
        _write_state(
            tmp_path, boot_uuid="boot-a", uptime_raw=100,
            homes={"home-a": _home_entry(20)},
        )
        monkeypatch.setattr(awake.time, "time", lambda: wall_time)
        assert _sweep_home_awake_ages(
            {"home-a": "attempt-a"}, {"home-a"},
        ) == {"home-a": 80}


def test_reboot_adds_only_post_boot_raw_uptime(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-before", uptime_raw=90_000,
        homes={"home-a": _home_entry(30)},
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-after", 5))
    monkeypatch.setattr(awake.time, "time", lambda: 100_000)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": 35}
    state = _record_state(tmp_path, "home-a")
    assert state["boot_uuid"] == "boot-after"
    assert state["uptime_raw"] == 5


def test_new_home_starts_at_zero_and_absent_homes_are_dropped(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(10), "removed-home": _home_entry(500)},
        wall_time=100,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 200))
    monkeypatch.setattr(awake.time, "time", lambda: 200)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a", "home-new": "attempt-new"},
        {"home-a", "home-new"},
    ) == {
        "home-a": 110,
        "home-new": 0,
    }
    assert _record_entry(tmp_path, "home-a") == _home_entry(110)
    assert _record_entry(tmp_path, "home-new") == _home_entry(0, "attempt-new")
    assert _record_entry(tmp_path, "removed-home") is None


def test_forgetting_home_age_makes_it_start_at_zero_next_sweep(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(9000)},
    )
    assert awake.forget_home_awake_age("home-a", namespace="dispatch-homes") is True
    assert _record_entry(tmp_path, "home-a") is None

    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 200))
    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": 0}


def test_forget_unlinks_unreadable_home_awake_record(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    records_dir = awake._dispatch_home_records_dir(tmp_path)
    records_dir.mkdir(parents=True)
    awake._dispatch_home_initialized_path(tmp_path).touch()
    record_path = awake._dispatch_home_record_path(tmp_path, "home-a")
    record_path.write_text("{ unreadable record", encoding="utf-8")

    assert awake.forget_home_awake_age("home-a", namespace="dispatch-homes")
    assert not record_path.exists()


def test_forget_reports_unlink_failure_for_unreadable_record(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    records_dir = awake._dispatch_home_records_dir(tmp_path)
    records_dir.mkdir(parents=True)
    awake._dispatch_home_initialized_path(tmp_path).touch()
    record_path = awake._dispatch_home_record_path(tmp_path, "home-a")
    record_path.write_text("{ unreadable record", encoding="utf-8")
    unlink = Path.unlink

    def fail_record_unlink(path, *args, **kwargs):
        if path == record_path:
            raise PermissionError("simulated record unlink failure")
        return unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_record_unlink)
    assert not awake.forget_home_awake_age("home-a", namespace="dispatch-homes")
    assert record_path.exists()


@pytest.mark.parametrize("contents", [
    None,
    "{ unreadable json",
    json.dumps({"boot_uuid": "boot-a", "uptime_raw": 10 ** 400, "homes": {}}),
])
def test_missing_or_unreadable_state_starts_all_homes_at_zero(
    monkeypatch, tmp_path, contents,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    if contents is not None:
        awake._namespace_paths(tmp_path, "dispatch-homes")[0].write_text(contents)
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 1234))

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a", "home-b": "attempt-b"},
        {"home-a", "home-b"},
    ) == {
        "home-a": 0,
        "home-b": 0,
    }


def test_concurrent_sweeps_are_serialized_and_do_not_double_add(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(10)},
    )
    active = 0
    maximum_active = 0
    active_lock = threading.Lock()

    def sample():
        nonlocal active, maximum_active
        with active_lock:
            active += 1
            maximum_active = max(maximum_active, active)
        time.sleep(0.05)
        with active_lock:
            active -= 1
        return "boot-a", 200

    monkeypatch.setattr(awake, "_clock_sample", sample)
    monkeypatch.setattr(awake.time, "time", lambda: 1100)
    start = threading.Barrier(3)
    results: list[dict[str, float | None]] = []

    def run_sweep() -> None:
        start.wait()
        results.append(_sweep_home_awake_ages(
            {"home-a": "attempt-a"}, {"home-a"},
        ))

    workers = [threading.Thread(target=run_sweep) for _ in range(2)]
    for worker in workers:
        worker.start()
    start.wait()
    for worker in workers:
        worker.join(timeout=5)

    assert all(not worker.is_alive() for worker in workers)
    assert maximum_active == 1
    assert results == [{"home-a": 110}, {"home-a": 110}]
    assert _record_entry(tmp_path, "home-a") == _home_entry(110)


def test_two_reapers_and_forget_serialize_without_losing_reset(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    home_a, home_b = "home-a", "home-b"
    homes = {home_a: _home_entry(1000), home_b: _home_entry(500)}
    if hasattr(awake, "_dispatch_home_record_path"):
        records_dir = awake._dispatch_home_records_dir(tmp_path)
        awake._mark_dispatch_home_store_initialized(records_dir)
        for home_id, entry in homes.items():
            awake._write_state(
                awake._dispatch_home_record_path(tmp_path, home_id),
                {
                    "boot_uuid": "boot-a",
                    "uptime_raw": 100,
                    "wall_time": 1000,
                    "hostname": socket.gethostname(),
                    "uid": os.getuid(),
                    "homes": {home_id: entry},
                },
            )
    else:
        _write_state(
            tmp_path, boot_uuid="boot-a", uptime_raw=100,
            homes=homes, wall_time=1000,
        )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 200))
    monkeypatch.setattr(awake.time, "time", lambda: 1100)
    write_path_a = (
        awake._dispatch_home_record_path(tmp_path, home_a)
        if hasattr(awake, "_dispatch_home_record_path")
        else awake._namespace_paths(tmp_path, "dispatch-homes")[0]
    )
    update_a_writing = threading.Event()
    release_update_a = threading.Event()
    blocked_once = False
    write_state = awake._write_state

    def pause_update_a(path, state):
        nonlocal blocked_once
        if path == write_path_a and not blocked_once:
            blocked_once = True
            update_a_writing.set()
            assert release_update_a.wait(timeout=5)
        write_state(path, state)

    monkeypatch.setattr(awake, "_write_state", pause_update_a)
    lock_waiting = {
        "reaper-b": threading.Event(),
        "forget": threading.Event(),
    }
    real_flock = awake.goalflight_compat.flock

    def announce_lock_wait(file, operation):
        waiting = lock_waiting.get(threading.current_thread().name)
        if operation == awake.goalflight_compat.LOCK_EX and waiting is not None:
            waiting.set()
        return real_flock(file, operation)

    monkeypatch.setattr(awake.goalflight_compat, "flock", announce_lock_wait)
    outcomes: dict[str, object] = {}

    def run_reaper(home_id: str) -> None:
        try:
            outcomes[threading.current_thread().name] = _sweep_home_awake_ages(
                {home_id: "attempt-a"}, {home_id}, preserve_unlisted=True,
            )
        except BaseException as error:  # surface worker failures in the test thread
            outcomes[threading.current_thread().name] = error

    def run_forget() -> None:
        try:
            outcomes["forget"] = awake.forget_home_awake_age(
                home_a, namespace="dispatch-homes",
            )
        except BaseException as error:
            outcomes["forget"] = error

    first = threading.Thread(
        name="reaper-a", target=run_reaper, args=(home_a,),
    )
    second = threading.Thread(
        name="reaper-b", target=run_reaper, args=(home_b,),
    )
    forgetter = threading.Thread(name="forget", target=run_forget)
    first.start()
    assert update_a_writing.wait(timeout=5)
    second.start()
    forgetter.start()
    assert lock_waiting["reaper-b"].wait(timeout=5)
    assert lock_waiting["forget"].wait(timeout=5)
    release_update_a.set()
    for worker in (first, second, forgetter):
        worker.join(timeout=5)

    assert all(not worker.is_alive() for worker in (first, second, forgetter))
    assert outcomes == {
        "reaper-a": {home_a: 1100},
        "reaper-b": {home_b: 600},
        "forget": True,
    }
    assert _record_entry(tmp_path, home_a) is None
    assert _record_entry(tmp_path, home_b) == _home_entry(600)


def test_new_finished_attempt_starts_at_zero_between_sweeps(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(47 * 60 * 60, "old-attempt:finished")},
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 4000))
    monkeypatch.setattr(awake.time, "time", lambda: 4900)

    assert _sweep_home_awake_ages(
        {"home-a": "new-attempt:finished"}, {"home-a"},
    ) == {"home-a": 0}
    assert _record_entry(tmp_path, "home-a") == _home_entry(
        0, "new-attempt:finished",
    )


def test_missing_record_home_resets_finished_sample_and_gone_home_is_dropped(
    monkeypatch, tmp_path,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(50), "gone-home": _home_entry(70)},
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 200))
    monkeypatch.setattr(awake.time, "time", lambda: 1100)

    assert _sweep_home_awake_ages({}, {"home-a"}) == {"home-a": 0}
    assert _record_entry(tmp_path, "home-a") == _home_entry(0, None)


def test_unreadable_boot_uuid_does_not_advance_counter(monkeypatch, tmp_path) -> None:
    _state_dir(monkeypatch, tmp_path)
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(50)},
    )
    before = path.read_text()
    monkeypatch.setattr(awake, "_clock_sample", lambda: None)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": None}
    assert path.read_text() == before


@pytest.mark.parametrize("current_boot", ["boot-a", "boot-b"])
def test_raw_delta_is_capped_by_elapsed_wall_time(
    monkeypatch, tmp_path, current_boot,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(10)}, wall_time=1000,
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: (current_boot, 10_000))
    monkeypatch.setattr(awake.time, "time", lambda: 1010)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": 80}


@pytest.mark.parametrize("foreign_field", ["hostname", "uid"])
def test_foreign_state_starts_current_home_at_zero(
    monkeypatch, tmp_path, foreign_field,
) -> None:
    _state_dir(monkeypatch, tmp_path)
    foreign = {
        "hostname": "another-host",
        "uid": os.getuid() + 1,
    }
    path = _write_state(
        tmp_path, boot_uuid="boot-a", uptime_raw=100,
        homes={"home-a": _home_entry(5000)},
        hostname=foreign["hostname"] if foreign_field == "hostname" else socket.gethostname(),
        uid=foreign["uid"] if foreign_field == "uid" else os.getuid(),
    )
    monkeypatch.setattr(awake, "_clock_sample", lambda: ("boot-a", 100_000))
    monkeypatch.setattr(awake.time, "time", lambda: 100_000)

    assert _sweep_home_awake_ages(
        {"home-a": "attempt-a"}, {"home-a"},
    ) == {"home-a": 0}
    state = _record_state(tmp_path, "home-a")
    assert state["hostname"] == socket.gethostname()
    assert state["uid"] == os.getuid()


def test_linux_clock_uses_monotonic_and_kernel_boot_id(monkeypatch) -> None:
    monkeypatch.setattr(awake.sys, "platform", "linux")
    monkeypatch.setattr(
        Path, "read_text",
        lambda self, encoding=None: "boot-linux\n"
        if str(self) == "/proc/sys/kernel/random/boot_id"
        else pytest.fail(f"unexpected path: {self}"),
    )

    def clock_gettime(clock_id):
        assert clock_id == awake.time.CLOCK_MONOTONIC
        return 42.5

    monkeypatch.setattr(awake.time, "clock_gettime", clock_gettime)

    assert awake._clock_sample() == ("boot-linux", 42.5)


def test_macos_clock_uses_uptime_raw_and_boot_session_uuid(monkeypatch) -> None:
    monkeypatch.setattr(awake.sys, "platform", "darwin")
    monkeypatch.setattr(awake.time, "CLOCK_UPTIME_RAW", 99, raising=False)
    monkeypatch.setattr(awake, "_BOOT_SESSION_UUID_CACHE", None, raising=False)
    sysctl_calls = 0

    def read_boot_session_uuid(argv, **kwargs):
        nonlocal sysctl_calls
        sysctl_calls += 1
        if argv != ["sysctl", "-n", "kern.bootsessionuuid"]:
            pytest.fail("unexpected sysctl arguments")
        return SimpleNamespace(stdout="boot-macos\n")

    monkeypatch.setattr(
        awake, "subprocess", SimpleNamespace(
            run=read_boot_session_uuid,
            PIPE=subprocess.PIPE,
            DEVNULL=subprocess.DEVNULL,
            SubprocessError=subprocess.SubprocessError,
        ),
    )

    clock_calls = 0

    def clock_gettime(clock_id):
        nonlocal clock_calls
        assert clock_id == 99
        clock_calls += 1
        return 9.5 + clock_calls

    monkeypatch.setattr(awake.time, "clock_gettime", clock_gettime)

    assert awake._clock_sample() == ("boot-macos", 10.5)
    assert awake._clock_sample() == ("boot-macos", 11.5)
    assert clock_calls == 2
    assert sysctl_calls == 1
