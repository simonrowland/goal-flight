from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

import pytest

import goalflight_compat
import goalflight_journal
import goalflight_watch as watch


DISPATCH_ID = "terminal-seat-cleanup-test"


def _start_tokens() -> tuple[str, str, str]:
    identity = goalflight_compat.process_start_identity(os.getpid())
    assert identity and isinstance(identity.get("start_token"), str)
    baseline = identity["start_token"]
    parsed = watch._parse_process_start_token(baseline)
    assert parsed is not None
    family, values = parsed
    if family == "darwin":
        if values[1] < 999_999:
            second = f"darwin:{values[0]}:{values[1] + 1}"
            earlier = (
                f"darwin:{values[0]}:{values[1] - 1}"
                if values[1]
                else f"darwin:{max(1, values[0] - 1)}:999999"
            )
        else:
            second = f"darwin:{values[0] + 1}:0"
            earlier = f"darwin:{values[0]}:999998"
    else:
        second = f"{family}:{values[0] + 100}"
        earlier = f"{family}:{max(1, values[0] - 1)}"
    return baseline, second, earlier


def _row(pid: int, ppid: int, token: str, *, uid: int | None = None) -> dict:
    return {
        "pid": pid,
        "ppid": ppid,
        "uid": os.geteuid() if uid is None else uid,
        "status": "R",
        "start_token": token,
    }


def _disable_lineage_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        watch,
        "_terminal_seat_has_live_resume_attempt",
        lambda *_args, **_kwargs: False,
    )
    monkeypatch.setattr(
        watch,
        "_terminal_seat_registered_controller_pids",
        lambda *_args, **_kwargs: {},
    )


def _pool_seat(project_root: Path) -> Path:
    seat = project_root / "worktrees" / "s-1"
    seat.mkdir(parents=True, exist_ok=True)
    return seat


@pytest.mark.parametrize("environment", [[], ["GOALFLIGHT_DISPATCH_ID=other-dispatch"]])
def test_orphan_with_missing_or_different_dispatch_id_is_kept(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    environment: list[str],
) -> None:
    _, later, _ = _start_tokens()
    seat = _pool_seat(tmp_path)
    monkeypatch.setattr(watch, "_terminal_process_census", lambda **_kwargs: [_row(501, 1, later)])
    monkeypatch.setattr(goalflight_compat, "_process_cwd", lambda _pid, **_kwargs: str(seat))
    monkeypatch.setattr(goalflight_compat, "_process_environment", lambda _pid, **_kwargs: environment)
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: True)
    _disable_lineage_guard(monkeypatch)

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": _start_tokens()[0]},
        str(seat),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates == []


def test_same_dispatch_id_with_live_nonlaunchd_parent_is_kept(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    baseline, later, earlier = _start_tokens()
    seat = _pool_seat(tmp_path)
    parent_pid, child_pid = 502, 503
    monkeypatch.setattr(
        watch,
        "_terminal_process_census",
        lambda **_kwargs: [_row(parent_pid, 1, earlier), _row(child_pid, parent_pid, later)],
    )
    monkeypatch.setattr(goalflight_compat, "_process_cwd", lambda _pid, **_kwargs: str(seat))
    monkeypatch.setattr(
        goalflight_compat,
        "_process_environment",
        lambda _pid, **_kwargs: [f"GOALFLIGHT_DISPATCH_ID={DISPATCH_ID}"],
    )
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: True)
    _disable_lineage_guard(monkeypatch)

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": baseline},
        str(seat),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates == []


def test_incomplete_environment_read_retains_every_process(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    baseline, later, _ = _start_tokens()
    seat = _pool_seat(tmp_path)
    monkeypatch.setattr(watch, "_terminal_process_census", lambda **_kwargs: [_row(504, 1, later)])
    monkeypatch.setattr(goalflight_compat, "_process_cwd", lambda _pid, **_kwargs: str(seat))
    monkeypatch.setattr(goalflight_compat, "_process_environment", lambda _pid, **_kwargs: None)
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: True)
    _disable_lineage_guard(monkeypatch)

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": baseline},
        str(seat),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates is None


def test_incomplete_process_census_retains_every_process(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    baseline, _, _ = _start_tokens()
    _pool_seat(tmp_path)
    monkeypatch.setattr(watch, "_terminal_process_census", lambda **_kwargs: None)
    _disable_lineage_guard(monkeypatch)

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": baseline},
        str(_pool_seat(tmp_path)),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates is None


def test_orphan_owned_by_another_uid_is_kept(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    baseline, later, _ = _start_tokens()
    seat = _pool_seat(tmp_path)
    monkeypatch.setattr(
        watch,
        "_terminal_process_census",
        lambda **_kwargs: [_row(505, 1, later, uid=os.geteuid() + 1)],
    )
    monkeypatch.setattr(goalflight_compat, "_process_cwd", lambda _pid, **_kwargs: str(seat))
    monkeypatch.setattr(
        goalflight_compat,
        "_process_environment",
        lambda _pid, **_kwargs: [f"GOALFLIGHT_DISPATCH_ID={DISPATCH_ID}"],
    )
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: True)
    _disable_lineage_guard(monkeypatch)

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": baseline},
        str(seat),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates == []


@pytest.mark.parametrize("lifecycle_state", ["STARTING", "RUNNING"])
def test_live_attempt_in_resume_lineage_retains_the_seat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    lifecycle_state: str,
) -> None:
    records = {
        "parent": {"dispatch_id": "parent", "project_root": str(tmp_path)},
        "current": {
            "dispatch_id": "current",
            "project_root": str(tmp_path),
            "parent_dispatch_id": "parent",
        },
        "child": {
            "dispatch_id": "child",
            "project_root": str(tmp_path),
            "parent_dispatch_id": "current",
        },
    }
    seat = _pool_seat(tmp_path)

    class Reader:
        project_root = tmp_path.resolve()

        def read_all(self, query, parameters):
            assert "'STARTING', 'RUNNING'" in query
            assert parameters == (str(self.project_root),)
            return [{"dispatch_id": "child", "lifecycle_state": lifecycle_state}]

    monkeypatch.setattr(watch, "_load_dispatch_record", lambda dispatch_id: records.get(dispatch_id))
    monkeypatch.setattr(
        goalflight_journal.Journal,
        "open_reader",
        classmethod(lambda _cls, _root: Reader()),
    )

    assert watch._terminal_seat_has_live_resume_attempt(
        "current",
        records["current"],
        deadline=time.monotonic() + 2,
    )
    _, worker_start, _ = _start_tokens()
    monkeypatch.setattr(
        watch,
        "_terminal_process_census",
        lambda **_kwargs: pytest.fail("live resume lineage must retain before process census"),
    )
    assert watch._dispatch_seat_cleanup_candidates(
        "current",
        {"start_token": worker_start},
        str(seat),
        dispatch_record=records["current"],
    ) is None


def test_registered_controller_lease_and_descendants_are_never_candidates(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    baseline, later, earlier = _start_tokens()
    seat = _pool_seat(tmp_path)
    lease_pid, lease_child, orphan_pid = 506, 507, 508
    monkeypatch.setattr(
        watch,
        "_terminal_process_census",
        lambda **_kwargs: [
            _row(lease_pid, 1, earlier),
            _row(lease_child, lease_pid, later),
            _row(orphan_pid, 1, later),
        ],
    )
    monkeypatch.setattr(goalflight_compat, "_process_cwd", lambda _pid, **_kwargs: str(seat))
    monkeypatch.setattr(
        goalflight_compat,
        "_process_environment",
        lambda _pid, **_kwargs: [f"GOALFLIGHT_DISPATCH_ID={DISPATCH_ID}"],
    )
    monkeypatch.setattr(goalflight_compat, "process_identity_matches", lambda *_args: True)
    monkeypatch.setattr(
        watch,
        "_terminal_seat_has_live_resume_attempt",
        lambda *_args, **_kwargs: False,
    )

    class Reader:
        project_root = tmp_path.resolve()

        def read_all(self, query, parameters):
            assert "controller_leases" in query
            assert parameters == (str(self.project_root),)
            return [{"pid": lease_pid, "start_token": earlier}]

    monkeypatch.setattr(
        goalflight_journal.Journal,
        "open_reader",
        classmethod(lambda _cls, _root: Reader()),
    )

    candidates = watch._dispatch_seat_cleanup_candidates(
        DISPATCH_ID,
        {"start_token": baseline},
        str(seat),
        dispatch_record={"dispatch_id": DISPATCH_ID, "project_root": str(tmp_path)},
    )

    assert candidates == [(orphan_pid, later)]


def test_read_only_pool_path_is_eligible_for_terminal_cleanup(
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "repo"
    seat = project_root / "worktrees" / ".goalflight-readonly" / "review-seat"
    seat.mkdir(parents=True)

    assert watch._terminal_cleanup_pool_seat(
        str(seat),
        {"project_root": str(project_root)},
        deadline=time.monotonic() + 1,
    ) == seat


@pytest.mark.parametrize(
    "relative_path",
    [Path("worktrees/s-1"), Path("worktrees/controller-a/s-1")],
)
def test_managed_pool_seat_layouts_are_eligible_for_terminal_cleanup(
    tmp_path: Path,
    relative_path: Path,
) -> None:
    project_root = tmp_path / "repo"
    seat = project_root / relative_path
    seat.mkdir(parents=True)

    assert watch._terminal_cleanup_pool_seat(
        str(seat),
        {"project_root": str(project_root)},
        deadline=time.monotonic() + 1,
    ) == seat


def test_darwin_terminal_zombie_probe_never_uses_ps_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(watch.sys, "platform", "darwin")
    monkeypatch.setattr(goalflight_compat, "_darwin_process_bsd_info", lambda _pid: None)
    monkeypatch.setattr(
        goalflight_compat.subprocess,
        "run",
        lambda *_args, **_kwargs: pytest.fail("terminal cleanup must not invoke ps"),
    )

    assert watch._terminal_process_is_zombie(509, deadline=time.monotonic() + 1) is None


def _signal_test_process_if_same_generation(
    pid: int,
    start_token: str,
    signum: int,
) -> bool:
    if goalflight_compat.process_identity_matches(pid, start_token) is not True:
        return False
    try:
        os.kill(pid, signum)
        return True
    except OSError:
        return False


@contextmanager
def _spawn_orphaned_setsidded_grandchild(seat: Path, dispatch_id: str):
    pid_path = seat / "orphan.pid"
    script = r"""
import os
import sys
import time

pid_path = sys.argv[1]
middle = os.fork()
if middle == 0:
    os.setsid()
    grandchild = os.fork()
    if grandchild:
        with open(pid_path, "w", encoding="ascii") as handle:
            handle.write(str(grandchild))
        os._exit(0)
    with open(pid_path, "w", encoding="ascii") as handle:
        handle.write(str(os.getpid()))
    while True:
        time.sleep(10)
os.waitpid(middle, 0)
"""
    environment = dict(os.environ)
    environment["GOALFLIGHT_DISPATCH_ID"] = dispatch_id
    launcher: subprocess.Popen | None = None
    launcher_token: str | None = None
    orphan_pid: int | None = None
    orphan_token: str | None = None

    def acquire_orphan_identity(deadline: float, *, require_orphan: bool) -> bool:
        nonlocal orphan_pid, orphan_token
        while time.monotonic() < deadline:
            if orphan_pid is None:
                try:
                    orphan_pid = int(pid_path.read_text(encoding="ascii"))
                except (OSError, ValueError):
                    time.sleep(0.01)
                    continue
            identity = goalflight_compat.process_start_identity(
                orphan_pid,
                include_ancestry=True,
            )
            token = identity.get("start_token") if isinstance(identity, dict) else None
            if isinstance(token, str) and token:
                orphan_token = token
                if not require_orphan or identity.get("ppid") == 1:
                    return True
            time.sleep(0.01)
        return False

    try:
        launcher = subprocess.Popen(
            [sys.executable, "-c", script, str(pid_path)],
            cwd=seat,
            env=environment,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        launcher_identity = goalflight_compat.process_start_identity(launcher.pid)
        if isinstance(launcher_identity, dict):
            token = launcher_identity.get("start_token")
            launcher_token = token if isinstance(token, str) else None
        launcher.wait(timeout=5)
        if not acquire_orphan_identity(time.monotonic() + 5, require_orphan=True):
            raise AssertionError("setsid grandchild identity was not available as an orphan")
        assert orphan_pid is not None and orphan_token is not None
        yield orphan_pid, orphan_token
    finally:
        if orphan_token is None:
            acquire_orphan_identity(time.monotonic() + 2, require_orphan=False)
        if launcher is not None and launcher.poll() is None and launcher_token:
            _signal_test_process_if_same_generation(
                launcher.pid,
                launcher_token,
                signal.SIGTERM,
            )
            try:
                launcher.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                _signal_test_process_if_same_generation(
                    launcher.pid,
                    launcher_token,
                    signal.SIGKILL,
                )
                try:
                    launcher.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    pass
        if orphan_pid is not None and orphan_token:
            _signal_test_process_if_same_generation(
                orphan_pid,
                orphan_token,
                signal.SIGTERM,
            )
            end = time.monotonic() + 0.5
            while time.monotonic() < end:
                identity = goalflight_compat.process_identity_matches(
                    orphan_pid,
                    orphan_token,
                )
                if identity is False or goalflight_compat.pid_is_zombie(orphan_pid) is True:
                    break
                time.sleep(0.01)
            _signal_test_process_if_same_generation(
                orphan_pid,
                orphan_token,
                signal.SIGKILL,
            )


def _configure_terminal_watcher_main(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    project_root: Path,
    worker_cwd: Path,
    record: dict,
) -> dict:
    state = tmp_path / "state"
    for variable, child in (
        ("GOALFLIGHT_STATE_DIR", state),
        ("GOALFLIGHT_JOURNAL_DIR", state / "journals"),
        ("GOALFLIGHT_WAKE_LEDGER", state / "wake.jsonl"),
        ("GOALFLIGHT_MESSAGES_DIR", state / "messages"),
        ("GOALFLIGHT_TASK_STORE", state / "tasks.json"),
        ("GOALFLIGHT_PIDFILE_DIR", state / "pids"),
    ):
        monkeypatch.setenv(variable, str(child))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    worker_identity = goalflight_compat.process_start_identity(os.getpid())
    assert worker_identity and worker_identity.get("start_token")
    status = tmp_path / "status.json"
    status.write_text("{}", encoding="utf-8")
    tail = tmp_path / "worker.tail"
    tail.write_text(f"!COMPLETE: {DISPATCH_ID} — done\n", encoding="utf-8")
    record.update(
        dispatch_id=DISPATCH_ID,
        project_root=str(project_root),
        worker_pid=os.getpid(),
        worker_identity=worker_identity,
        worker_cwd=str(worker_cwd),
    )
    monkeypatch.setattr(watch, "_load_dispatch_record", lambda _dispatch_id: record)
    monkeypatch.setattr(watch, "_finish_existing_ledger", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        watch,
        "_terminal_seat_has_live_resume_attempt",
        lambda *_args, **_kwargs: False,
    )
    monkeypatch.setattr(
        watch,
        "_terminal_seat_registered_controller_pids",
        lambda *_args, **_kwargs: {},
    )
    monkeypatch.setattr(watch, "worker_alive", lambda _pid, _identity: (False, "dead", None))
    monkeypatch.setattr(watch, "process_group_id", lambda _pid: None)
    monkeypatch.setattr(watch, "pgroup_cpu_pct", lambda _pgid: 0.0)
    monkeypatch.setattr(watch.atexit, "register", lambda _callback: None)
    monkeypatch.setattr(watch.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "goalflight_watch.py",
            "--pid",
            str(os.getpid()),
            "--tail",
            str(tail),
            "--status-json",
            str(status),
            "--dispatch-id",
            DISPATCH_ID,
            "--project-root",
            str(project_root),
            "--worker-cwd",
            str(worker_cwd),
            "--worker-identity-json",
            json.dumps(worker_identity),
            "--poll-secs",
            "0.01",
            "--stay-after-terminal",
        ],
    )
    return worker_identity


def test_terminal_finalization_never_censuses_the_canonical_checkout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "repo"
    project_root.mkdir()
    record: dict = {}
    _configure_terminal_watcher_main(
        monkeypatch,
        tmp_path,
        project_root=project_root,
        worker_cwd=project_root,
        record=record,
    )
    census_called = threading.Event()
    monkeypatch.setattr(
        watch,
        "_terminal_process_census",
        lambda **_kwargs: census_called.set() or [],
    )

    watch.main()

    assert not census_called.wait(0.1)


def test_slow_terminal_discovery_does_not_hold_main_past_its_deadline(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    project_root = tmp_path / "repo"
    seat = _pool_seat(project_root)
    record: dict = {}
    _configure_terminal_watcher_main(
        monkeypatch,
        tmp_path,
        project_root=project_root,
        worker_cwd=seat,
        record=record,
    )
    monkeypatch.setattr(watch, "_TERMINAL_SEAT_SWEEP_TIMEOUT_S", 0.05)
    discovery_started = threading.Event()
    discovery_finished = threading.Event()
    signals: list[tuple[int, int]] = []

    def slow_census(*, deadline: float):
        discovery_started.set()
        time.sleep(0.15)
        discovery_finished.set()
        return []

    monkeypatch.setattr(watch, "_terminal_process_census", slow_census)
    monkeypatch.setattr(
        watch.os,
        "kill",
        lambda pid, signum: signals.append((pid, signum)),
    )
    started = time.monotonic()

    watch.main()

    elapsed = time.monotonic() - started
    assert discovery_started.is_set()
    assert elapsed < 0.5
    assert discovery_finished.wait(1)
    assert signals == []


def test_orphaned_setsidded_grandchild_is_removed_at_watcher_finalization(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    if not hasattr(os, "fork") or not hasattr(os, "setsid"):
        pytest.skip("requires POSIX fork and sessions")
    project_root = tmp_path
    seat = _pool_seat(project_root)
    record: dict = {}
    worker_identity = _configure_terminal_watcher_main(
        monkeypatch,
        tmp_path,
        project_root=project_root,
        worker_cwd=seat,
        record=record,
    )
    sweep_calls: list[str] = []
    real_sweep = watch._sweep_terminal_dispatch_seat

    def record_sweep(*args, **kwargs):
        sweep_calls.append(args[0])
        return real_sweep(*args, **kwargs)

    monkeypatch.setattr(watch, "_sweep_terminal_dispatch_seat", record_sweep)

    with _spawn_orphaned_setsidded_grandchild(seat, DISPATCH_ID) as (
        orphan_pid,
        orphan_token,
    ):
        deadline = time.monotonic() + 2
        census = watch._terminal_process_census(deadline=deadline)
        assert census is not None, "native process census was incomplete"
        orphan_row = next(row for row in census if row["pid"] == orphan_pid)
        assert orphan_row["ppid"] == 1
        assert watch._process_started_after(
            orphan_row["start_token"], worker_identity["start_token"]
        ) is True
        assert goalflight_compat._process_cwd(orphan_pid) == str(seat)
        assert goalflight_compat._process_environment(orphan_pid) is not None
        assert watch._terminal_seat_process_matches(
            orphan_row,
            dispatch_id=DISPATCH_ID,
            seat=seat,
            worker_start_token=worker_identity["start_token"],
            uid=os.geteuid(),
            deadline=deadline,
        ) is True
        candidates = watch._dispatch_seat_cleanup_candidates(
            DISPATCH_ID,
            worker_identity,
            str(seat),
            dispatch_record=record,
            deadline=time.monotonic() + 2,
        )
        assert candidates == [(orphan_pid, orphan_token)], candidates
        watch.main()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if goalflight_compat.process_identity_matches(orphan_pid, orphan_token) is False:
                break
            if goalflight_compat.pid_is_zombie(orphan_pid) is True:
                break
            time.sleep(0.01)
        assert sweep_calls == [DISPATCH_ID]
        identity = goalflight_compat.process_identity_matches(orphan_pid, orphan_token)
        assert identity is False or goalflight_compat.pid_is_zombie(orphan_pid) is True


def test_each_terminal_signal_rechecks_the_process_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidates = [(601, "identity-601"), (602, "identity-602")]
    events: list[tuple[str, int, str | int]] = []
    now = [0.0]
    monkeypatch.setattr(watch, "_dispatch_seat_cleanup_candidates", lambda *_args, **_kwargs: candidates)
    monkeypatch.setattr(
        watch,
        "_terminal_seat_has_live_resume_attempt",
        lambda *_args, **_kwargs: events.append(("lineage", 0, "clear")) or False,
    )
    monkeypatch.setattr(
        watch,
        "_terminal_seat_registered_controller_pids",
        lambda *_args, **_kwargs: events.append(("leases", 0, "read")) or {},
    )
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: events.append(("identity", pid, token)) or True,
    )
    monkeypatch.setattr(watch, "_terminal_process_is_zombie", lambda _pid, **_kwargs: False)
    monkeypatch.setattr(watch.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(watch.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(
        watch.os,
        "kill",
        lambda pid, signum: events.append(("signal", pid, signum)),
    )

    watch._sweep_terminal_dispatch_seat(
        DISPATCH_ID,
        {"start_token": "ignored-by-mocked-candidates"},
        "/seat",
        dispatch_record={"dispatch_id": DISPATCH_ID},
    )

    signals = [index for index, event in enumerate(events) if event[0] == "signal"]
    assert len(signals) == 4
    term_signals = [
        index for index in signals if events[index][2] == signal.SIGTERM
    ]
    kill_signals = [
        index for index in signals if events[index][2] == signal.SIGKILL
    ]
    assert max(term_signals) < min(kill_signals)
    for index in signals:
        signal_event = events[index]
        previous = events[index - 1]
        assert previous == ("identity", signal_event[1], f"identity-{signal_event[1]}")
        assert events[index - 2][0] == "leases"
        assert events[index - 3][0] == "lineage"


def test_each_signal_rechecks_controller_lease_descendants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidates = [(601, "identity-601"), (602, "identity-602")]
    events: list[tuple[str, int, str | int]] = []
    now = [0.0]

    def candidates_with_census(*_args, census_out, **_kwargs):
        census_out.update(
            {
                700: _row(700, 1, "lease-token"),
                601: _row(601, 700, "identity-601"),
                602: _row(602, 1, "identity-602"),
            }
        )
        return candidates

    monkeypatch.setattr(
        watch,
        "_dispatch_seat_cleanup_candidates",
        candidates_with_census,
    )
    monkeypatch.setattr(
        watch,
        "_terminal_seat_has_live_resume_attempt",
        lambda *_args, **_kwargs: events.append(("lineage", 0, "clear")) or False,
    )
    monkeypatch.setattr(
        watch,
        "_terminal_seat_registered_controller_pids",
        lambda *_args, **_kwargs: events.append(("leases", 700, "read"))
        or {700: "lease-token"},
    )
    monkeypatch.setattr(
        goalflight_compat,
        "process_identity_matches",
        lambda pid, token: events.append(("identity", pid, token)) or True,
    )
    monkeypatch.setattr(watch, "_terminal_process_is_zombie", lambda _pid, **_kwargs: False)
    monkeypatch.setattr(watch.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(watch.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(
        watch.os,
        "kill",
        lambda pid, signum: events.append(("signal", pid, signum)),
    )

    watch._sweep_terminal_dispatch_seat(
        DISPATCH_ID,
        {"start_token": "ignored-by-mocked-candidates"},
        "/seat",
        dispatch_record={"dispatch_id": DISPATCH_ID},
    )

    assert [(event[1], event[2]) for event in events if event[0] == "signal"] == [
        (602, signal.SIGTERM),
        (602, signal.SIGKILL),
    ]
    assert len([event for event in events if event[0] == "leases"]) == 3
    for index, event in enumerate(events):
        if event[0] == "signal":
            assert events[index - 1][0] == "identity"
            assert events[index - 2][0] == "leases"
            assert events[index - 3][0] == "lineage"
