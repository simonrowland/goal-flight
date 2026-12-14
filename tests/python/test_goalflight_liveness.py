"""Focused tests for Phase 1 CPU/heartbeat liveness helpers."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("liveness tests use POSIX start_new_session process trees")

import asyncio
import datetime as dt
import errno
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import goalflight_liveness  # noqa: E402
import goalflight_capacity  # noqa: E402
from goalflight_liveness import (  # noqa: E402
    INDETERMINATE_LIVENESS_FLOOR_S,
    LIVENESS_INDETERMINATE_STATE,
    TREE_PROBE_MEASURED,
    TREE_PROBE_SKIPPED,
    TREE_PROBE_UNAVAILABLE,
    _system_starved_uncached,
    active_monotonic,
    heartbeat_wedge_decision,
    IdleLivenessGate,
    LivenessThresholds,
    classify_liveness,
    cpu_confirmed_idle,
    cpu_liveness_keep_waiting,
    _CPU_SAMPLE_WARM_MIN_S,
    cpu_pct_from_cputime_delta,
    parse_ps_cputime,
    parse_ps_pgroup_cputime,
    pgroup_cpu_pct,
    progress_stall_decision,
    resolve_indeterminate_timeout_s,
    system_starved,
    system_sleep_pause_note,
    system_sleep_pause_s,
)
import goalflight_acp_client as acp_client  # noqa: E402
from goalflight_acp_client import AcpLivenessActivity  # noqa: E402


def skipif(condition: bool, reason: str):
    def _decorator(func):
        def _wrapped(*args, **kwargs):
            if condition:
                print(f"SKIP: {func.__name__}: {reason}")
                return None
            return func(*args, **kwargs)
        return _wrapped
    return _decorator


def _update(session_update: str, text: str = "x") -> dict:
    return {
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s",
            "update": {
                "sessionUpdate": session_update,
                "content": {"type": "text", "text": text},
            },
        },
    }


def _tool_update(tool_id: str = "t1", status: str = "running") -> dict:
    return {
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": "s",
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": tool_id,
                "status": status,
            },
        },
    }


def _read_status(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_write_status_emits_epoch_for_real_status_schemas() -> None:
    with tempfile.TemporaryDirectory() as td:
        base = Path(td)
        for schema in ("goalflight.status.v1", "goalflight.acp-run.v1"):
            status = base / f"{schema}.json"
            goalflight_liveness.write_status(
                status,
                {
                    "schema": schema,
                    "seq": 1,
                    "dispatch_id": f"{schema}-dispatch",
                    "state": "running",
                },
            )
            payload = _read_status(status)
            assert isinstance(payload.get("epoch"), str) and payload["epoch"], payload


def test_terminal_complete_status_and_result_are_first_writer_wins() -> None:
    with tempfile.TemporaryDirectory() as td:
        status = Path(td) / "status.json"
        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "dispatch_id": "terminal-first-writer",
                "state": "complete",
                "terminal_state": "complete",
                "result_text": "completed result",
            },
        )
        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "dispatch_id": "terminal-first-writer",
                "state": "complete",
                "terminal_state": "complete",
                "result_text": "late duplicate result",
            },
        )
        assert _read_status(status)["result_text"] == "completed result"
        note = {"type": "superseded_duplicate_attempt", "attempt_id": "late-attempt"}
        assert goalflight_liveness.append_terminal_complete_note(
            status, "superseded_duplicate_attempt", note
        )
        payload = _read_status(status)
        assert payload["state"] == "complete", payload
        assert payload["result_text"] == "completed result", payload
        assert payload["superseded_duplicate_attempt"] == [note], payload


def test_status_lock_treats_windows_contention_as_deadline(monkeypatch) -> None:
    with tempfile.TemporaryDirectory() as td:
        lock = goalflight_liveness.StatusWriteLock(Path(td) / "status.json")

        def windows_contention(*_args) -> None:
            raise BlockingIOError(errno.EDEADLK, "lock is held")

        monkeypatch.setattr(goalflight_liveness.goalflight_compat, "flock", windows_contention)
        assert not lock.acquire_until(time.monotonic() + 0.01, poll_s=0.001)
        assert lock._lock_file is None


def test_write_status_epoch_stable_until_status_recreation() -> None:
    with tempfile.TemporaryDirectory() as td:
        status = Path(td) / "status.json"
        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "seq": 1,
                "dispatch_id": "epoch-stability",
                "state": "running",
            },
        )
        first = _read_status(status)

        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "seq": 2,
                "dispatch_id": "epoch-stability",
                "state": "running",
            },
        )
        second = _read_status(status)

        status.unlink()
        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "seq": 1,
                "dispatch_id": "epoch-stability",
                "state": "running",
            },
        )
        recreated = _read_status(status)

    assert second["seq"] == 2, second
    assert first["epoch"] == second["epoch"], (first, second)
    assert recreated["seq"] == 1, recreated
    assert recreated["epoch"] != first["epoch"], (first, recreated)


def test_write_status_preserves_out_of_band_recreated_epoch() -> None:
    with tempfile.TemporaryDirectory() as td:
        status = Path(td) / "status.json"
        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "seq": 1,
                "dispatch_id": "epoch-out-of-band",
                "state": "running",
            },
        )
        first = _read_status(status)

        recovered = {
            "schema": "goalflight.status.v1",
            "seq": 1,
            "dispatch_id": "epoch-out-of-band",
            "state": "running",
            "epoch": "status-out-of-band-recovery",
        }
        status.write_text(json.dumps(recovered) + "\n", encoding="utf-8")

        goalflight_liveness.write_status(
            status,
            {
                "schema": "goalflight.status.v1",
                "seq": 2,
                "dispatch_id": "epoch-out-of-band",
                "state": "worker_dead",
            },
        )
        salvaged = _read_status(status)

    assert first["epoch"] != "status-out-of-band-recovery", (first, salvaged)
    assert salvaged["epoch"] == "status-out-of-band-recovery", salvaged


def test_status_tmp_path_is_unique_sibling() -> None:
    with tempfile.TemporaryDirectory() as td:
        status = Path(td) / "status.json"
        first = goalflight_liveness.status_tmp_path(status)
        second = goalflight_liveness.status_tmp_path(status)
        assert first != second, (first, second)
        assert first.parent == status.parent and second.parent == status.parent
        assert first.name.startswith(".status.json.") and first.name.endswith(".json.tmp"), first


def test_busy_silent_worker_classifies_running_quiet() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    state = classify_liveness(
        pid_alive=True,
        pgroup_cpu=12.5,
        seconds_since_event=30.0,
        thresholds=thresholds,
    )
    assert state == "running_quiet", state


def test_idle_silent_worker_classifies_wedged() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    state = classify_liveness(
        pid_alive=True,
        pgroup_cpu=0.0,
        seconds_since_event=30.0,
        thresholds=thresholds,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    )
    assert state == "wedged", state


def test_quiet_worker_with_live_child_classifies_running_quiet() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    state = classify_liveness(
        pid_alive=True,
        pgroup_cpu=0.0,
        seconds_since_event=30.0,
        thresholds=thresholds,
        live_descendants=1,
    )
    assert state == "running_quiet", state


def test_quiet_worker_with_fresh_tree_classifies_running_quiet() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    state = classify_liveness(
        pid_alive=True,
        pgroup_cpu=0.0,
        seconds_since_event=30.0,
        thresholds=thresholds,
        live_descendants=0,
        tree_age_s=2.0,
    )
    assert state == "running_quiet", state


def test_stale_tree_without_children_still_wedges() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    state = classify_liveness(
        pid_alive=True,
        pgroup_cpu=0.0,
        seconds_since_event=30.0,
        thresholds=thresholds,
        live_descendants=0,
        tree_age_s=10.0,
    )
    assert state == "wedged", state


def test_unmeasured_descendants_do_not_invent_a_kill() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert classify_liveness(
        True, None, 30.0, thresholds, live_descendants=None, tree_age_s=None
    ) == "running"


def test_unknown_descendants_with_idle_cpu_keep_running() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert (
        classify_liveness(
            True, 0.0, 30.0, thresholds, live_descendants=None, tree_age_s=None
        )
        == "running"
    )


def test_unknown_tree_with_idle_cpu_keep_running() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert (
        classify_liveness(
            True,
            0.0,
            30.0,
            thresholds,
            live_descendants=0,
            tree_age_s=None,
            tree_probe=TREE_PROBE_UNAVAILABLE,
        )
        == "running"
    )


def test_skipped_tree_probe_is_unknown_not_a_negative() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert (
        classify_liveness(
            True,
            0.0,
            19.9,
            thresholds,
            live_descendants=0,
            tree_probe=TREE_PROBE_SKIPPED,
            indeterminate_timeout_s=20.0,
        )
        == "running"
    )
    assert (
        classify_liveness(
            True,
            0.0,
            20.0,
            thresholds,
            live_descendants=0,
            tree_probe=TREE_PROBE_SKIPPED,
            indeterminate_timeout_s=20.0,
        )
        == LIVENESS_INDETERMINATE_STATE
    )


def test_unknown_probes_give_up_as_indeterminate_not_wedged() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert (
        classify_liveness(
            True,
            0.0,
            19.9,
            thresholds,
            live_descendants=None,
            tree_probe=TREE_PROBE_UNAVAILABLE,
            indeterminate_timeout_s=20.0,
        )
        == "running"
    )
    assert (
        classify_liveness(
            True,
            0.0,
            20.0,
            thresholds,
            live_descendants=None,
            tree_probe=TREE_PROBE_UNAVAILABLE,
            indeterminate_timeout_s=20.0,
        )
        == LIVENESS_INDETERMINATE_STATE
    )
    assert (
        classify_liveness(
            True,
            0.0,
            INDETERMINATE_LIVENESS_FLOOR_S,
            thresholds,
            live_descendants=None,
        )
        == LIVENESS_INDETERMINATE_STATE
    )


def test_positive_probes_remain_live_past_indeterminate_outer_bound() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    for positive in (
        {"pgroup_cpu": 5.0, "live_descendants": 0, "tree_age_s": 30.0},
        {"pgroup_cpu": 0.0, "live_descendants": 1, "tree_age_s": 30.0},
        {"pgroup_cpu": 0.0, "live_descendants": 0, "tree_age_s": 1.0},
    ):
        assert (
            classify_liveness(
                True,
                positive["pgroup_cpu"],
                19.9,
                thresholds,
                live_descendants=positive["live_descendants"],
                tree_age_s=positive["tree_age_s"],
                tree_probe=TREE_PROBE_MEASURED,
                indeterminate_timeout_s=20.0,
            )
            == "running_quiet"
        )
        assert (
            classify_liveness(
                True,
                positive["pgroup_cpu"],
                20.0,
                thresholds,
                live_descendants=positive["live_descendants"],
                tree_age_s=positive["tree_age_s"],
                tree_probe=TREE_PROBE_MEASURED,
                indeterminate_timeout_s=20.0,
            )
            == "running_quiet"
        )


def test_empty_measured_tree_is_stale_not_unknown() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert (
        classify_liveness(
            True,
            0.0,
            30.0,
            thresholds,
            live_descendants=0,
            tree_age_s=None,
            tree_probe=TREE_PROBE_MEASURED,
        )
        == "wedged"
    )


def test_indeterminate_timeout_floor_covers_b238_worker() -> None:
    assert resolve_indeterminate_timeout_s(300.0) == INDETERMINATE_LIVENESS_FLOOR_S
    assert resolve_indeterminate_timeout_s(900.0) == INDETERMINATE_LIVENESS_FLOOR_S
    assert resolve_indeterminate_timeout_s(3600.0) == INDETERMINATE_LIVENESS_FLOOR_S
    assert resolve_indeterminate_timeout_s(36000.0) == 36000.0
    assert resolve_indeterminate_timeout_s(10.0, override=2.0) == 2.0
    assert INDETERMINATE_LIVENESS_FLOOR_S >= 55 * 60 + 30 * 60


def test_none_cpu_idle_keeps_running() -> None:
    # CPU sample unavailable (ps failed) + idle-expired does not prove idle.
    # Keep waiting instead of false-killing a healthy quiet worker.
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)
    assert classify_liveness(True, None, 100.0, thresholds) == "running"


def test_cpu_confirmed_idle_requires_measured_cpu() -> None:
    assert cpu_confirmed_idle(None, 0.1) is False
    assert cpu_confirmed_idle(0.0, 0.1) is True
    assert cpu_confirmed_idle(0.1, 0.1) is True
    assert cpu_confirmed_idle(0.2, 0.1) is False


def test_starved_zero_cpu_extends_idle_once_then_wedges() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)

    assert classify_liveness(
        True,
        0.0,
        10.1,
        thresholds,
        low_power_relax=True,
        low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "running"
    assert classify_liveness(
        True,
        0.0,
        29.9,
        thresholds,
        low_power_relax=True,
        low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "running"
    assert classify_liveness(
        True,
        0.0,
        30.0,
        thresholds,
        low_power_relax=True,
        low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "wedged"


def test_starved_long_idle_wedges_at_absolute_cap_not_multiplied() -> None:
    # P1b (absolute hard wall): under PERSISTENT starvation the relax must add at
    # most LOW_POWER_RELAX_CAP_S of grace, NOT multiply a long goal-mode idle.
    # A 36000s (10h) idle must NOT become ~30h (idle*3); it must wedge at
    # idle + cap. With the 600s cap: still running just under the cap, wedged at it.
    from goalflight_liveness import LOW_POWER_RELAX_CAP_S

    thresholds = LivenessThresholds(idle_timeout_s=36000.0, cpu_epsilon_pct=0.1)
    cap = LOW_POWER_RELAX_CAP_S
    # just inside the absolute wall -> still patient
    assert classify_liveness(
        True, 0.0, 36000.0 + cap - 1.0, thresholds,
        low_power_relax=True, low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "running"
    # at the absolute wall -> wedged (NOT extended to idle*3 = 108000s)
    assert classify_liveness(
        True, 0.0, 36000.0 + cap, thresholds,
        low_power_relax=True, low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "wedged"
    # well before idle*3 but past idle+cap -> wedged (proves no 30h hang)
    assert classify_liveness(
        True, 0.0, 50000.0, thresholds,
        low_power_relax=True, low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "wedged"


def test_starved_short_idle_still_gets_factor_benefit() -> None:
    # The cap must not hurt the short-idle one-shot case: a 300s idle relaxed by
    # factor 3 (900s) is well under idle+cap (900s), so the factor still applies.
    thresholds = LivenessThresholds(idle_timeout_s=300.0, cpu_epsilon_pct=0.1)
    assert classify_liveness(
        True, 0.0, 850.0, thresholds,
        low_power_relax=True, low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "running"
    assert classify_liveness(
        True, 0.0, 900.0, thresholds,
        low_power_relax=True, low_power_relax_factor=3.0,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "wedged"


def test_not_starved_zero_cpu_still_wedges_at_idle_timeout() -> None:
    thresholds = LivenessThresholds(idle_timeout_s=10.0, cpu_epsilon_pct=0.1)

    assert classify_liveness(
        True,
        0.0,
        10.0,
        thresholds,
        low_power_relax=False,
        live_descendants=0,
        tree_probe=TREE_PROBE_MEASURED,
    ) == "wedged"


def test_system_starved_darwin_low_power_low_idle(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "resolve_state_dir",
        lambda: tmp_path,
    )
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)

    def fake_check_output(argv, **_kwargs):
        if argv == ["pmset", "-g"]:
            return "System-wide power settings:\n lowpowermode 1\n"
        if argv == ["iostat", "-c", "2"]:
            return (
                "          disk0           cpu     load average\n"
                "    KB/t  tps  MB/s     us    sy    id    1m    5m   15m\n"
                "    0.00    0  0.00   82.0   3.0  15.0  4.90  4.10  3.80\n"
            )
        raise AssertionError(argv)

    assert _system_starved_uncached(platform_name="darwin", check_output=fake_check_output) is True


def test_darwin_low_power_mode_cache_hits_process_and_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "resolve_state_dir",
        lambda: tmp_path,
    )
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)
    calls: list[list[str]] = []

    def fake_check_output(argv, **_kwargs):
        calls.append(argv)
        return "System-wide power settings:\n lowpowermode 1\n"

    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is True
    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is True
    assert calls == [["pmset", "-g"]]

    # A second process has no in-memory value, but reuses the shared state-dir cache.
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)
    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is True
    assert calls == [["pmset", "-g"]]


def test_darwin_low_power_file_cache_preserves_remaining_ttl(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "resolve_state_dir",
        lambda: tmp_path,
    )
    wall_now = [1_800_000_000.0]
    monotonic_now = [200.0]
    monkeypatch.setattr(
        goalflight_liveness,
        "time",
        SimpleNamespace(
            time=lambda: wall_now[0],
            monotonic=lambda: monotonic_now[0],
        ),
    )
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)
    (tmp_path / "liveness-low-power.json").write_text(
        json.dumps({"captured_at": wall_now[0] - 55.0, "enabled": True}),
        encoding="utf-8",
    )
    calls: list[list[str]] = []

    def fake_check_output(argv, **_kwargs):
        calls.append(argv)
        return "System-wide power settings:\n lowpowermode 0\n"

    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is True
    monotonic_now[0] += 4.0
    wall_now[0] += 4.0
    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is True
    assert calls == []

    monotonic_now[0] += 2.0
    wall_now[0] += 2.0
    assert goalflight_liveness._darwin_low_power_mode_enabled(fake_check_output) is False
    assert calls == [["pmset", "-g"]]


def test_system_starved_failed_read_is_unknown_and_not_cached() -> None:
    original = goalflight_liveness._system_starved_uncached
    goalflight_liveness._SYSTEM_STARVED_CACHE = None
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        sys_root = root / "sys"
        governor = (
            sys_root
            / "devices/system/cpu/cpu0/cpufreq/scaling_governor"
        )
        # Darwin glob omits dangling symlinks, so a missing target never
        # reaches read_text and the probe collapses to "not starved". A
        # directory at the governor path is returned by glob and read_text
        # raises IsADirectoryError (OSError) — the unknown path this pins.
        governor.mkdir(parents=True)
        proc_stat = root / "proc-stat"
        first = "cpu 100 0 100 800 0 0 0 0\n"
        second = "cpu 200 0 200 800 0 0 0 0\n"
        proc_stat.write_text(first, encoding="utf-8")
        calls = {"count": 0}

        def probe():
            calls["count"] += 1

            def advance(_seconds: float) -> None:
                proc_stat.write_text(second, encoding="utf-8")

            return _system_starved_uncached(
                platform_name="linux",
                sys_root=sys_root,
                proc_stat=proc_stat,
                sleep=advance,
            )

        try:
            goalflight_liveness._system_starved_uncached = probe
            assert system_starved(now=lambda: 1.0) is None
            assert goalflight_liveness._SYSTEM_STARVED_CACHE is None
            governor.rmdir()
            governor.write_text("powersave\n", encoding="utf-8")
            proc_stat.write_text(first, encoding="utf-8")
            assert system_starved(now=lambda: 1.1) is True
            assert calls["count"] == 2, calls
        finally:
            goalflight_liveness._system_starved_uncached = original
            goalflight_liveness._SYSTEM_STARVED_CACHE = None


def test_system_starved_darwin_missing_lowpowermode_is_unknown(
    tmp_path, monkeypatch,
) -> None:
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "resolve_state_dir",
        lambda: tmp_path,
    )
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)

    def fake_check_output(argv, **_kwargs):
        if argv == ["pmset", "-g"]:
            return "System-wide power settings:\n sleep 0\n"
        raise AssertionError(f"iostat must not run when low-power is unknown: {argv}")

    assert _system_starved_uncached(
        platform_name="darwin", check_output=fake_check_output
    ) is None


def test_system_starved_darwin_low_power_off_is_not_starved(
    tmp_path, monkeypatch,
) -> None:
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "resolve_state_dir",
        lambda: tmp_path,
    )
    monkeypatch.setattr(goalflight_liveness, "_DARWIN_LOW_POWER_CACHE", None)

    def fake_check_output(argv, **_kwargs):
        if argv == ["pmset", "-g"]:
            return "System-wide power settings:\n lowpowermode 0\n"
        raise AssertionError(f"iostat must not run when low-power is off: {argv}")

    assert _system_starved_uncached(
        platform_name="darwin", check_output=fake_check_output
    ) is False


def test_heartbeat_dead_sample_decision_table() -> None:
    cases = [
        ("busy", 8.0, 5, 5, 0, 2, False, 0, False),
        ("idle", 0.0, 5, 5, 0, 2, True, 3, True),
        ("first-token-grace", 0.0, 0, 0, 0, 2, True, 3, False),
        ("outstanding-tool", 0.0, 5, 5, 1, 2, False, 0, False),
        ("none-cpu", None, 5, 5, 0, 2, False, 0, False),
        ("new-progress", 0.0, 6, 5, 0, 2, False, 0, False),
    ]
    for name, cpu, progress_seen, previous_progress_seen, outstanding, previous_dead, dead, streak, wedged in cases:
        decision = heartbeat_wedge_decision(
            pid_alive=True,
            pgroup_cpu=cpu,
            wedge_progress_seen=progress_seen,
            previous_wedge_progress_seen=previous_progress_seen,
            outstanding_count=outstanding,
            cpu_epsilon_pct=0.1,
            previous_dead_samples=previous_dead,
            wedge_samples=3,
        )
        assert decision.dead_sample is dead, name
        assert decision.dead_samples == streak, name
        assert decision.wedged is wedged, name


def test_heartbeat_first_token_grace_requires_progress_before_wedge() -> None:
    dead_samples = 0
    previous_progress_seen = 0
    decision = None

    for _ in range(4):
        decision = heartbeat_wedge_decision(
            pid_alive=True,
            pgroup_cpu=0.0,
            wedge_progress_seen=0,
            previous_wedge_progress_seen=previous_progress_seen,
            outstanding_count=0,
            cpu_epsilon_pct=0.1,
            previous_dead_samples=dead_samples,
            wedge_samples=3,
        )
        dead_samples = decision.dead_samples
        previous_progress_seen = 0

    assert decision is not None
    assert decision.dead_sample is True
    assert decision.dead_samples == 4
    assert decision.wedged is False


def test_heartbeat_wedges_after_first_progress_and_resets_on_new_progress() -> None:
    dead_samples = 0
    previous_progress_seen = 1
    decision = None

    for _ in range(3):
        decision = heartbeat_wedge_decision(
            pid_alive=True,
            pgroup_cpu=0.0,
            wedge_progress_seen=1,
            previous_wedge_progress_seen=previous_progress_seen,
            outstanding_count=0,
            cpu_epsilon_pct=0.1,
            previous_dead_samples=dead_samples,
            wedge_samples=3,
        )
        dead_samples = decision.dead_samples
        previous_progress_seen = 1

    assert decision is not None
    assert decision.wedged is True

    decision = heartbeat_wedge_decision(
        pid_alive=True,
        pgroup_cpu=0.0,
        wedge_progress_seen=2,
        previous_wedge_progress_seen=1,
        outstanding_count=0,
        cpu_epsilon_pct=0.1,
        previous_dead_samples=dead_samples,
        wedge_samples=3,
    )
    assert decision.dead_sample is False
    assert decision.dead_samples == 0
    assert decision.wedged is False


def test_turn_completion_count_marks_each_turn_boundary() -> None:
    activity = AcpLivenessActivity()
    activity.begin_turn(10.0)
    in_flight = activity.snapshot(11.0)
    assert in_flight["turn_in_flight"] is True
    assert in_flight["turn_completed_count"] == 0

    activity.finish_turn("end_turn", 12.0)
    first_done = activity.snapshot(15.0)
    assert first_done["turn_in_flight"] is False
    assert first_done["turn_completed_count"] == 1
    assert first_done["turn_completed_for_s"] == 3.0

    activity.begin_turn(20.0)
    activity.finish_turn("end_turn", 21.0)
    second_done = activity.snapshot(21.5)
    assert second_done["turn_completed_count"] == 2


def test_progress_stall_ignores_raw_event_recency() -> None:
    activity = AcpLivenessActivity()
    activity.reset_progress_clock(0.0)
    activity.note_message(_update("_x.ai/vendor_progress"), 299.0)

    snapshot = activity.snapshot(301.0)

    assert snapshot["quiet_for_s"] == 2.0
    assert snapshot["progress_quiet_for_s"] == 301.0
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=snapshot["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=snapshot["outstanding_count"],
    ) is True


def test_progress_stall_resets_on_standard_progress() -> None:
    activity = AcpLivenessActivity()
    activity.reset_progress_clock(0.0)
    activity.note_message(_update("agent_message_chunk"), 250.0)

    snapshot = activity.snapshot(300.0)

    assert snapshot["progress_quiet_for_s"] == 50.0
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=snapshot["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=snapshot["outstanding_count"],
    ) is False


def test_progress_stall_allows_cursor_like_slow_first_token() -> None:
    activity = AcpLivenessActivity()
    activity.reset_progress_clock(0.0)

    before_first_token = activity.snapshot(90.0)
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=before_first_token["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=before_first_token["outstanding_count"],
    ) is False

    activity.note_message(_update("agent_message_chunk"), 90.0)
    after_first_token = activity.snapshot(120.0)
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=after_first_token["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=after_first_token["outstanding_count"],
    ) is False


def test_active_monotonic_is_monotonic_float() -> None:
    start = active_monotonic()
    end = active_monotonic()

    assert isinstance(start, float)
    assert isinstance(end, float)
    assert end >= start


def test_simulated_sleep_excluded_from_liveness_budgets() -> None:
    active_now = {"value": 100.0}
    original_clock = acp_client.active_monotonic
    acp_client.active_monotonic = lambda: active_now["value"]
    try:
        activity = AcpLivenessActivity(last_event_mono=100.0, last_progress_mono=100.0)
        activity.note_message(_tool_update(), None)

        wall_elapsed_s = 1808.0
        active_now["value"] = 110.0
        snapshot = activity.snapshot()
        timed_out_tool = activity.timed_out(active_now["value"], max_tool_s=1800.0)
    finally:
        acp_client.active_monotonic = original_clock

    assert wall_elapsed_s > 1800.0
    assert snapshot["quiet_for_s"] == 10.0
    assert snapshot["progress_quiet_for_s"] == 10.0
    assert timed_out_tool is None
    assert classify_liveness(
        pid_alive=True,
        pgroup_cpu=None,
        seconds_since_event=snapshot["quiet_for_s"],
        thresholds=LivenessThresholds(idle_timeout_s=300.0, cpu_epsilon_pct=0.1),
    ) == "running"
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=snapshot["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=snapshot["outstanding_count"],
    ) is False


def test_freeze_guard_skips_terminal_eval_then_resumes() -> None:
    prev_wall = 0.0
    prev_active = 0.0
    wall_now = 1808.0
    active_now = 8.0
    total_paused_s = 0.0
    terminal_evals = 0
    status_notes: list[str] = []

    activity = AcpLivenessActivity(last_event_mono=0.0, last_progress_mono=0.0)
    activity.note_message(_tool_update(), 0.0)

    freeze_s = system_sleep_pause_s(
        prev_wall=prev_wall,
        prev_active=prev_active,
        wall_now=wall_now,
        active_now=active_now,
        heartbeat_interval_s=0.1,
    )
    if freeze_s > 0:
        total_paused_s += freeze_s
        status_notes.append(system_sleep_pause_note(freeze_s, total_paused_s))
    else:
        terminal_evals += 1
        activity.timed_out(active_now, max_tool_s=1800.0)

    assert terminal_evals == 0
    assert status_notes == ["paused 1800s (system sleep/suspend); total_paused 1800s"]

    prev_wall, prev_active = wall_now, active_now
    wall_now = 1808.2
    active_now = 8.2
    freeze_s = system_sleep_pause_s(
        prev_wall=prev_wall,
        prev_active=prev_active,
        wall_now=wall_now,
        active_now=active_now,
        heartbeat_interval_s=0.1,
    )
    if freeze_s > 0:
        status_notes.append(system_sleep_pause_note(freeze_s, total_paused_s + freeze_s))
    else:
        terminal_evals += 1
        timed_out_tool = activity.timed_out(active_now, max_tool_s=1800.0)
        progress_stalled = progress_stall_decision(
            pid_alive=True,
            progress_quiet_s=activity.snapshot(active_now)["progress_quiet_for_s"],
            progress_stall_s=300.0,
            outstanding_count=activity.outstanding_count(active_now),
        )

    assert terminal_evals == 1
    assert timed_out_tool is None
    assert progress_stalled is False


def test_long_sleep_pause_preserves_silence_budget_math_and_steer_deadline() -> None:
    prev_wall = 1000.0
    prev_active = 500.0
    active_after_sleep = 507.0
    wall_after_sleep = prev_wall + (6 * 3600) + (active_after_sleep - prev_active)

    freeze_s = system_sleep_pause_s(
        prev_wall=prev_wall,
        prev_active=prev_active,
        wall_now=wall_after_sleep,
        active_now=active_after_sleep,
        heartbeat_interval_s=0.1,
    )
    assert freeze_s == 6 * 3600

    activity = AcpLivenessActivity(last_event_mono=prev_active, last_progress_mono=prev_active)
    activity.begin_turn(prev_active)
    activity.note_message(_update("agent_message_chunk"), prev_active)
    snapshot = activity.snapshot(active_after_sleep)

    assert snapshot["quiet_for_s"] == 7.0
    assert snapshot["progress_quiet_for_s"] == 7.0
    assert snapshot["turn_silent_for_s"] == 7.0
    assert classify_liveness(
        pid_alive=True,
        pgroup_cpu=None,
        seconds_since_event=snapshot["quiet_for_s"],
        thresholds=LivenessThresholds(idle_timeout_s=300.0, cpu_epsilon_pct=0.1),
    ) == "running"
    assert progress_stall_decision(
        pid_alive=True,
        progress_quiet_s=snapshot["progress_quiet_for_s"],
        progress_stall_s=300.0,
        outstanding_count=snapshot["outstanding_count"],
    ) is False
    assert snapshot["quiet_for_s"] < 300.0  # max_quiet_s budget uses active time
    assert snapshot["turn_silent_for_s"] < 1200.0  # remote_turn_silence_s uses active time
    awaiting_next_prompt_deadline_mono = prev_active + 10.0
    assert awaiting_next_prompt_deadline_mono - active_after_sleep == 3.0


def test_sleep_pause_extends_active_capacity_lease_expiry() -> None:
    old_state_dir = os.environ.get("GOALFLIGHT_STATE_DIR")
    try:
        with tempfile.TemporaryDirectory() as td:
            os.environ["GOALFLIGHT_STATE_DIR"] = td
            lease_id = "sleep-lease"
            base = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
            expires_at = base + dt.timedelta(seconds=3600)
            goalflight_capacity.save_state({
                "schema": goalflight_capacity.SCHEMA,
                "machine_id": "test-machine",
                "leases": {
                    lease_id: {
                        "lease_id": lease_id,
                        "state": "active",
                        "expires_at": goalflight_capacity.iso(expires_at),
                    },
                },
                "cooldowns": {},
            })

            assert goalflight_capacity.extend_active_lease_expiry(lease_id, 6 * 3600) is True
            lease = goalflight_capacity.load_state()["leases"][lease_id]
            assert goalflight_capacity.parse_iso(lease["expires_at"]) == expires_at + dt.timedelta(seconds=6 * 3600)
            assert lease["sleep_pause_extended_s"] == 6 * 3600
    finally:
        if old_state_dir is None:
            os.environ.pop("GOALFLIGHT_STATE_DIR", None)
        else:
            os.environ["GOALFLIGHT_STATE_DIR"] = old_state_dir


def _scripted_sampler(values):
    """Async CPU sampler yielding a fixed sequence; repeats the last value once
    exhausted so tests need not match cpu_liveness_keep_waiting's attempt count."""
    seq = list(values)
    state = {"i": 0}

    async def sampler():
        i = state["i"]
        state["i"] = i + 1
        return seq[i] if i < len(seq) else seq[-1]

    return sampler


async def _noop_sleep(_seconds: float) -> None:
    return None


def _keep_waiting(values, epsilon=0.1, attempts=3):
    return asyncio.run(
        cpu_liveness_keep_waiting(
            _scripted_sampler(values),
            epsilon,
            attempts=attempts,
            resample_s=0.0,
            sleep=_noop_sleep,
        )
    )


def test_cpu_keep_waiting_busy_first_sample_keeps_waiting() -> None:
    keep, cpu = _keep_waiting([5.0])
    assert keep is True and cpu == 5.0, (keep, cpu)


def test_cpu_keep_waiting_all_idle_is_wedged() -> None:
    keep, cpu = _keep_waiting([0.0, 0.0, 0.0])
    assert keep is False and cpu == 0.0, (keep, cpu)


def test_cpu_keep_waiting_transient_none_then_busy_keeps_waiting() -> None:
    # First `ps` sample fails (None) but the worker is actually busy — the grace
    # re-samples and finds CPU, so we keep waiting (no false-positive cancel).
    keep, cpu = _keep_waiting([None, 7.5])
    assert keep is True and cpu == 7.5, (keep, cpu)


def test_cpu_keep_waiting_all_none_is_unknown() -> None:
    # Three unavailable samples are still no CPU verdict; they are not zero.
    keep, cpu = _keep_waiting([None, None, None])
    assert keep is None and cpu is None, (keep, cpu)


def test_cpu_keep_waiting_uses_native_counter_when_ps_is_unavailable() -> None:
    with tempfile.TemporaryDirectory() as td:
        bindir = Path(td)
        ps = bindir / "ps"
        ps.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        ps.chmod(0o755)
        previous_path = os.environ.get("PATH")
        previous_override = os.environ.pop(
            "GOALFLIGHT_TEST_PGROUP_CPU_PCT", None
        )
        os.environ["PATH"] = str(bindir)
        goalflight_liveness._cpu_samples.clear()
        try:
            async def sampler():
                return await asyncio.to_thread(pgroup_cpu_pct, os.getpid())

            keep, cpu = asyncio.run(
                cpu_liveness_keep_waiting(
                    sampler,
                    0.1,
                    attempts=3,
                    resample_s=0.0,
                    sleep=_noop_sleep,
                )
            )
            if sys.platform.startswith("linux") or sys.platform == "darwin":
                assert keep is False and cpu is not None, (keep, cpu)
            else:
                assert keep is None and cpu is None, (keep, cpu)

            gate = IdleLivenessGate(0.1, hard_wall_s=100.0, now=lambda: 0.0)
            keep, cpu = asyncio.run(gate.keep_waiting(sampler))
            if sys.platform.startswith("linux") or sys.platform == "darwin":
                assert keep is False and cpu is not None, (keep, cpu)
            else:
                assert keep is True and cpu is None, (keep, cpu)
        finally:
            if previous_path is None:
                os.environ.pop("PATH", None)
            else:
                os.environ["PATH"] = previous_path
            if previous_override is not None:
                os.environ["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = previous_override
            goalflight_liveness._cpu_samples.clear()


def test_idle_gate_busy_keeps_waiting() -> None:
    gate = IdleLivenessGate(0.1, hard_wall_s=100.0, now=lambda: 0.0)
    keep, cpu = asyncio.run(gate.keep_waiting(_scripted_sampler([5.0])))
    assert keep is True and cpu == 5.0, (keep, cpu)


def test_idle_gate_idle_is_wedged() -> None:
    gate = IdleLivenessGate(0.1, hard_wall_s=100.0, now=lambda: 0.0)
    keep, cpu = asyncio.run(gate.keep_waiting(_scripted_sampler([0.0])))
    assert keep is False and cpu == 0.0, (keep, cpu)


def test_idle_gate_unknown_cpu_keeps_waiting() -> None:
    gate = IdleLivenessGate(0.1, hard_wall_s=100.0, now=lambda: 0.0)
    keep, cpu = asyncio.run(
        gate.keep_waiting(_scripted_sampler([None, None, None]))
    )
    assert keep is True and cpu is None, (keep, cpu)


def test_idle_gate_hard_wall_fires_after_sustained_quiet() -> None:
    clock = {"t": 0.0}
    gate = IdleLivenessGate(0.1, hard_wall_s=10.0, now=lambda: clock["t"])
    keep, _ = asyncio.run(gate.keep_waiting(_scripted_sampler([5.0])))  # wall starts at t=0
    assert keep is True
    clock["t"] = 11.0  # busy but past the wall → give up so a spinner can't hang
    keep, _ = asyncio.run(gate.keep_waiting(_scripted_sampler([5.0])))
    assert keep is False, "hard wall should fire after sustained running_quiet"
    assert gate.hard_wall_expired is True


def test_idle_gate_hard_wall_also_bounds_idle_or_unknown_cpu() -> None:
    idle_clock = {"t": 0.0}
    idle_gate = IdleLivenessGate(
        0.1, hard_wall_s=10.0, now=lambda: idle_clock["t"]
    )
    keep, _ = asyncio.run(idle_gate.keep_waiting(_scripted_sampler([0.0])))
    assert keep is False
    assert idle_gate.hard_wall_expired is False

    unknown_clock = {"t": 0.0}
    unknown_gate = IdleLivenessGate(
        0.1, hard_wall_s=10.0, now=lambda: unknown_clock["t"]
    )
    keep, _ = asyncio.run(
        unknown_gate.keep_waiting(_scripted_sampler([None, None, None]))
    )
    assert keep is True
    assert unknown_gate.hard_wall_expired is False
    unknown_clock["t"] = 10.0
    keep, _ = asyncio.run(
        unknown_gate.keep_waiting(_scripted_sampler([None, None, None]))
    )
    assert keep is False
    assert unknown_gate.hard_wall_expired is True


def test_idle_gate_event_resets_hard_wall() -> None:
    clock = {"t": 0.0}
    gate = IdleLivenessGate(0.1, hard_wall_s=10.0, now=lambda: clock["t"])
    keep, _ = asyncio.run(gate.keep_waiting(_scripted_sampler([5.0])))  # wall starts at t=0
    assert keep is True
    clock["t"] = 9.0
    gate.note_event()  # real progress → reset the wall
    clock["t"] = 11.0  # 11s since start but only 2s since the reset
    keep, _ = asyncio.run(gate.keep_waiting(_scripted_sampler([5.0])))
    assert keep is True, "a real event must reset the running_quiet hard wall"


@skipif(os.name == "nt", reason="POSIX process-group CPU sampler")
def test_cpu_keep_waiting_real_busy_subprocess_keeps_waiting() -> None:
    # End-to-end: REAL pgroup_cpu_pct sampling of a REAL CPU-spinning subprocess
    # → cpu_liveness_keep_waiting returns keep=True. Exercises the runner's
    # actual decision path (real ps, real process group), not a fake sampler.
    worker = subprocess.Popen(
        [sys.executable, "-c", "import time\nend=time.time()+5\nx=0\nwhile time.time()<end:\n    x+=1\n"],
        start_new_session=True,  # worker is its own pgroup leader (mirrors the runner)
    )
    try:
        async def sampler():
            return await asyncio.to_thread(pgroup_cpu_pct, worker.pid)

        first_cpu = pgroup_cpu_pct(worker.pid)
        if first_cpu is None:
            print("SKIP: process-group CPU sampler unavailable")
            return
        keep, cpu = asyncio.run(cpu_liveness_keep_waiting(sampler, 0.1))
        assert keep is True, f"real CPU-busy worker should keep waiting (cpu={cpu})"
        assert cpu is not None and cpu > 0.1, cpu
    finally:
        worker.terminate()
        try:
            worker.wait(timeout=2)
        except subprocess.TimeoutExpired:
            worker.kill()


def test_ps_cputime_field_parses_every_shape_ps_emits() -> None:
    # ps omits leading zero groups, so all four of these occur on one machine.
    assert parse_ps_cputime("0:00.06") == 0.06
    assert parse_ps_cputime("315:47.25") == 315 * 60 + 47.25
    assert parse_ps_cputime("1:02:03") == 3600 + 120 + 3
    assert parse_ps_cputime("2-03:04:05") == 2 * 86400 + 3 * 3600 + 4 * 60 + 5


def test_ps_output_parser_maps_pids_of_the_matching_group_only() -> None:
    ps_output = """\
    501   501   0:00.00
   1200  1200   0:10.00
   1200  1201   0:02.50
   1300  1300   0:07.00
"""
    assert parse_ps_pgroup_cputime(ps_output, 1200) == {1200: 10.0, 1201: 2.5}


def test_cpu_delta_reads_one_saturated_core_as_100_percent() -> None:
    # 1 cpu-second burned across a 1 second window = 100% of one core; two such
    # processes = 200%, matching the convention callers already expect.
    assert cpu_pct_from_cputime_delta({7: 4.0}, {7: 5.0}, 1.0) == 100.0
    assert cpu_pct_from_cputime_delta({7: 4.0, 8: 1.0}, {7: 5.0, 8: 2.0}, 1.0) == 200.0
    assert cpu_pct_from_cputime_delta({7: 4.0}, {7: 4.0}, 1.0) == 0.0


def test_cpu_delta_ignores_a_child_that_exited_instead_of_going_negative() -> None:
    """A finished bash tool call must not read as negative CPU.

    Summing the group and differencing the sums -- the obvious implementation --
    loses the exited child's cpu-time from the second sample and produces a
    negative rate, which then reads as 'idle' to cpu_confirmed_idle. Pairing per
    pid is what prevents it, so this pins the pairing, not just the sign.
    """
    before = {100: 10.0, 101: 30.0}   # 101 is a child mid-run
    after = {100: 10.5}               # ...which exited during the window
    assert cpu_pct_from_cputime_delta(before, after, 1.0) == 50.0


def test_cpu_delta_counts_a_child_born_inside_the_window() -> None:
    # A pid absent from the first sample was born during the window, so ALL of
    # its cpu-time was burned inside the window and counts in full.
    assert cpu_pct_from_cputime_delta({100: 10.0}, {100: 10.0, 102: 2.0}, 2.0) == 100.0


def test_cpu_delta_is_zero_for_a_nonpositive_window() -> None:
    assert cpu_pct_from_cputime_delta({1: 0.0}, {1: 5.0}, 0.0) == 0.0


@skipif(os.name == "nt", reason="POSIX process-group CPU sampler")
def test_pgroup_cpu_pct_measures_now_not_a_decaying_average() -> None:
    """Pins the PRODUCTION sampler, not just its helpers.

    The pure delta/parser tests above all pass against a `pgroup_cpu_pct` that
    has been reverted to reading ps's ``%cpu`` column -- two independent
    reviewers flagged that, and they were right: nothing wired the fix to the
    function.

    The discriminating measurement is a process that STOPS. Darwin's ``%cpu``
    is a decaying average over roughly a minute, so it still reads near its
    peak seconds after the CPU goes quiet (measured on this fleet: ps 95.4% vs
    a true 25.0%). A cpu-time delta reads ~0 immediately, because a process
    burning nothing accrues no ticks.

    Both directions are asserted, so a sampler that simply always returned 0.0
    would fail the busy half rather than passing this vacuously.
    """
    with tempfile.TemporaryDirectory() as td:
        flag = Path(td) / "spin-finished"
        worker = subprocess.Popen(
            [
                sys.executable,
                "-c",
                # Spin long enough for a decaying %cpu average to actually
                # build up. A short burst decays away before we can measure it,
                # which makes the whole comparison vacuous.
                "import pathlib, sys, time\n"
                "end = time.time() + 3.0\n"
                "x = 0\n"
                "while time.time() < end:\n"
                "    x += 1\n"
                "pathlib.Path(sys.argv[1]).write_text('done')\n"
                "time.sleep(60)\n",
                str(flag),
            ],
            start_new_session=True,  # own pgroup leader, mirrors the runner
        )
        try:
            busy = pgroup_cpu_pct(worker.pid)
            if busy is None:
                print("SKIP: process-group CPU sampler unavailable")
                return
            # Scale-free on purpose. An absolute floor assumes the spinner WINS a
            # core; under a loaded box (this suite runs at load 20+) it may get a
            # fraction, and the test fails for a reason unrelated to what it
            # checks. What is being tested is a REVERSAL: the delta method reads
            # high-then-zero, while ps %cpu reads low-then-high (no decay has
            # accumulated at process start, and it lingers after the spin). Both
            # readings scale down together under contention, so their ORDER is
            # the load-independent signal.
            assert busy > 0.0, f"a flat-out spinner must burn measurable CPU, got {busy}"

            # Wait on the observable transition, never on a fixed sleep: the
            # child tells us when it stopped burning.
            deadline = time.time() + 30
            while not flag.exists() and time.time() < deadline:
                time.sleep(0.05)
            assert flag.exists(), "spinner never signalled that it finished"

            # Rebaseline: the cached sample was taken DURING the spin, so a
            # reading now would correctly average the spin into its window.
            # Discard one call to move the baseline to the present, then let a
            # window elapse that lies entirely after the CPU went quiet.
            pgroup_cpu_pct(worker.pid)
            # Not a timeout being waited out -- this establishes the
            # measurement window. It is load-independent: a sleeping process
            # accrues no cpu-time no matter how busy the machine is.
            time.sleep(_CPU_SAMPLE_WARM_MIN_S * 3)
            settled = pgroup_cpu_pct(worker.pid)
            assert settled is not None
            # Near-exactly zero, not merely "low": a sleeping process accrues
            # no cpu-time at all, so the delta is 0.0 by construction. That is
            # the sharp edge against a decaying average, which still carries
            # the spin it just finished.
            # Absolute here IS load-independent: a sleeping process accrues no
            # cpu-time no matter how busy the machine is.
            assert settled < 2.0, (
                f"a process that stopped burning must read idle, got {settled}. "
                "A decaying ps %cpu average would still carry the finished spin."
            )
            assert busy > settled, (
                f"busy ({busy}) must exceed settled ({settled}); ps %cpu inverts "
                "this, reading low at spin-up and high after the spin ends."
            )
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker.kill()


def test_pgroup_cpu_pct_returns_float_or_none() -> None:
    sample = pgroup_cpu_pct(1)
    assert sample is None or isinstance(sample, float), sample


def test_darwin_all_proc_rusage_failures_are_unknown(monkeypatch) -> None:
    class FailingRusage:
        argtypes = None
        restype = None

        def __call__(self, _pid, _flavor, _usage):
            return 1

    monkeypatch.setattr(goalflight_liveness.sys, "platform", "darwin")
    monkeypatch.setattr(
        goalflight_liveness.goalflight_compat,
        "darwin_process_snapshot",
        lambda: [{"pid": 123, "pgid": 123}],
    )
    monkeypatch.setattr(
        goalflight_liveness.ctypes,
        "CDLL",
        lambda _path: SimpleNamespace(proc_pid_rusage=FailingRusage()),
    )
    assert goalflight_liveness._darwin_pgroup_cputime_snapshot(123) is None


def test_linux_all_proc_stat_failures_are_unknown(monkeypatch) -> None:
    class DeniedEntry:
        name = "123"
        path = "/proc/123"

    class DeniedScan:
        def __iter__(self):
            return iter((DeniedEntry(),))

        def close(self):
            return None

    class DeniedPath:
        def __init__(self, *_parts):
            pass

        def read_text(self, **_kwargs):
            raise PermissionError("proc denied")

    monkeypatch.setattr(goalflight_liveness.os, "scandir", lambda _path: DeniedScan())
    monkeypatch.setattr(goalflight_liveness, "Path", DeniedPath)
    assert goalflight_liveness._linux_pgroup_cputime_snapshot(123) is None


def test_darwin_all_process_rows_denied_are_unknown(monkeypatch) -> None:
    import ctypes

    class ProcFn:
        argtypes = None
        restype = None

        def __init__(self, impl):
            self.impl = impl

        def __call__(self, *args):
            return self.impl(*args)

    def listpids(_type, _type2, buffer, _size):
        buffer[0] = 123
        return ctypes.sizeof(ctypes.c_int)

    libproc = SimpleNamespace(
        proc_listpids=ProcFn(listpids),
        proc_pidinfo=ProcFn(lambda *_args: 0),
    )
    monkeypatch.setattr(goalflight_liveness.goalflight_compat.sys, "platform", "darwin")
    monkeypatch.setattr(ctypes, "CDLL", lambda _path: libproc)
    assert goalflight_liveness.goalflight_compat.darwin_process_snapshot() is None


@skipif(os.name == "nt", reason="POSIX watcher process-group CPU sampler")
def test_python_watcher_busy_silence_records_running_quiet() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        tail = tmp / "tail.txt"
        status = tmp / "status.json"
        tail.write_text("")
        worker = subprocess.Popen([
            sys.executable,
            "-c",
            "import time\n"
            "end = time.time() + 8\n"
            "x = 0\n"
            "while time.time() < end:\n"
            "    x += 1\n",
        ])
        if pgroup_cpu_pct(worker.pid) is None:
            print("SKIP: process-group CPU sampler unavailable")
            worker.terminate()
            worker.wait(timeout=2)
            return
        watcher = subprocess.Popen(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "goalflight_watch.py"),
                "--pid",
                str(worker.pid),
                "--tail",
                str(tail),
                "--status-json",
                str(status),
                "--dispatch-id",
                "liveness-busy-silence",
                "--poll-secs",
                "0.5",
                "--max-idle-secs",
                "1",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            deadline = time.time() + 5
            saw_running_quiet = False
            while time.time() < deadline:
                if watcher.poll() is not None:
                    out, err = watcher.communicate()
                    raise AssertionError(f"watcher exited early rc={watcher.returncode} out={out!r} err={err!r}")
                if status.exists():
                    payload = json.loads(status.read_text())
                    if payload.get("state") == "running_quiet":
                        assert payload.get("liveness_state") == "running_quiet", payload
                        assert payload.get("pgroup_cpu_pct") is None or payload["pgroup_cpu_pct"] > 0
                        saw_running_quiet = True
                        break
                time.sleep(0.1)
            assert saw_running_quiet, status.read_text() if status.exists() else "no status written"
            tail.write_text("COMPLETE: liveness-busy-silence — done\n")
            assert watcher.wait(timeout=3) == 0
        finally:
            if watcher.poll() is None:
                watcher.terminate()
                try:
                    watcher.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    watcher.kill()
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    worker.kill()


def main() -> None:
    test_write_status_emits_epoch_for_real_status_schemas()
    test_write_status_epoch_stable_until_status_recreation()
    test_write_status_preserves_out_of_band_recreated_epoch()
    test_status_tmp_path_is_unique_sibling()
    test_busy_silent_worker_classifies_running_quiet()
    test_idle_silent_worker_classifies_wedged()
    test_quiet_worker_with_live_child_classifies_running_quiet()
    test_quiet_worker_with_fresh_tree_classifies_running_quiet()
    test_stale_tree_without_children_still_wedges()
    test_unmeasured_descendants_do_not_invent_a_kill()
    test_none_cpu_idle_keeps_running()
    test_cpu_confirmed_idle_requires_measured_cpu()
    test_starved_zero_cpu_extends_idle_once_then_wedges()
    test_starved_long_idle_wedges_at_absolute_cap_not_multiplied()
    test_starved_short_idle_still_gets_factor_benefit()
    test_not_starved_zero_cpu_still_wedges_at_idle_timeout()
    test_system_starved_darwin_low_power_low_idle()
    test_system_starved_darwin_missing_lowpowermode_is_unknown()
    test_system_starved_darwin_low_power_off_is_not_starved()
    test_system_starved_failed_read_is_unknown_and_not_cached()
    test_positive_probes_remain_live_past_indeterminate_outer_bound()
    test_heartbeat_dead_sample_decision_table()
    test_heartbeat_first_token_grace_requires_progress_before_wedge()
    test_heartbeat_wedges_after_first_progress_and_resets_on_new_progress()
    test_turn_completion_count_marks_each_turn_boundary()
    test_progress_stall_ignores_raw_event_recency()
    test_progress_stall_resets_on_standard_progress()
    test_progress_stall_allows_cursor_like_slow_first_token()
    test_active_monotonic_is_monotonic_float()
    test_simulated_sleep_excluded_from_liveness_budgets()
    test_freeze_guard_skips_terminal_eval_then_resumes()
    test_long_sleep_pause_preserves_silence_budget_math_and_steer_deadline()
    test_sleep_pause_extends_active_capacity_lease_expiry()
    test_cpu_keep_waiting_busy_first_sample_keeps_waiting()
    test_cpu_keep_waiting_all_idle_is_wedged()
    test_cpu_keep_waiting_transient_none_then_busy_keeps_waiting()
    test_cpu_keep_waiting_all_none_is_unknown()
    test_cpu_keep_waiting_uses_native_counter_when_ps_is_unavailable()
    test_idle_gate_busy_keeps_waiting()
    test_idle_gate_idle_is_wedged()
    test_idle_gate_unknown_cpu_keeps_waiting()
    test_idle_gate_hard_wall_fires_after_sustained_quiet()
    test_idle_gate_hard_wall_also_bounds_idle_or_unknown_cpu()
    test_idle_gate_event_resets_hard_wall()
    test_cpu_keep_waiting_real_busy_subprocess_keeps_waiting()
    test_ps_cputime_field_parses_every_shape_ps_emits()
    test_ps_output_parser_maps_pids_of_the_matching_group_only()
    test_cpu_delta_reads_one_saturated_core_as_100_percent()
    test_cpu_delta_ignores_a_child_that_exited_instead_of_going_negative()
    test_cpu_delta_counts_a_child_born_inside_the_window()
    test_cpu_delta_is_zero_for_a_nonpositive_window()
    test_pgroup_cpu_pct_measures_now_not_a_decaying_average()
    test_pgroup_cpu_pct_returns_float_or_none()
    test_python_watcher_busy_silence_records_running_quiet()
    print("OK: liveness helper tests pass")


if __name__ == "__main__":
    main()
