#!/usr/bin/env python3
"""Fleet-wide controller diagnostic: connected / idle / stale / unknown."""

from __future__ import annotations

from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(SCRIPTS))

import goalflight_controllers as controllers  # noqa: E402
import goalflight_journal as journal  # noqa: E402
import goalflight_messages as messages  # noqa: E402
import goalflight_session_status as sessions  # noqa: E402
import goalflight_task as task  # noqa: E402
import goalflight_wake as wake  # noqa: E402


def _isolate(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    monkeypatch.setenv("GOALFLIGHT_ALLOW_VOLATILE_PROJECT_ROOT", str(tmp_path))
    for key, value in {
        "GOALFLIGHT_TASK_STORE_DIR": tmp_path / "task-store",
        "GOALFLIGHT_TASK_STORE": tmp_path / "task-store",
        "GOALFLIGHT_JOURNAL_DIR": tmp_path / "journal",
        "GOALFLIGHT_MESSAGES_DIR": tmp_path / "messages",
        "GOALFLIGHT_STATE_DIR": tmp_path / "state",
        "GOALFLIGHT_WAKE_LEDGER_DIR": tmp_path / "wake-ledger",
        "GOALFLIGHT_PIDFILE_DIR": tmp_path / "pidfiles",
        "GOAL_FLIGHT_PIDFILE_DIR": tmp_path / "pidfiles",
    }.items():
        monkeypatch.setenv(key, str(value))
        Path(value).mkdir(parents=True, exist_ok=True)
    monkeypatch.delenv("GOALFLIGHT_WAKE_LEDGER", raising=False)
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    root = tmp_path / "project"
    root.mkdir()
    return root


def _project(tmp_path: Path, name: str) -> Path:
    root = tmp_path / name
    root.mkdir()
    return root


def _git_project(tmp_path: Path, name: str) -> Path:
    root = _project(tmp_path, name)
    subprocess.run(
        ["git", "init", "--quiet"],
        cwd=root,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return root


def _insert_ended_generation(
    root: Path,
    label: str,
    *,
    generation: int,
    state: str,
    nonce: str,
    reason: str,
) -> None:
    authority = journal.open_or_create_journal(root)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    written = authority.write(
        journal.RowOperation.insert(
            "controller_leases",
            {
                "project_root": str(authority.project_root),
                "label": label,
                "generation": generation,
                "nonce": nonce,
                "principal_json": "{}",
                "state": state,
                "claimed_at": now,
                "renewed_at": now,
                "renew_deadline_at": now,
                "ended_at": now,
                "ended_reason": reason,
            },
        )
    )
    assert written.committed


def _assert_no_live_row_carries_retire(payload: dict) -> None:
    for row in payload["controllers"]:
        assert controllers.live_row_may_not_retire(row)
        assert controllers.retire_command_is_canonical(row)
        if row.get("state") in {"live", "live-overdue"}:
            assert row.get("retire_command") is None
        if row.get("bucket") == "unknown":
            assert row.get("retire_command") is None


def _run(argv: list[str] | None = None) -> tuple[int, str]:
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = controllers.main(argv or [])
    return code, buf.getvalue()


def _hold_registered_lease(root: Path, label: str, session_id: str):
    registered = sessions.register_controller(root, label, session_id=session_id)
    assert registered["registered"] is True
    nonce = registered["session"]["lease_nonce"]
    holder = wake.register_lease_holder(
        root,
        controller_label=label,
        lease_nonce=nonce,
    )
    return registered, holder, nonce


def _arm_listener(root: Path, label: str, nonce: str):
    return wake.register_waiter(
        root,
        controller_label=label,
        kind="listener",
        generation_key=nonce,
    )


def _set_lease_times(
    root: Path,
    label: str,
    *,
    renewed_at: datetime,
    renew_deadline_at: datetime,
) -> None:
    authority = journal.Journal(root)
    lease = authority.active_lease(label)
    assert lease is not None
    updated = authority.write(
        journal.RowOperation.update(
            "controller_leases",
            {
                "renewed_at": renewed_at.astimezone(timezone.utc).isoformat(
                    timespec="seconds"
                ),
                "renew_deadline_at": renew_deadline_at.astimezone(
                    timezone.utc
                ).isoformat(timespec="seconds"),
            },
            where={
                "project_root": str(authority.project_root),
                "label": label,
                "generation": lease.generation,
            },
            row_cap=1,
            expected_rows=1,
        )
    )
    assert updated.committed


def _claim_lease(root: Path, label: str, principal: dict, nonce: str):
    authority = journal.open_or_create_journal(root)
    claimed = authority.claim_or_renew_lease(
        label,
        principal=principal,
        nonce=nonce,
    )
    assert claimed.committed and claimed.value is not None
    return claimed.value


def _reaped_principal() -> dict:
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    identity = sessions.goalflight_compat.process_start_identity(proc.pid)
    assert identity is not None
    proc.kill()
    proc.wait(timeout=5)
    assert sessions.goalflight_compat.pid_liveness(proc.pid) is False
    return {"pid": int(identity["pid"]), "start_token": str(identity["start_token"])}


def _expire_past_dead_holder_margin(root: Path, label: str) -> None:
    past = datetime.now(timezone.utc) - timedelta(
        seconds=journal.DEFAULT_LEASE_HORIZON_S + 60
    )
    _set_lease_times(
        root,
        label,
        renewed_at=past,
        renew_deadline_at=past,
    )


def _lease_lock_path(root: Path, label: str, nonce: str) -> Path:
    return wake._generation_lock_path(
        root,
        kind=wake.LEASE_KIND,
        label=wake._lease_lock_identity(label, nonce),
        generation_key=nonce,
    )


def _make_generation_lock_unreadable(root: Path, label: str, nonce: str) -> Path:
    path = _lease_lock_path(root, label, nonce)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    path.chmod(0o000)
    assert (
        wake.lease_holder_alive(root, controller_label=label, lease_nonce=nonce)
        is None
    )
    return path


def _row_for(payload: dict, label: str) -> dict:
    matches = [
        row for row in payload["controllers"] if row.get("label") == label
    ]
    assert matches, f"missing controller {label}: {payload['controllers']}"
    return matches[0]


def test_json_keys_are_stable() -> None:
    assert controllers.JSON_ROW_KEYS == (
        "bucket",
        "label",
        "project",
        "project_root",
        "state",
        "idle_seconds",
        "idle",
        "unread",
        "last_drain_at",
        "last_drain_seconds",
        "owned",
        "supervisor",
        "wake_armed",
        "occupies",
        "retire_command",
        "unknown_reason",
        "renew_hint",
        "retirement_eligible",
        "retirement_reason",
    )
    assert controllers.TABLE_COLUMNS == (
        "BUCKET",
        "LABEL",
        "PROJECT",
        "STATE",
        "IDLE",
        "UNREAD",
        "OWNED",
        "SUPERVISOR",
    )


def test_holder_state_never_collapses_unknown_into_dead() -> None:
    assert controllers.holder_state("live-lock") == "live"
    assert controllers.holder_state("live-overdue") == "live-overdue"
    assert controllers.holder_state("live-overdue") != "unknown"
    assert controllers.holder_state("live-overdue") != "dead"
    assert controllers.holder_state("dead-lock") == "dead"
    assert controllers.holder_state("ended") == "dead"
    assert controllers.holder_state("unknown-lock") == "unknown"
    assert controllers.holder_state("garbled") == "unknown"
    assert controllers.holder_state(None) == "unknown"
    assert controllers.is_live_state("live")
    assert controllers.is_live_state("live-overdue")
    assert not controllers.is_live_state("unknown")
    assert not controllers.is_live_state("dead")


def test_classify_bucket_splits_unknown_from_stale() -> None:
    live = {"incarnation_state": "live-lock", "retired": False, "wake_armed": True, "idle_seconds": 10}
    overdue = {
        "incarnation_state": "live-overdue",
        "retired": False,
        "wake_armed": True,
        "idle_seconds": 10,
    }
    overdue_idle = {
        "incarnation_state": "live-overdue",
        "retired": False,
        "wake_armed": True,
        "idle_seconds": 5 * 3600,
    }
    dead = {"incarnation_state": "dead-lock", "retired": False, "wake_armed": False, "idle_seconds": 10}
    unknown = {"incarnation_state": "unknown-lock", "retired": False, "wake_armed": None, "idle_seconds": None}
    ended = {"incarnation_state": "ended", "retired": True, "wake_armed": False, "idle_seconds": 10}
    assert controllers.classify_bucket(live, idle_hours=4) == "connected"
    assert controllers.classify_bucket(overdue, idle_hours=4) == "connected"
    assert controllers.classify_bucket(overdue_idle, idle_hours=4) == "idle"
    assert controllers.classify_bucket(dead, idle_hours=4) == "stale"
    assert controllers.classify_bucket(unknown, idle_hours=4) == "unknown"
    assert controllers.classify_bucket(ended, idle_hours=4) is None


def test_live_armed_renders_connected_with_raw_idle_age(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    del registered
    now = datetime.now(timezone.utc)
    _set_lease_times(
        root,
        "alice",
        renewed_at=now - timedelta(minutes=23, seconds=30),
        renew_deadline_at=now + timedelta(hours=2),
    )
    waiter = _arm_listener(root, "alice", nonce)
    try:
        code, text = _run(["--idle-hours", "4"])
        json_code, json_text = _run(["--json", "--idle-hours", "4"])
    finally:
        waiter.close()
        holder.close()
    assert code == 0
    assert json_code == 0
    payload = json.loads(json_text)
    row = _row_for(payload, "alice")
    assert row["bucket"] == "connected"
    assert row["state"] == "live"
    assert row["supervisor"] == "armed"
    assert row["idle"] == "idle 23m"
    assert row["retire_command"] is None
    assert "connected" in text
    assert "idle 23m" in text
    assert "alice" in text


def test_live_overdue_holder_renders_live_overdue_with_renew_hint(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Passed renewal horizon + live holder is live-overdue, not unknown/dead."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    _registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    past = datetime.now(timezone.utc) - timedelta(minutes=70)
    _set_lease_times(
        root,
        "alice",
        renewed_at=past,
        renew_deadline_at=past,
    )
    try:
        roster = sessions.controller_roster(root, ledger_records=[])
        assert roster["controllers"][0]["incarnation_state"] == "live-overdue"
        code, text = _run(["--idle-hours", "4"])
        json_code, json_text = _run(["--json", "--idle-hours", "4"])
    finally:
        waiter.close()
        holder.close()
    assert code == 0
    assert json_code == 0
    payload = json.loads(json_text)
    row = _row_for(payload, "alice")
    assert row["state"] == "live-overdue"
    assert row["state"] != "unknown"
    assert row["state"] != "dead"
    assert row["bucket"] in {"connected", "idle"}
    assert row["bucket"] != "unknown"
    assert row["bucket"] != "stale"
    assert row["renew_hint"] == controllers.RENEW_HINT
    assert "renew" in row["renew_hint"]
    assert "--join" in row["renew_hint"]
    assert row["retire_command"] is None
    assert "live-overdue" in text
    assert "lease overdue" in text
    assert "renew (--join)" in text
    assert "retire (proof of death):" not in text
    _assert_no_live_row_carries_retire(payload)
    del _registered
    del nonce


def test_live_quiet_renders_idle_with_the_same_raw_age(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    _registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    now = datetime.now(timezone.utc)
    _set_lease_times(
        root,
        "alice",
        renewed_at=now - timedelta(minutes=23, seconds=30),
        renew_deadline_at=now + timedelta(hours=2),
    )
    waiter = _arm_listener(root, "alice", nonce)
    try:
        connected_code, connected_text = _run(["--json", "--idle-hours", "4"])
        idle_code, idle_text = _run(["--json", "--idle-hours", "0.01"])
        table_code, table_text = _run(["--idle-hours", "0.01"])
    finally:
        waiter.close()
        holder.close()
    assert connected_code == idle_code == table_code == 0
    connected = _row_for(json.loads(connected_text), "alice")
    quiet = _row_for(json.loads(idle_text), "alice")
    assert connected["idle"] == quiet["idle"] == "idle 23m"
    assert connected["bucket"] == "connected"
    assert quiet["bucket"] == "idle"
    assert quiet["state"] == "live"
    assert "idle" in table_text
    assert "idle 23m" in table_text


def test_dead_holder_occupying_lease_renders_stale_with_retire_command(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "poisoned")
    lease = _claim_lease(root, "pm2", _reaped_principal(), "pm2-nonce")
    holder = wake.register_lease_holder(
        root,
        controller_label="pm2",
        lease_nonce=lease.nonce,
    )
    holder.close()
    _expire_past_dead_holder_margin(root, "pm2")
    probe_state, _session = sessions.probe_live_session(root, label="pm2")
    assert probe_state == "dead"
    assert journal.Journal.open_reader(root).active_lease("pm2") is not None
    code, text = _run(["--idle-hours", "4"])
    json_code, json_text = _run(["--json"])
    assert code == 0
    assert json_code == 0
    payload = json.loads(json_text)
    row = _row_for(payload, "pm2")
    assert row["bucket"] == "stale"
    assert row["state"] == "dead"
    assert row["occupies"] is True
    assert row["retire_command"] is not None
    assert "--retire" in row["retire_command"]
    assert "--acknowledge-retirement" in row["retire_command"]
    parsed = controllers.retire_command_project_root(row["retire_command"])
    assert parsed is not None
    canonical = task.resolve_project_root(parsed)
    assert canonical == task.resolve_project_root(str(root))
    assert canonical == controllers.canonical_project_root(root)
    assert row["project"] == "poisoned"
    assert row["project_root"] == str(canonical)
    assert controllers.retire_command_is_canonical(row)
    assert "stale" in text.lower()
    assert "retire (proof of death):" in text
    assert row["retire_command"] in text
    del lease


def test_unreadable_lease_renders_unknown_without_retire_command(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    lock_path = None
    probe_calls = {"n": 0}
    original_probe = controllers._lock_liveness_once

    def counting_probe(
        project_root: Path, label: str, probe_nonce: str
    ) -> tuple[bool | None, str | None]:
        probe_calls["n"] += 1
        return original_probe(project_root, label, probe_nonce)

    monkeypatch.setattr(controllers, "_lock_liveness_once", counting_probe)
    try:
        lock_path = _make_generation_lock_unreadable(root, "alice", nonce)
        authority = journal.Journal.open_reader(root)
        with task.FileLock(journal.journal_write_lock_path(authority.path)):
            code, text = _run([])
            json_code, json_text = _run(["--json"])
        assert code == 0
        assert json_code == 0
        payload = json.loads(json_text)
        row = _row_for(payload, "alice")
        assert row["state"] == "unknown"
        assert row["bucket"] == "unknown"
        assert row["retire_command"] is None
        assert row["unknown_reason"]
        reason = row["unknown_reason"] or ""
        assert "retirement refused" in reason
        assert "PermissionError" in reason
        assert "busy after" not in reason
        # Two tool invocations (table + json); structural errors must not retry.
        assert probe_calls["n"] == 2
        assert "unknown" in text
        assert "retire (proof of death):" not in text
        assert "--retire" not in text
        _assert_no_live_row_carries_retire(payload)
    finally:
        if lock_path is not None:
            lock_path.chmod(0o600)
        holder.close()
    del registered


def test_unreadable_project_does_not_drop_other_projects(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    live_root = _project(tmp_path, "liveproj")
    busy_root = _project(tmp_path, "busyproj")
    registered, holder, nonce = _hold_registered_lease(live_root, "alice", "alice-nonce")
    waiter = _arm_listener(live_root, "alice", nonce)
    _claim_lease(busy_root, "bob", _reaped_principal(), "bob-nonce")
    busy_journal = journal.resolve_journal_path(busy_root)
    try:
        with sqlite3.connect(
            busy_journal,
            timeout=0,
            isolation_level=None,
        ) as blocker:
            assert blocker.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
            blocker.execute("BEGIN EXCLUSIVE")
            code, text = _run([])
            json_code, json_text = _run(["--json"])
        assert code == 0
        assert json_code == 0
        payload = json.loads(json_text)
        labels = {row.get("label") for row in payload["controllers"]}
        assert "alice" in labels
        unknown_rows = [
            row for row in payload["controllers"] if row["state"] == "unknown"
        ]
        assert unknown_rows
        assert all(row["retire_command"] is None for row in unknown_rows)
        assert all(not controllers.is_contentless_row(row) for row in unknown_rows)
        assert all(
            row.get("project") and row.get("project") != "unknown"
            for row in unknown_rows
        )
        assert "alice" in text
        assert "unknown" in text
    finally:
        waiter.close()
        holder.close()
    del registered


def test_retired_label_is_not_a_fleet_member(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered = sessions.register_controller(root, "old", session_id="old-nonce")
    assert registered["registered"] is True
    retired = sessions.retire_controller(
        root,
        "old",
        session_id="old-nonce",
        acknowledge=True,
        ledger_records=[],
    )
    assert retired["retired"] is True
    ended = journal.Journal.open_reader(root).lease_records(include_ended=True)
    assert any(row["state"] == "RETIRED" and row["label"] == "old" for row in ended)
    assert journal.Journal.open_reader(root).active_lease("old") is None
    code, text = _run(["--json"])
    assert code == 0
    payload = json.loads(text)
    labels = {row.get("label") for row in payload["controllers"]}
    assert "old" not in labels
    assert all(row.get("bucket") != "disconnected" for row in payload["controllers"])


def test_owned_unmeasured_renders_unknown_never_zero(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)

    import goalflight_ledger

    def boom():
        raise OSError("ledger unreadable")

    monkeypatch.setattr(goalflight_ledger, "read_records", boom)
    try:
        code, text = _run([])
        json_code, json_text = _run(["--json"])
    finally:
        waiter.close()
        holder.close()
    assert code == json_code == 0
    row = _row_for(json.loads(json_text), "alice")
    assert row["owned"] is None
    alice_lines = [line for line in text.splitlines() if "alice" in line]
    assert alice_lines
    assert "unknown" in alice_lines[-1]
    del registered


def test_command_is_read_only_under_held_write_lock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    source = Path(controllers.__file__).read_text(encoding="utf-8")
    assert "controller_roster" in source
    assert "release_lease" not in source
    assert "retire_controller" not in source
    assert "Journal(" not in source
    authority = journal.Journal.open_reader(root)
    try:
        with task.FileLock(journal.journal_write_lock_path(authority.path)):
            code, text = _run([])
        assert code == 0
        assert "alice" in text
    finally:
        waiter.close()
        holder.close()
    del registered
    del nonce


def test_session_status_all_projects_alias(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            code = sessions.main(["--list-controllers", "--all-projects", "--json"])
    finally:
        waiter.close()
        holder.close()
    assert code == 0
    payload = json.loads(buf.getvalue())
    assert payload["schema"] == controllers.SCHEMA
    assert _row_for(payload, "alice")["label"] == "alice"
    del registered


def test_empty_index_is_honest(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _isolate(monkeypatch, tmp_path)
    code, text = _run([])
    assert code == 0
    assert text.strip() == "no known controllers"
    json_code, json_text = _run(["--json"])
    assert json_code == 0
    payload = json.loads(json_text)
    assert payload["schema"] == controllers.SCHEMA
    assert payload["controllers"] == []
    assert payload["last_drain_available"] is False
    assert payload["idle_hours"] == 4.0


def test_last_drain_comes_from_journal_cursor(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    messages.post_message(
        dispatch_id="fleet-mail",
        msg_type="controller-notice",
        payload={"text": "pending"},
        messages_dir=Path(os.environ["GOALFLIGHT_MESSAGES_DIR"]),
        source={"node": "test-node", "adapter": "test", "transport": "controller"},
        addressee=messages.controller_addressee("alice", project_root=root),
    )
    try:
        before_payload = json.loads(_run(["--json"])[1])
        before = _row_for(before_payload, "alice")
        assert before["unread"] == 1
        assert before["last_drain_at"] is None
        assert before_payload["last_drain_available"] is False
        authority = journal.Journal(root)
        lease = authority.active_lease("alice")
        peek = authority.cursor_peek("alice", nonce=lease.nonce, limit=10)
        assert authority.advance_cursor(
            "alice",
            nonce=lease.nonce,
            expected_cursor_version=peek.cursor_version,
            expected_stream_snapshots=peek.stream_snapshots,
            advances={"fleet-mail": 1},
            actor="alice",
        ).committed
        after_payload = json.loads(_run(["--json"])[1])
        after = _row_for(after_payload, "alice")
        assert after["unread"] == 0
        assert after["last_drain_at"]
        assert after["last_drain_seconds"] is not None
        assert after_payload["last_drain_available"] is True
        assert set(after.keys()) == set(controllers.JSON_ROW_KEYS)
    finally:
        waiter.close()
        holder.close()
    del registered
    del nonce


def test_historical_generations_yield_one_active_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    _insert_ended_generation(
        root,
        "alice",
        generation=1,
        state=journal.LEASE_EXPIRED,
        nonce="expired-nonce",
        reason="holder-dead",
    )
    _insert_ended_generation(
        root,
        "alice",
        generation=2,
        state=journal.LEASE_SUPERSEDED,
        nonce="superseded-nonce",
        reason="explicit-takeover",
    )
    registered, holder, nonce = _hold_registered_lease(root, "alice", "live-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    try:
        ended = journal.Journal.open_reader(root).lease_records(include_ended=True)
        states = Counter(
            str(row["state"]) for row in ended if row["label"] == "alice"
        )
        assert states[journal.LEASE_EXPIRED] == 1
        assert states[journal.LEASE_SUPERSEDED] == 1
        assert states[journal.LEASE_ACTIVE] == 1
        code, text = _run(["--json"])
    finally:
        waiter.close()
        holder.close()
    assert code == 0
    payload = json.loads(text)
    matches = [row for row in payload["controllers"] if row.get("label") == "alice"]
    assert len(matches) == 1
    row = matches[0]
    assert row["state"] == "live"
    assert row["bucket"] in {"connected", "idle"}
    assert row["retire_command"] is None
    _assert_no_live_row_carries_retire(payload)
    del registered


def test_live_current_generation_never_gets_retire_command(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    _insert_ended_generation(
        root,
        "alice",
        generation=1,
        state=journal.LEASE_EXPIRED,
        nonce="dead-history",
        reason="holder-dead",
    )
    _insert_ended_generation(
        root,
        "alice",
        generation=2,
        state=journal.LEASE_SUPERSEDED,
        nonce="superseded-history",
        reason="explicit-takeover",
    )
    registered, holder, nonce = _hold_registered_lease(root, "alice", "live-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    try:
        probe_state, _session = sessions.probe_live_session(root, label="alice")
        assert probe_state == "live"
        payload = json.loads(_run(["--json"])[1])
    finally:
        waiter.close()
        holder.close()
    row = _row_for(payload, "alice")
    assert row["state"] == "live"
    assert row["retire_command"] is None
    assert "--retire" not in json.dumps(payload)
    _assert_no_live_row_carries_retire(payload)
    del registered


def test_retire_command_project_root_round_trips(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "poisoned")
    lease = _claim_lease(root, "pm2", _reaped_principal(), "pm2-nonce")
    holder = wake.register_lease_holder(
        root,
        controller_label="pm2",
        lease_nonce=lease.nonce,
    )
    holder.close()
    _expire_past_dead_holder_margin(root, "pm2")
    payload = json.loads(_run(["--json"])[1])
    row = _row_for(payload, "pm2")
    assert row["bucket"] == "stale"
    command = row["retire_command"]
    assert command
    parsed = controllers.retire_command_project_root(command)
    assert parsed is not None
    tokens = shlex.split(command)
    assert tokens[tokens.index("--project-root") + 1] == parsed
    resolved = task.resolve_project_root(parsed)
    named = controllers.canonical_project_root(root)
    assert named is not None
    assert resolved == named
    assert row["project_root"] == str(named)
    assert row["project"] == named.name
    assert controllers.retire_command_is_canonical(row)
    del lease


def test_unresolvable_root_renders_unknown_not_path_segment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _project(tmp_path, "simonrowland")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    try:
        payload = json.loads(_run(["--json"])[1])
        table = _run([])[1]
    finally:
        waiter.close()
        holder.close()
    row = _row_for(payload, "alice")
    assert row["project"] == "unknown"
    assert row["project_root"] is None
    assert row["project"] != "simonrowland"
    assert "simonrowland" not in (row["project"] or "")
    assert row["retire_command"] is None
    alice_lines = [line for line in table.splitlines() if "alice" in line]
    assert alice_lines
    assert "simonrowland" not in alice_lines[0].split()[2]
    _assert_no_live_row_carries_retire(payload)
    del registered


def test_one_row_per_project_label_when_journals_disagree(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    live_root = _project(tmp_path, "one")
    dead_root = _project(tmp_path, "two")
    registered, holder, nonce = _hold_registered_lease(
        live_root, "alice", "live-nonce"
    )
    waiter = _arm_listener(live_root, "alice", nonce)
    lease = _claim_lease(dead_root, "alice", _reaped_principal(), "dead-nonce")
    dead_holder = wake.register_lease_holder(
        dead_root,
        controller_label="alice",
        lease_nonce=lease.nonce,
    )
    dead_holder.close()
    _expire_past_dead_holder_margin(dead_root, "alice")
    try:
        payload = json.loads(_run(["--json"])[1])
    finally:
        waiter.close()
        holder.close()
    matches = [row for row in payload["controllers"] if row.get("label") == "alice"]
    assert len(matches) == 1
    row = matches[0]
    assert row["bucket"] == "unknown"
    assert row["state"] == "unknown"
    assert row["project"] == "unknown"
    assert row["retire_command"] is None
    assert "disagree" in (row["unknown_reason"] or "")
    _assert_no_live_row_carries_retire(payload)
    del registered
    del lease


def test_same_label_in_two_real_projects_stays_two_rows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    alpha = _git_project(tmp_path, "alpha")
    beta = _git_project(tmp_path, "beta")
    a_reg, a_holder, a_nonce = _hold_registered_lease(alpha, "alice", "a-nonce")
    b_reg, b_holder, b_nonce = _hold_registered_lease(beta, "alice", "b-nonce")
    a_wait = _arm_listener(alpha, "alice", a_nonce)
    b_wait = _arm_listener(beta, "alice", b_nonce)
    try:
        payload = json.loads(_run(["--json"])[1])
    finally:
        a_wait.close()
        b_wait.close()
        a_holder.close()
        b_holder.close()
    matches = [row for row in payload["controllers"] if row.get("label") == "alice"]
    assert len(matches) == 2
    projects = {row["project"] for row in matches}
    assert projects == {"alpha", "beta"}
    _assert_no_live_row_carries_retire(payload)
    del a_reg, b_reg


def test_journal_display_name_strips_store_hash() -> None:
    path = Path("/state/journals/sample-tool-v2-97744ef01d/state-journal.sqlite3")
    assert controllers.journal_display_name(path) == "sample-tool-v2"
    generic = Path("/state/journals/project-0bbb2d1844/state-journal.sqlite3")
    assert controllers.journal_display_name(generic) == "project-0bbb2d1844"
    assert controllers.journal_display_name(None) is None


def test_contentless_row_predicate() -> None:
    empty = controllers.unknown_project_row(
        project_root=None,
        journal_path=None,
        error="unreadable",
    )
    assert controllers.is_contentless_row(empty)
    named = controllers.unknown_project_row(
        project_root=None,
        journal_path=Path("/state/journals/namedproj-0123456789/state-journal.sqlite3"),
        error="JournalBusy",
    )
    assert named["project"] == "namedproj"
    assert named["label"] is None
    assert not controllers.is_contentless_row(named)
    labeled = dict(empty)
    labeled["label"] = "alice"
    assert not controllers.is_contentless_row(labeled)


def test_unreadable_journal_yields_exactly_one_named_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    busy_journal = journal.resolve_journal_path(root)
    try:
        with sqlite3.connect(
            busy_journal,
            timeout=0,
            isolation_level=None,
        ) as blocker:
            assert blocker.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
            blocker.execute("BEGIN EXCLUSIVE")
            json_code, json_text = _run(["--json"])
            table_code, table = _run([])
        assert json_code == table_code == 0
        payload = json.loads(json_text)
        rows = payload["controllers"]
        named = [row for row in rows if row.get("project") == "namedproj"]
        assert len(named) == 1
        row = named[0]
        assert row["project"] != "unknown"
        assert row["state"] == "unknown"
        assert row["bucket"] == "unknown"
        assert row["retire_command"] is None
        assert row["unknown_reason"]
        assert "namedproj" in (row["unknown_reason"] or "") or row["project"] == "namedproj"
        assert not controllers.is_contentless_row(row)
        assert all(not controllers.is_contentless_row(item) for item in rows)
        assert "namedproj" in table
        contentless_line = re.compile(
            r"^unknown\s+(?:—|unknown)\s+unknown\s+unknown\s+idle unknown\s+unknown\s+unknown\s+unknown\s*$"
        )
        assert not any(contentless_line.match(line) for line in table.splitlines())
    finally:
        holder.close()
    del registered
    del nonce


def test_never_emits_contentless_unknown_label_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    live_root = _git_project(tmp_path, "liveproj")
    busy_root = _git_project(tmp_path, "busyproj")
    registered, holder, nonce = _hold_registered_lease(
        live_root, "alice", "alice-nonce"
    )
    waiter = _arm_listener(live_root, "alice", nonce)
    _claim_lease(busy_root, "bob", _reaped_principal(), "bob-nonce")
    busy_journal = journal.resolve_journal_path(busy_root)
    try:
        with sqlite3.connect(
            busy_journal,
            timeout=0,
            isolation_level=None,
        ) as blocker:
            assert blocker.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
            blocker.execute("BEGIN EXCLUSIVE")
            payload = json.loads(_run(["--json"])[1])
            table = _run([])[1]
        for row in payload["controllers"]:
            assert not controllers.is_contentless_row(row)
            if row.get("label") in {None, "", "unknown"}:
                assert row.get("project") not in {None, "", "unknown"}
        assert "alice" in table
        assert all(
            not (
                line.split()[:8] == ["unknown", "—", "unknown", "unknown", "idle", "unknown", "unknown", "unknown"]
                or line.startswith("unknown  —  unknown  unknown")
            )
            for line in table.splitlines()
            if line.startswith("unknown")
        )
    finally:
        waiter.close()
        holder.close()
    del registered


def test_unresolvable_sibling_root_uses_journal_project(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A junk stored project_root must not hide the journal's known project."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "a-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    gone = tmp_path / "gone-root"
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    authority = journal.Journal(root)
    written = authority.write(
        journal.RowOperation.insert(
            "controller_leases",
            {
                "project_root": str(gone),
                "label": "carol",
                "generation": 1,
                "nonce": "carol-nonce",
                "principal_json": "{}",
                "state": journal.LEASE_ACTIVE,
                "claimed_at": now,
                "renewed_at": now,
                "renew_deadline_at": now,
                "ended_at": None,
                "ended_reason": None,
            },
        )
    )
    assert written.committed
    try:
        payload = json.loads(_run(["--json"])[1])
        table = _run([])[1]
    finally:
        waiter.close()
        holder.close()
    alice = _row_for(payload, "alice")
    carol = _row_for(payload, "carol")
    assert alice["project"] == "alpha"
    assert carol["project"] == "alpha"
    assert carol["project"] != "unknown"
    assert carol["project"] != "gone-root"
    assert "gone-root" not in " ".join(
        line.split()[2] for line in table.splitlines() if "carol" in line
    )
    canonical = controllers.canonical_project_root(root)
    assert canonical is not None
    assert carol["project_root"] == str(canonical)
    assert carol["label"] == "carol"
    reason = carol["unknown_reason"] or ""
    diagnosis = reason.split(" at ", 1)[0]
    assert diagnosis.startswith("stored root ") and diagnosis.endswith(" did not resolve")
    assert str(gone) in diagnosis
    assert "journal unreadable" not in reason.split(" at ", 1)[0]
    _assert_no_live_row_carries_retire(payload)
    del registered
    del nonce


def _copy_journal_folder(official: Path, suffix: str) -> Path:
    src_dir = official.parent
    dst_dir = src_dir.parent / f"{src_dir.name}{suffix}"
    dst_dir.mkdir()
    for name in (official.name, official.name + "-wal", official.name + "-shm"):
        src = src_dir / name
        if src.exists():
            shutil.copy2(src, dst_dir / name)
    return dst_dir / official.name


def _clone_active_label(db_path: Path, *, source_label: str, new_label: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT * FROM controller_leases WHERE label = ? AND state = 'ACTIVE'",
            (source_label,),
        ).fetchone()
        assert row is not None, f"no ACTIVE {source_label} in {db_path}"
        data = {key: row[key] for key in row.keys()}
        data["label"] = new_label
        data["nonce"] = f"{new_label}-nonce"
        keys = list(data.keys())
        conn.execute(
            f"INSERT INTO controller_leases ({', '.join(keys)}) "
            f"VALUES ({', '.join('?' for _ in keys)})",
            [data[key] for key in keys],
        )
        conn.commit()
    finally:
        conn.close()


def _force_reader_upgrade_required(journal_path: Path) -> None:
    with sqlite3.connect(journal_path) as conn:
        conn.execute(
            """UPDATE journal_epochs
               SET schema_epoch = 7, minimum_reader_epoch = 99999
               WHERE singleton = 1"""
        )
        conn.commit()


def test_journal_file_is_official_uses_resolver(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    journal.open_or_create_journal(root)
    official = journal.resolve_journal_path(root)
    sibling = (
        official.parent.parent
        / f"{official.parent.name}.snapshot-copy"
        / official.name
    )
    sibling.parent.mkdir()
    sibling.write_bytes(b"")
    assert controllers.journal_file_is_official(official, root) is True
    assert controllers.journal_file_is_official(sibling, root) is False
    assert controllers.official_journal_path(root) == official.resolve(strict=False)


def test_non_official_journal_does_not_join_live_project(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A sibling journal sharing a canonical root is not the live roster."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "alpha")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    official = journal.resolve_journal_path(root)
    copy = _copy_journal_folder(official, ".dev-casualty-20260814-062226")
    _clone_active_label(copy, source_label="alice", new_label="alice-fix")
    peek_pairs, peek_error = controllers.peek_active_lease_identities(copy)
    assert peek_error is None
    assert peek_pairs is not None
    copy_labels = {label for _raw, label in peek_pairs}
    assert "alice" in copy_labels
    assert "alice-fix" in copy_labels
    assert controllers.journal_file_is_official(copy, root) is False
    try:
        payload = json.loads(_run(["--json"])[1])
        table = _run([])[1]
    finally:
        waiter.close()
        holder.close()
    alice_rows = [
        row for row in payload["controllers"] if row.get("label") == "alice"
    ]
    assert len(alice_rows) == 1
    alice = alice_rows[0]
    assert alice["project"] == "alpha"
    assert alice["state"] in {"live", "live-overdue"}
    fix_rows = [
        row for row in payload["controllers"] if row.get("label") == "alice-fix"
    ]
    canonical = controllers.canonical_project_root(root)
    assert canonical is not None
    for row in fix_rows:
        assert row["project"] != "alpha"
        assert row["project_root"] != str(canonical)
        assert row["retire_command"] is None
        reason = row["unknown_reason"] or ""
        assert "non-official" in reason
        assert "journal unreadable" not in reason
        assert "unresolvable" not in reason
        assert row["project"] == copy.parent.name
    alpha_labels = {
        row["label"]
        for row in payload["controllers"]
        if row.get("project") == "alpha"
    }
    assert alpha_labels == {"alice"}
    assert "alice-fix @ alpha:" not in table
    for line in table.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[1] == "alice-fix":
            assert parts[2] != "alpha"
    _assert_no_live_row_carries_retire(payload)
    del registered
    del nonce


def test_peek_success_roster_fail_keeps_labels(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Raw peek can succeed while the fenced roster raises UpgradeRequired."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    path = journal.resolve_journal_path(root)
    _force_reader_upgrade_required(path)
    pairs, peek_error = controllers.peek_active_lease_identities(path)
    assert peek_error is None
    assert pairs is not None
    assert any(label == "alice" for _root, label in pairs)
    with pytest.raises(journal.JournalUpgradeRequired):
        sessions.controller_roster(root, ledger_records=[])
    try:
        payload = json.loads(_run(["--json"])[1])
        table = _run([])[1]
    finally:
        waiter.close()
        holder.close()
    row = _row_for(payload, "alice")
    assert row["label"] == "alice"
    assert row["project"] == "namedproj"
    assert row["state"] == "unknown"
    assert row["bucket"] == "unknown"
    assert row["retire_command"] is None
    reason = row["unknown_reason"] or ""
    assert "JournalUpgradeRequired" in reason
    assert "journal unreadable" in reason
    assert "unresolvable" not in reason
    unlabeled = [
        item
        for item in payload["controllers"]
        if item.get("project") == "namedproj" and not item.get("label")
    ]
    assert unlabeled == []
    assert "alice" in table
    _assert_no_live_row_carries_retire(payload)
    del registered
    del nonce


def test_peek_labels_in_two_named_journals_stay_two_rows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Same peeked label in two fenced leftover journals must not collapse."""
    _isolate(monkeypatch, tmp_path)
    first = _project(tmp_path, "leftover-a")
    second = _project(tmp_path, "leftover-b")
    a_reg, a_holder, a_nonce = _hold_registered_lease(first, "armtest", "a-nonce")
    b_reg, b_holder, b_nonce = _hold_registered_lease(second, "armtest", "b-nonce")
    _force_reader_upgrade_required(journal.resolve_journal_path(first))
    _force_reader_upgrade_required(journal.resolve_journal_path(second))
    try:
        with pytest.raises(journal.JournalUpgradeRequired):
            sessions.controller_roster(first, ledger_records=[])
        payload = json.loads(_run(["--json"])[1])
    finally:
        a_holder.close()
        b_holder.close()
    matches = [
        row for row in payload["controllers"] if row.get("label") == "armtest"
    ]
    assert len(matches) == 2
    projects = {row["project"] for row in matches}
    assert projects == {"leftover-a", "leftover-b"}
    for row in matches:
        assert row["state"] == "unknown"
        assert row["retire_command"] is None
        assert "JournalUpgradeRequired" in (row["unknown_reason"] or "")
        assert row["label"] == "armtest"
    _assert_no_live_row_carries_retire(payload)
    del a_reg, b_reg, a_nonce, b_nonce


def test_transient_journal_busy_renders_controllers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A lock that covers the first peek(s) must not collapse the project."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    journal_path = journal.resolve_journal_path(root)
    release = threading.Event()
    started = threading.Event()
    errors: list[BaseException] = []

    def hold_until_release() -> None:
        connection: sqlite3.Connection | None = None
        try:
            connection = sqlite3.connect(
                journal_path,
                timeout=0,
                isolation_level=None,
            )
            mode = connection.execute("PRAGMA journal_mode=DELETE").fetchone()
            assert mode is not None and mode[0] == "delete"
            connection.execute("BEGIN EXCLUSIVE")
            started.set()
            if not release.wait(timeout=10):
                raise TimeoutError("fleet reader never signalled release")
            connection.execute("COMMIT")
        except BaseException as exc:
            errors.append(exc)
            started.set()
        finally:
            if connection is not None:
                connection.close()

    busy_seen = threading.Event()
    original_peek = controllers._peek_active_lease_identities_once

    def peek_observing_busy(
        path: Path,
    ) -> tuple[list[tuple[str, str]] | None, str | None]:
        value, error = original_peek(path)
        if error == controllers._BUSY_ERROR:
            busy_seen.set()
        return value, error

    monkeypatch.setattr(
        controllers, "_peek_active_lease_identities_once", peek_observing_busy
    )
    holder_thread = threading.Thread(target=hold_until_release)
    holder_thread.start()
    assert started.wait(timeout=5)
    result: dict[str, object] = {}

    def run_tool() -> None:
        result["code"], result["text"] = _run(["--json"])

    runner = threading.Thread(target=run_tool)
    runner.start()
    assert busy_seen.wait(timeout=5), "peek never observed JournalBusy"
    release.set()
    runner.join(timeout=10)
    holder_thread.join(timeout=5)
    waiter.close()
    holder.close()
    assert errors == []
    assert runner.is_alive() is False
    assert result.get("code") == 0
    payload = json.loads(str(result["text"]))
    row = _row_for(payload, "alice")
    assert row["project"] == "namedproj"
    assert row["label"] == "alice"
    assert row["state"] in {"live", "live-overdue"}
    assert row["bucket"] != "unknown"
    unlabeled = [
        item
        for item in payload["controllers"]
        if item.get("project") == "namedproj" and not item.get("label")
    ]
    assert unlabeled == []
    _assert_no_live_row_carries_retire(payload)
    del registered
    del nonce


def test_permanently_busy_journal_reports_retry_exhausted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A lock that never drops must terminate with the retry-exhausted reason."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    busy_journal = journal.resolve_journal_path(root)
    try:
        with sqlite3.connect(
            busy_journal,
            timeout=0,
            isolation_level=None,
        ) as blocker:
            assert blocker.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
            blocker.execute("BEGIN EXCLUSIVE")
            started = time.monotonic()
            json_code, json_text = _run(["--json"])
            elapsed = time.monotonic() - started
        assert json_code == 0
        assert elapsed < 2.0
        payload = json.loads(json_text)
        rows = payload["controllers"]
        named = [row for row in rows if row.get("project") == "namedproj"]
        assert len(named) == 1
        row = named[0]
        assert row["label"] is None
        assert row["state"] == "unknown"
        assert row["bucket"] == "unknown"
        assert row["retire_command"] is None
        reason = row["unknown_reason"] or ""
        match = re.search(
            r"busy after (\d+) attempts over (\d+)ms",
            reason,
        )
        assert match is not None, reason
        assert int(match.group(1)) == controllers.FLEET_JOURNAL_BUSY_ATTEMPTS
        assert int(match.group(2)) >= 1
        assert "JournalUpgradeRequired" not in reason
        assert "JournalBusy" not in reason.split(" at ", 1)[0]
        assert "retirement refused" in reason
        assert not controllers.is_contentless_row(row)
    finally:
        holder.close()
    del registered
    del nonce


def test_retry_deadline_checked_before_subsequent_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An under-budget first attempt plus a deadline-crossing backoff sleep
    must not start attempt 2.

    Bug shape (t-368): attempt 1 returns busy UNDER the budget, the loop
    sleeps ``min(backoff, remaining)``, and that sleep crosses the deadline —
    the pre-sleep check cannot see it, only the post-sleep re-check can.
    This test's predecessor slept 50ms INSIDE attempt 1 against a 40ms
    budget, which trips the post-attempt deadline check that predated the
    fix, so it passed on the buggy code too and protected nothing.

    The clock is fake, so the construction is immune to machine load (this
    box runs many concurrent workers): ``sleep(d)`` advances the clock by
    exactly d, matching real ``time.sleep`` semantics (PEP 475 retries
    signal-interrupted sleeps, so a real sleep never returns early).
    Arithmetic: budget 40ms (the constant the original fix was reviewed
    against); attempt 1 costs a modeled 5ms, ending UNDER budget at t=5ms;
    remaining = 35ms < FLEET_JOURNAL_BUSY_BACKOFF_S (50ms), so the backoff
    sleep consumes exactly the remaining budget and lands ON the deadline at
    t=40ms; the post-sleep re-check must fire. The outcome is independent of
    the 5ms choice: any attempt cost in (0, 40ms) leaves a remaining under
    50ms, so the sleep always lands on the deadline — the only premise is
    "attempt 1 finishes under budget". Sanity check against a known value:
    the real-timed reproduction of this exact shape (25ms first attempt
    against the 40ms budget) finished in 43ms with "busy after 1 attempts".
    """
    monkeypatch.setattr(journal, "JOURNAL_READER_RETRY_BUDGET_S", 0.04)
    clock = [100.0]  # arbitrary epoch; only deltas matter
    sleeps: list[float] = []
    calls: list[float] = []

    def fake_monotonic() -> float:
        return clock[0]

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    def read_once() -> tuple[object, str | None]:
        calls.append(clock[0])
        clock[0] += 0.005  # attempt completes under the 40ms budget
        return None, controllers._BUSY_ERROR

    monkeypatch.setattr(controllers.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(controllers.time, "sleep", fake_sleep)

    value, error = controllers._retry_journal_busy(read_once)

    assert value is None
    assert error is not None
    assert error.startswith("busy after 1 attempts")
    assert calls == [100.0]  # no second attempt was started
    assert sleeps == [pytest.approx(0.035)]  # min(50ms backoff, 35ms remaining)


def test_transient_lock_probe_busy_then_live(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Hide the lock file until the fleet probe sees busy, then restore it."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    waiter = _arm_listener(root, "alice", nonce)
    lock_path = _lease_lock_path(root, "alice", nonce)
    hidden = lock_path.with_name(lock_path.name + ".hidden")
    busy_seen = threading.Event()
    original_probe = controllers._lock_liveness_once

    def probe_observing_busy(
        project_root: Path, label: str, probe_nonce: str
    ) -> tuple[bool | None, str | None]:
        value, error = original_probe(project_root, label, probe_nonce)
        if error == controllers._BUSY_ERROR:
            busy_seen.set()
        return value, error

    monkeypatch.setattr(controllers, "_lock_liveness_once", probe_observing_busy)
    lock_path.rename(hidden)
    assert (
        wake.lease_holder_alive(root, controller_label="alice", lease_nonce=nonce)
        is None
    )
    result: dict[str, object] = {}

    def run_tool() -> None:
        result["code"], result["text"] = _run(["--json"])

    runner = threading.Thread(target=run_tool)
    runner.start()
    try:
        assert busy_seen.wait(timeout=5), "lock probe never observed busy"
        hidden.rename(lock_path)
        runner.join(timeout=10)
    finally:
        if hidden.exists() and not lock_path.exists():
            hidden.rename(lock_path)
        if runner.is_alive():
            runner.join(timeout=5)
        waiter.close()
        holder.close()
    assert runner.is_alive() is False
    assert result.get("code") == 0
    payload = json.loads(str(result["text"]))
    row = _row_for(payload, "alice")
    assert row["project"] == "namedproj"
    assert row["state"] in {"live", "live-overdue"}
    assert row["bucket"] != "unknown"
    assert row["retire_command"] is None
    reason = row.get("unknown_reason") or ""
    assert "busy after" not in reason
    _assert_no_live_row_carries_retire(payload)
    del registered
    del nonce


def test_permanently_busy_lock_reports_retry_exhausted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A lock path that never reappears must terminate with retry-exhausted."""
    _isolate(monkeypatch, tmp_path)
    root = _git_project(tmp_path, "namedproj")
    registered, holder, nonce = _hold_registered_lease(root, "alice", "alice-nonce")
    lock_path = _lease_lock_path(root, "alice", nonce)
    hidden = lock_path.with_name(lock_path.name + ".hidden")
    lock_path.rename(hidden)
    try:
        started = time.monotonic()
        json_code, json_text = _run(["--json"])
        elapsed = time.monotonic() - started
        assert json_code == 0
        assert elapsed < 2.0
        payload = json.loads(json_text)
        row = _row_for(payload, "alice")
        assert row["project"] == "namedproj"
        assert row["label"] == "alice"
        assert row["state"] == "unknown"
        assert row["bucket"] == "unknown"
        assert row["retire_command"] is None
        reason = row["unknown_reason"] or ""
        match = re.search(
            r"busy after (\d+) attempts over (\d+)ms",
            reason,
        )
        assert match is not None, reason
        assert int(match.group(1)) == controllers.FLEET_JOURNAL_BUSY_ATTEMPTS
        assert int(match.group(2)) >= 1
        assert "PermissionError" not in reason
        assert "JournalBusy" not in reason.split(" at ", 1)[0]
        assert "retirement refused" in reason
        _assert_no_live_row_carries_retire(payload)
    finally:
        if hidden.exists() and not lock_path.exists():
            hidden.rename(lock_path)
        holder.close()
    del registered
    del nonce
