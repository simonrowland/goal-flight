#!/usr/bin/env python3
"""Resume wiring for every worker CLI, not just Codex."""

from __future__ import annotations

import contextlib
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
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_dispatch as D  # noqa: E402
import goalflight_engine_sessions as E  # noqa: E402
import goalflight_journal as J  # noqa: E402
import goalflight_ledger as L  # noqa: E402
import goalflight_messages as M  # noqa: E402
import goalflight_status as S  # noqa: E402


GROK_SESSION = "00000000-0000-4000-8000-000000000034"
KIMI_SESSION = "session_00000000-0000-4000-8000-000000000027"
CURSOR_SESSION = "00000000000000000000000000000002"
CLAUDE_SESSION = "00000000-0000-4000-8000-000000000031"
CURSOR_SESSION_UUID = "00000000-0000-4000-8000-000000000032"
PRIOR_CURSOR_SESSION = "00000000-0000-4000-8000-000000000035"


pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="worker-CLI resume is local POSIX-only",
)


@pytest.fixture(autouse=True)
def _isolated_state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    state = tmp_path / "state"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_WAIT_S", "0")
    monkeypatch.setenv("GOALFLIGHT_DISABLE_NUDGES", "1")


def _write_parent(
    tmp_path: Path,
    *,
    dispatch_id: str,
    agent: str,
    engine: str,
    session_id: str | None,
    state: str = "blocked",
) -> dict:
    status_path = tmp_path / f"{dispatch_id}.status.json"
    record = {
        "schema": L.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": agent,
        "engine": engine,
        "shape": "bash",
        "account": "default",
        "transport": "dispatch",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "status_path": str(status_path),
        "state": state,
        "terminal_state": "blocked" if state == "blocked" else "unknown",
        "started_at": L.utc_now(),
        "task_ids": ["t-288"],
    }
    if session_id is not None:
        record["engine_session_id"] = session_id
    L.write_record(record)
    return record


def _grok_args(**overrides):
    base = dict(
        agent="grok-code",
        cwd="/tmp/x",
        model=None,
        os_sandbox=None,
        read_only=False,
        parent_dispatch_id=None,
        engine_session_id=None,
        codex_session_id=None,
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def test_claude_resume_publication_uses_recorded_handle_without_seat_directory(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "claude-publication-parent"
    child_id = "claude-publication-child"
    _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="claude",
        engine="claude",
        session_id=CLAUDE_SESSION,
        state="complete",
    )
    args = SimpleNamespace(
        agent="claude",
        parent_dispatch_id=parent_id,
        dispatch_id=child_id,
        engine_session_id=CLAUDE_SESSION,
    )
    monkeypatch.setattr(
        D,
        "_seat_session_dir",
        lambda *_args: pytest.fail("Claude has no seat-scoped session directory"),
    )

    with D._resume_publication_lock(args):
        L.write_record(
            {
                "schema": L.SCHEMA,
                "dispatch_id": child_id,
                "parent_dispatch_id": parent_id,
                "agent": "claude",
                "engine": "claude",
                "engine_session_id": CLAUDE_SESSION,
                "state": "waiting_capacity",
                "worker_pid": None,
                "project_root": str(tmp_path),
            }
        )

    child = L.read_record(child_id)
    assert child is not None
    assert child["parent_dispatch_id"] == parent_id
    assert child["engine_session_id"] == CLAUDE_SESSION


def test_grok_resume_publication_rebuilds_journal_only_source(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(
        ["git", "init", "-b", "main"], cwd=repo, check=True,
        capture_output=True,
    )
    parent_id = "grok-journal-only-parent"
    authority = J.Journal.create(repo)
    prepared = authority.prepare_attempt(
        parent_id, engine="grok", effective_account="seat"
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
        worker_instance={"pid": 2147483647, "start_token": "dead-session-worker"},
    ).committed
    resume_fields = {
        "agent": "grok-code",
        "engine": "grok",
        "account": "seat",
        "effective_account": "seat",
        "engine_session_id": GROK_SESSION,
        "worker_cwd": str(repo),
        "worktree_path": str(repo),
    }
    assert authority.update_attempt_resume_metadata(parent_id, resume_fields).committed
    assert authority.commit_terminal(
        started.value.attempt_id,
        terminal_state="boot_orphaned",
        observation={"reason": "boot_orphaned", "worker_still_alive": False},
    ).committed
    session_dir = tmp_path / "grok-session"
    session_dir.mkdir()
    monkeypatch.chdir(repo)
    monkeypatch.setattr(D, "_seat_session_dir", lambda *_args: session_dir)
    args = SimpleNamespace(
        agent="grok-code",
        engine="grok",
        parent_dispatch_id=parent_id,
        dispatch_id="grok-journal-only-child",
        engine_session_id=GROK_SESSION,
        cwd=str(repo),
        project_root=str(repo),
    )

    with D._resume_publication_lock(args):
        assert L.read_record(parent_id) is None

    assert L.read_record(parent_id) is None


def test_codex_resume_publication_cannot_race_reaper_resume_lock(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "codex-publication-parent"
    child_id = "codex-publication-child"
    home = D._codex_dispatch_homes_dir() / parent_id
    home.mkdir(parents=True)
    L.write_record({
        "schema": L.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "codex",
        "engine": "codex",
        "codex_session_id": GROK_SESSION,
        "codex_home": str(home),
        "codex_home_owner_dispatch_id": parent_id,
        "state": "complete",
        "worker_pid": None,
        "project_root": str(tmp_path),
    })
    rollout = home / "sessions" / f"rollout-2026-10-01T00-00-00-{GROK_SESSION}.jsonl"
    rollout.parent.mkdir(parents=True)
    rollout.write_bytes(b"resume source")
    args = SimpleNamespace(
        agent="codex",
        parent_dispatch_id=parent_id,
        dispatch_id=child_id,
        codex_session_id=GROK_SESSION,
        codex_resume_home=str(home),
        codex_home_owner_dispatch_id=parent_id,
    )
    attempted = threading.Event()
    published = threading.Event()
    errors: list[BaseException] = []

    def publish_resume_row() -> None:
        try:
            attempted.set()
            with D._resume_publication_lock(args):
                L.write_record({
                    "schema": L.SCHEMA,
                    "dispatch_id": child_id,
                    "agent": "codex",
                    "engine": "codex",
                    "parent_dispatch_id": parent_id,
                    "codex_session_id": GROK_SESSION,
                    "codex_home": str(home),
                    "codex_home_owner_dispatch_id": parent_id,
                    "state": "waiting_capacity",
                    "worker_pid": None,
                    "project_root": str(tmp_path),
                })
                published.set()
        except BaseException as exc:
            errors.append(exc)

    # The reaper uses the same path returned by codex_resume_lock_path(). A
    # resume cannot publish the row that names this home until final checks end.
    with D._codex_resume_lock(home, GROK_SESSION):
        thread = threading.Thread(target=publish_resume_row)
        thread.start()
        assert attempted.wait(timeout=2)
        assert not published.wait(timeout=0.05)
        assert L.read_record(child_id) is None
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert not errors, errors
    assert published.is_set()
    child = L.read_record(child_id)
    assert child is not None
    assert child["codex_home"] == str(home)
    assert child["codex_home_owner_dispatch_id"] == parent_id


def test_codex_resume_publication_refuses_reaped_home(
    tmp_path: Path,
) -> None:
    parent_id = "codex-reaped-home-parent"
    home = D._codex_dispatch_homes_dir() / parent_id
    L.write_record({
        "schema": L.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "codex",
        "engine": "codex",
        "codex_session_id": GROK_SESSION,
        "codex_home": str(home),
        "codex_home_owner_dispatch_id": parent_id,
        "state": "complete",
        "worker_pid": None,
        "project_root": str(tmp_path),
    })
    args = SimpleNamespace(
        agent="codex", parent_dispatch_id=parent_id,
        dispatch_id="codex-reaped-home-child",
        codex_session_id=GROK_SESSION, codex_resume_home=str(home),
        codex_home_owner_dispatch_id=parent_id,
    )

    with pytest.raises(D.DispatchUsageError, match="resume home was reaped"):
        with D._resume_publication_lock(args):
            pytest.fail("a missing source home must not publish a resume row")


def test_fork_policy_is_reuse() -> None:
    assert E.RESUME_FORK_POLICY == "reuse"
    assert "grok" in E.FORK_CAPABLE
    assert "claude" in E.FORK_CAPABLE


def test_session_argv_never_forks_or_continues() -> None:
    grok_resume = E.session_argv("grok", GROK_SESSION, resume=True)
    grok_new = E.session_argv("grok", GROK_SESSION, resume=False)
    claude_resume = E.session_argv("claude", CLAUDE_SESSION, resume=True)
    for argv in (grok_resume, grok_new, claude_resume):
        joined = " ".join(argv)
        assert "--fork-session" not in argv
        assert "--continue" not in argv
        assert "-c" not in argv
        assert joined
    assert grok_resume == ["--resume", GROK_SESSION]
    assert grok_new == ["--session-id", GROK_SESSION]
    assert E.session_argv("moonshot", KIMI_SESSION, resume=True) == [
        "-S",
        KIMI_SESSION,
    ]
    assert E.session_argv("cursor", CURSOR_SESSION, resume=True) == [
        "--resume",
        CURSOR_SESSION,
    ]


def test_grok_launch_assigns_session_id_without_parent() -> None:
    assert D.GROK_BACKGROUND_WAIT_TIMEOUT_S == 86400
    prompt = "/tmp/p.md"
    args = _grok_args(engine_session_id=GROK_SESSION)
    argv, stdin_path = D.build_worker(args, prompt, [])
    assert argv[:5] == [
        "grok",
        "--background-wait-timeout",
        "86400",
        "--prompt-file",
        prompt,
    ]
    assert "--session-id" in argv
    assert argv[argv.index("--session-id") + 1] == GROK_SESSION
    assert "--resume" not in argv
    assert "--fork-session" not in argv
    assert stdin_path is None


def test_grok_background_task_preamble_is_grok_only() -> None:
    instruction = (
        "Before your final !COMPLETE or !BLOCKED marker, stop any background "
        "task you started; a background task left running keeps your session "
        "and seat alive."
    )
    assert instruction in D._worker_prompt_preamble("grok-code")
    assert instruction in D._worker_prompt_preamble("grok-research")
    assert instruction not in D._worker_prompt_preamble("codex")
    assert instruction not in D._worker_prompt_preamble("moonshot")


def test_grok_resume_argv_reuses_handle() -> None:
    prompt = "/tmp/p.md"
    args = _grok_args(
        engine_session_id=GROK_SESSION,
        parent_dispatch_id="parent-dispatch",
    )
    argv, _ = D.build_worker(args, prompt, [])
    assert argv[argv.index("--background-wait-timeout") + 1] == str(
        D.GROK_BACKGROUND_WAIT_TIMEOUT_S
    )
    assert argv[argv.index("--resume") + 1] == GROK_SESSION
    assert "--session-id" not in argv
    assert "--fork-session" not in argv


def test_kimi_resume_argv_passes_dash_s(tmp_path: Path) -> None:
    prompt = tmp_path / "p.md"
    prompt.write_text("continue\n", encoding="utf-8")
    args = SimpleNamespace(
        agent="moonshot",
        cwd="/tmp/x",
        model=None,
        parent_dispatch_id="parent-dispatch",
        engine_session_id=KIMI_SESSION,
        codex_session_id=None,
    )
    argv, _ = D.build_worker(args, str(prompt), [])
    assert "--background-wait-timeout" not in argv
    assert "-S" in argv
    assert argv[argv.index("-S") + 1] == KIMI_SESSION


def test_cursor_and_claude_resume_argv() -> None:
    prompt = "/tmp/p.md"
    cursor = SimpleNamespace(
        agent="cursor-agent",
        cwd="/tmp/x",
        model=None,
        parent_dispatch_id="parent",
        engine_session_id=CURSOR_SESSION,
        codex_session_id=None,
    )
    argv, stdin_path = D.build_worker(cursor, prompt, [])
    assert argv[0] == "cursor-agent"
    assert argv[argv.index("--resume") + 1] == CURSOR_SESSION
    assert "--force" in argv
    assert "--trust" in argv
    assert stdin_path == prompt

    claude = SimpleNamespace(
        agent="claude",
        cwd="/tmp/x",
        model=None,
        parent_dispatch_id="parent",
        engine_session_id=CLAUDE_SESSION,
        codex_session_id=None,
    )
    argv, stdin_path = D.build_worker(claude, prompt, [])
    assert argv[0] == "claude"
    assert argv[argv.index("--resume") + 1] == CLAUDE_SESSION
    assert "--fork-session" not in argv
    assert stdin_path == prompt


def test_resume_refuses_grok_without_recorded_handle(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent_id = "grok-no-handle"
    _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=None,
    )
    prompt = tmp_path / "brief.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_a, **_k: pytest.fail("missing handle must not allocate a child"),
    )
    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])
    assert rc == 64
    assert capsys.readouterr().err == (
        "goalflight_dispatch: dispatch grok-no-handle has no recorded "
        "grok session handle\n"
    )


def test_resume_refuses_parent_missing_project_root_before_side_effects(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "grok-missing-project-root"
    record = _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
    )
    record.pop("project_root")
    L.write_record(record)
    prompt = tmp_path / "missing-root.md"
    prompt.write_text("Continue the existing worker.\n", encoding="utf-8")
    child_id = "grok-missing-project-root-child"
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(D, "_validate_before_side_effects", lambda *_args: {})

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64
    assert "missing a project root" in capsys.readouterr().err
    assert not L.record_path(child_id).exists()
    assert not (
        D._dispatch_base_dir() / ".dispatch-ids" / f"{child_id}.json"
    ).exists()


def test_resume_refuses_invalid_parent_project_root_before_side_effects(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "grok-invalid-project-root"
    record = _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
    )
    record["project_root"] = str(tmp_path / "gone")
    L.write_record(record)
    prompt = tmp_path / "invalid-root.md"
    prompt.write_text("Continue the existing worker.\n", encoding="utf-8")
    child_id = "grok-invalid-project-root-child"
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(D, "_validate_before_side_effects", lambda *_args: {})

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64
    err = capsys.readouterr().err
    assert f"parent project_root {tmp_path / 'gone'}" in err
    assert "missing or invalid" in err
    assert not L.record_path(child_id).exists()


def test_resume_verb_passes_grok_lineage(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "grok-parent"
    _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
    )
    prompt = tmp_path / "brief.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda agent: f"{agent}-child",
    )
    monkeypatch.setattr(D, "_select_healthy_grok_account", lambda **_kwargs: None)
    monkeypatch.setattr(D, "_resolve_launch_account_env", lambda _args: {})
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )
    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0
    launch = captured[0]
    assert launch[launch.index("--agent") + 1] == "grok-code"
    assert launch[launch.index("--parent-dispatch-id") + 1] == parent_id
    assert launch[launch.index("--engine-session-id") + 1] == GROK_SESSION
    assert "--unregistered-forced" in launch
    assert "--fork-session" not in launch
    assert "--codex-resume-home" not in launch


def test_resume_honors_explicit_grok_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "grok-quota-parent"
    worktree = tmp_path / "b-0001"
    worktree.mkdir()
    record = _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
        state="quota_exhausted",
    )
    record.update(
        {
            "worker_cwd": str(worktree),
            "effective_account": "000002",
            "account": "000002",
            "terminal_state": "quota_exhausted",
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--cwd",
                str(worktree),
                "--worktree",
                "HEAD",
                "--account",
                "000002",
            ],
        }
    )
    L.write_record(record)
    prompt = tmp_path / "brief.md"
    prompt.write_text("continue on a live seat.\n", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda agent: f"{agent}-child",
    )
    monkeypatch.setattr(D, "_resolve_launch_account_env", lambda _args: {})
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )
    assert (
        D._cmd_resume(
            [
                parent_id,
                "--prompt-file",
                str(prompt),
                "--unregistered-forced",
                "--account",
                "000003",
            ]
        )
        == 0
    )
    launch = captured[0]
    assert launch[launch.index("--account") + 1] == "000003"
    assert "--worktree" not in launch
    assert Path(launch[launch.index("--cwd") + 1]).resolve() == worktree.resolve()


def test_grok_default_selection_skips_recently_exhausted_seat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    accounts = tmp_path / "home" / ".goal-flight" / "accounts"
    for name in ("000002", "000003"):
        (accounts / name / "grok").mkdir(parents=True)
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": "grok-dead-seat",
            "agent": "grok-code",
            "engine": "grok",
            "effective_account": "000002",
            "state": "quota_exhausted",
            "terminal_state": "quota_exhausted",
            "reset_at": "2033-09-07T02:18:00+00:00",
            "started_at": L.utc_now(),
        }
    )
    calls: list[set[str] | None] = []

    def select_seat(*, exclude=None):
        calls.append(exclude)
        return "000003" if exclude == {"000002"} else "000002"

    monkeypatch.setattr("grok_seats.select_seat", select_seat)
    monkeypatch.setattr("grok_seats.load_states", lambda: None)
    args = _grok_args(account=None)
    assert D.grok_selected_account(args) == "000003"
    assert calls == [None, {"000002"}]


def test_grok_default_selection_refuses_when_the_only_usable_seat_is_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import grok_seats

    calls: list[set[str] | None] = []

    def select_seat(*, exclude=None):
        calls.append(exclude)
        if exclude == {"000002"}:
            raise grok_seats.NoUsableSeat("no usable grok seat")
        return "000002"

    monkeypatch.setattr(grok_seats, "select_seat", select_seat)
    monkeypatch.setattr(grok_seats, "load_states", lambda: None)
    monkeypatch.setattr(D, "_account_quota_blocked", lambda *_args, **_kwargs: True)

    with pytest.raises(D.DispatchUsageError, match="no usable grok seat"):
        D.grok_selected_account(_grok_args(account=None))
    assert calls == [None, {"000002"}]


def test_grok_default_selection_refuses_when_no_seat_is_usable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import grok_seats

    def no_usable_seat(**_kwargs):
        raise grok_seats.NoUsableSeat("no usable grok seat")

    monkeypatch.setattr(grok_seats, "select_seat", no_usable_seat)
    with pytest.raises(D.DispatchUsageError, match="no usable grok seat"):
        D.grok_selected_account(_grok_args(account=None))


def test_unpinned_codex_host_fallback_records_labelled_host(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """All-walled / unselectable managed seats must bill a labelled host, not None."""
    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=lambda *_args, **_kwargs: (None, None)
        ),
    )
    home, account = D.resolve_codex_home(tmp_path, None, "walled-fleet")
    assert home is None
    assert account == "host"
    err = capsys.readouterr().err
    assert "billing host" in err
    assert "walled" in err or "discovery failed" in err


def test_codex_seat_api_absent_does_not_label_a_host_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """None still means we did not look; that is not a measured host fallback."""
    monkeypatch.setattr(D, "_codex_seat_api", lambda: None)
    assert D.resolve_codex_home(tmp_path, None, "no-lib") == (None, None)


def test_resume_refuses_live_grok_source(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "live-grok"
    record = _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
        state="running",
    )
    record.update(
        {
            "worker_pid": 43210,
            "worker_identity": {
                "pid": 43210,
                "lstart": "Mon Jul 28 12:00:00 2026",
                "comm": "grok",
            },
        }
    )
    L.write_record(record)
    prompt = tmp_path / "brief.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    monkeypatch.setattr(L, "identity_matches", lambda _record: (True, "live"))
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_a, **_k: pytest.fail("live-source refusal must not allocate"),
    )
    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])
    assert rc == 64
    error = capsys.readouterr().err
    assert "dispatch live-grok is still live" in error
    assert "--replace-wedged" in error
    assert "idle_seconds=" in error
    assert "child_count=" in error


def test_kimi_harvest_never_guesses_among_many(tmp_path: Path) -> None:
    home = tmp_path / "home"
    work = tmp_path / "repo"
    work.mkdir()
    index = home / ".kimi-code" / "session_index.jsonl"
    index.parent.mkdir(parents=True)
    rows = [
        {
            "sessionId": "session_00000000-0000-4000-8000-000000000033",
            "workDir": str(work),
            "sessionDir": str(home / "s1"),
        },
        {
            "sessionId": "session_00000000-0000-4000-8000-000000000026",
            "workDir": str(work),
            "sessionDir": str(home / "s2"),
        },
    ]
    index.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    assert E.harvest_kimi_session_id(home, work) is None


def test_kimi_harvest_returns_sole_match(tmp_path: Path) -> None:
    home = tmp_path / "home"
    work = tmp_path / "repo"
    work.mkdir()
    index = home / ".kimi-code" / "session_index.jsonl"
    index.parent.mkdir(parents=True)
    handle = "session_00000000-0000-4000-8000-000000000033"
    index.write_text(
        json.dumps(
            {
                "sessionId": handle,
                "workDir": str(work),
                "sessionDir": str(home / "s1"),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    assert E.harvest_kimi_session_id(home, work) == handle


def test_footer_parser_reads_kimi_dash_s() -> None:
    assert (
        E.parse_resume_footer_handle(
            "To resume this session: kimi -S session_00000000-0000-4000-8000-000000000033"
        )
        == "session_00000000-0000-4000-8000-000000000033"
    )


def test_ensure_assigned_names_grok_uuid() -> None:
    args = _grok_args()
    assigned = D._ensure_assigned_engine_session(args)
    assert assigned is not None
    assert E.valid_session_id("grok", assigned) == assigned
    assert args.engine_session_id == assigned


def test_ensure_assigned_does_not_invent_kimi_handle() -> None:
    args = SimpleNamespace(
        agent="moonshot",
        parent_dispatch_id=None,
        engine_session_id=None,
        codex_session_id=None,
    )
    assert D._ensure_assigned_engine_session(args) is None


def test_resume_refuses_unsupported_engine(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "custom-parent"
    _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="custom",
        engine="custom",
        session_id=GROK_SESSION,
    )
    prompt = tmp_path / "brief.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])
    assert rc == 64
    err = capsys.readouterr().err
    assert "is not a resumable worker CLI" in err
    assert parent_id in err


DISPATCH_PY = ROOT / "scripts" / "goalflight_dispatch.py"


def _isolated_env(tmp_path: Path, home: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["HOME"] = str(home)
    gitconfig = tmp_path / "gitconfig"
    gitconfig.write_text(
        "[user]\n"
        "\tname = Goal Flight Test\n"
        "\temail = goalflight-test@example.invalid\n",
        encoding="utf-8",
    )
    env["GIT_CONFIG_GLOBAL"] = str(gitconfig)
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env.pop("GIT_CONFIG_COUNT", None)
    env.pop("GIT_CONFIG_PARAMETERS", None)
    for key in (
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
    ):
        env.pop(key, None)
    env["GOALFLIGHT_STATE_DIR"] = str(tmp_path / "state")
    env["GOALFLIGHT_DISPATCH_DIR"] = str(tmp_path / "dispatch")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp_path / "journals")
    env["GOALFLIGHT_WAKE_LEDGER"] = str(tmp_path / "wake-ledger")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp_path / "wake-ledger")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp_path / "messages")
    env["GOALFLIGHT_TASK_STORE"] = str(tmp_path / "tasks")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp_path / "tasks")
    env["GOALFLIGHT_PIDFILE_DIR"] = str(tmp_path / "pids")
    env["GOALFLIGHT_CAPACITY_CONF"] = os.devnull
    env.pop("GOALFLIGHT_STEER_FILE", None)
    env.pop("GROK_HOME", None)
    return env


def test_grok_launch_then_resume_reuses_assigned_handle(tmp_path: Path) -> None:
    home = tmp_path / "home"
    seat = home / ".goal-flight" / "accounts" / "seat" / "grok"
    (seat / ".grok").mkdir(parents=True)
    (seat / ".grok" / "config.toml").write_text(
        '[cli]\n\n[ui]\npermission_mode = "always-approve"\n',
        encoding="utf-8",
    )
    (seat / ".grok" / "auth.json").write_text("{}\n", encoding="utf-8")
    prompt = tmp_path / "brief.md"
    prompt.write_text("COMPLETE: first turn\n", encoding="utf-8")
    resume_prompt = tmp_path / "resume.md"
    resume_prompt.write_text("COMPLETE: resumed turn\n", encoding="utf-8")
    spawn_log = tmp_path / "grok-argv.log"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_grok = fake_bin / "grok"
    fake_grok.write_text(
        "#!/bin/sh\n"
        'printf \'%s\\n\' "$*" >> "$GROK_SPAWN_LOG"\n'
        "exit 0\n",
        encoding="utf-8",
    )
    fake_grok.chmod(0o755)
    env = _isolated_env(tmp_path, home)
    env["PATH"] = f"{fake_bin}{os.pathsep}{env.get('PATH', '')}"
    env["GROK_SPAWN_LOG"] = str(spawn_log)

    first = subprocess.run(
        [
            sys.executable,
            str(DISPATCH_PY),
            "--agent",
            "grok-code",
            "--unregistered-forced",
            "--account",
            "seat",
            "--prompt-file",
            str(prompt),
            "--in-place",
            "--cwd",
            str(tmp_path),
            "--foreground",
            "--dispatch-id",
            "grok-first",
            "--max-idle-secs",
            "2",
            "--poll-secs",
            "0.1",
        ],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert spawn_log.is_file(), first.stderr
    first_argv = spawn_log.read_text(encoding="utf-8").strip().splitlines()[0]
    assert "--session-id" in first_argv
    assert "--resume" not in first_argv
    assert "--fork-session" not in first_argv
    session_id = first_argv.split("--session-id", 1)[1].split()[0]
    assert E.valid_session_id("grok", session_id) == session_id
    session = D._seat_session_dir("seat", "grok", str(tmp_path), session_id)
    assert session is not None
    session.mkdir(parents=True)
    (session / "summary.json").write_text("{}", encoding="utf-8")
    (session / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")
    ledger_path = tmp_path / "state" / "runs.d" / "grok-first.json"
    if not ledger_path.is_file():
        found = list((tmp_path / "state").rglob("grok-first.json"))
        assert found, first.stderr + first.stdout
        ledger_path = found[0]
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert ledger.get("engine_session_id") == session_id

    spawn_log.write_text("", encoding="utf-8")
    resumed = subprocess.run(
        [
            sys.executable,
            str(DISPATCH_PY),
            "resume",
            "grok-first",
            "--prompt-file",
            str(resume_prompt),
            "--unregistered-forced",
        ],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    # Child is detached by default; wait briefly for the fake grok spawn.
    deadline = time.time() + 8
    resume_argv = ""
    while time.time() < deadline:
        if spawn_log.is_file() and spawn_log.stat().st_size:
            resume_argv = spawn_log.read_text(encoding="utf-8")
            if "--resume" in resume_argv:
                break
        time.sleep(0.1)
    assert "--resume" in resume_argv, resumed.stderr + resumed.stdout
    assert session_id in resume_argv
    assert "--fork-session" not in resume_argv
    assert "--session-id" not in resume_argv


def test_grok_resume_with_missing_session_directory_exits_64(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "goalflight-test@example.invalid"],
        cwd=repo,
        check=True,
    )
    subprocess.run(["git", "config", "user.name", "Goal Flight Test"], cwd=repo, check=True)
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "add", "tracked.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "base"], cwd=repo, check=True, capture_output=True)

    parent_id = "grok-missing-session-parent"
    record = _write_parent(
        tmp_path,
        dispatch_id=parent_id,
        agent="grok-code",
        engine="grok",
        session_id=GROK_SESSION,
        state="complete",
    )
    record.update(
        project_root=str(repo),
        worker_cwd=str(repo),
        account="seat",
        effective_account="seat",
        terminal_state="complete",
    )
    L.write_record(record)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue the recorded session.\n", encoding="utf-8")
    account_home = Path(os.environ["HOME"]) / ".goal-flight" / "accounts" / "seat" / "grok" / ".grok"
    account_home.mkdir(parents=True)
    (account_home / "config.toml").write_text(
        '[cli]\n\n[ui]\npermission_mode = "always-approve"\n', encoding="utf-8"
    )
    (account_home / "auth.json").write_text("{}\n", encoding="utf-8")
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_grok = fake_bin / "grok"
    fake_grok.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_grok.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setattr(D, "_resolve_launch_account_env", lambda _args: {})

    result = D.main(
        [
            "--agent", "grok-code",
            "--shape", "bash",
            "--unregistered-forced",
            "--account", "seat",
            "--prompt-file", str(prompt),
            "--in-place",
            "--cwd", str(repo),
            "--foreground",
            "--dispatch-id", "grok-missing-session-child",
            "--parent-dispatch-id", parent_id,
            "--engine-session-id", GROK_SESSION,
        ]
    )

    assert result == 64
    assert "resume source no longer exists" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# cursor session harvest (b-338)
#
# Cursor was the only engine in the fleet that could not be resumed at all, so
# every cursor worker that hit a wall or stopped to ask cost a full redispatch.
# It was not a cursor limitation: measured 2026-09-06, `~/.cursor/acp-sessions`
# held 238 sessions and none had a pooled-seat cwd, while the dispatch that had
# just run left its transcript under `~/.cursor/projects/<encoded cwd>/
# agent-transcripts/<id>/`. We were looking at the wrong tree.
# ---------------------------------------------------------------------------


def _seed_cursor_transcript(
    home: Path, work_dir: Path, session_id: str, *, mtime: float | None = None
) -> Path:
    encoded = str(work_dir).lstrip("/").replace("/", "-")
    entry = home / ".cursor" / "projects" / encoded / "agent-transcripts" / session_id
    entry.mkdir(parents=True)
    (entry / f"{session_id}.jsonl").write_text('{"role":"user"}\n', encoding="utf-8")
    if mtime is not None:
        os.utime(entry, (mtime, mtime))
    return entry


def test_cursor_handle_is_harvested_from_the_projects_tree(tmp_path: Path) -> None:
    home = tmp_path / "home"
    work = Path("/Users/x/Repos/proj/worktrees/label/s-1")
    _seed_cursor_transcript(home, work, CURSOR_SESSION_UUID)
    assert (
        E.harvest_cursor_session_id(home, work) == CURSOR_SESSION_UUID
    )


def test_cursor_harvest_is_bounded_to_this_dispatchs_run(tmp_path: Path) -> None:
    """Pooled seats accumulate one transcript per dispatch that used them.

    Without the window this returns None forever after the second dispatch --
    correctly refusing to guess, but never resumable either.
    """
    home = tmp_path / "home"
    work = Path("/Users/x/Repos/proj/worktrees/label/s-1")
    now = time.time()
    _seed_cursor_transcript(home, work, PRIOR_CURSOR_SESSION, mtime=now - 86400)
    _seed_cursor_transcript(home, work, CURSOR_SESSION_UUID, mtime=now)

    assert E.harvest_cursor_session_id(home, work) is None, (
        "unbounded, two candidates must refuse rather than pick one"
    )
    assert (
        E.harvest_cursor_session_id(home, work, after_mtime=now - 3600)
        == CURSOR_SESSION_UUID
    ), "the window must select this run's transcript"


def test_cursor_harvest_refuses_a_path_it_cannot_encode(tmp_path: Path) -> None:
    """Cursor truncates a long cwd and appends a hash we cannot reconstruct.

    An absent directory is an unknown, and must not become a guess.
    """
    home = tmp_path / "home"
    (home / ".cursor" / "projects").mkdir(parents=True)
    assert E.harvest_cursor_session_id(home, Path("/some/never/used/path")) is None


def test_cursor_harvest_ignores_a_directory_that_is_not_a_handle(tmp_path: Path) -> None:
    home = tmp_path / "home"
    work = Path("/Users/x/Repos/proj/worktrees/label/s-1")
    encoded = str(work).lstrip("/").replace("/", "-")
    root = home / ".cursor" / "projects" / encoded / "agent-transcripts"
    root.mkdir(parents=True)
    (root / "not-a-session-id").mkdir()
    assert E.harvest_cursor_session_id(home, work) is None


# ---------------------------------------------------------------------------
# the worker's cwd is not the project root (t-288)
#
# Every engine keys its session store by the directory the worker ran in. For a
# seat dispatch that is the worktree, so harvesting with the PROJECT ROOT looks
# somewhere the session never was and the worker silently loses its resumable
# handle. This was fixed for cursor and left unfixed for the others; a reviewer
# caught the missed half.
# ---------------------------------------------------------------------------


SEAT_CWD = Path("/Users/x/Repos/proj/worktrees/label/s-3")
PROJECT_ROOT = Path("/Users/x/Repos/proj")


def test_grok_handle_is_lost_when_harvested_at_the_project_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    import urllib.parse

    d = (home / ".grok" / "sessions"
         / urllib.parse.quote(str(SEAT_CWD), safe="") / GROK_SESSION)
    d.mkdir(parents=True)
    (d / "chat_history.jsonl").write_text("{}\n", encoding="utf-8")

    assert E.harvest_grok_session_id(home, SEAT_CWD) == GROK_SESSION
    assert E.harvest_grok_session_id(home, PROJECT_ROOT) is None, (
        "the project root is a different directory; it must not resolve, and "
        "passing it is what loses the handle"
    )


def test_kimi_handle_is_lost_when_harvested_at_the_project_root(tmp_path: Path) -> None:
    home = tmp_path / "home"
    sess = home / ".kimi-code" / "sessions" / KIMI_SESSION
    sess.mkdir(parents=True)
    index = home / ".kimi-code" / "session_index.jsonl"
    index.write_text(
        json.dumps({"workDir": str(SEAT_CWD), "sessionId": KIMI_SESSION,
                    "sessionDir": str(sess)}) + "\n",
        encoding="utf-8",
    )

    assert E.harvest_kimi_session_id(home, SEAT_CWD) == KIMI_SESSION
    assert E.harvest_kimi_session_id(home, PROJECT_ROOT) is None, (
        "the index matches on an exact workDir; the project root never matches"
    )


def test_the_watcher_prefers_the_worker_cwd_for_every_engine() -> None:
    """Pin the WIRING, not just the harvesters.

    The harvesters were always correct; the bug was the caller handing them the
    project root. This asserts the preference is applied once, before the
    per-engine branches, so a new engine cannot inherit the old defect.
    """
    src = (ROOT / "scripts" / "goalflight_watch.py").read_text(encoding="utf-8")
    block = src.split('if engine_session_id is None and resume_engine in')[1]
    head = block.split('if resume_engine == "moonshot"')[0]
    assert 'worker_cwd = getattr(args, "worker_cwd", None)' in head, head[:400]
    assert "Path(worker_cwd)" in head, "the worker cwd must win over project_root"


WEDGED_SESSION_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
WEDGED_ACCOUNT = "grok-seat-a"
WEDGED_PID = 43210
WEDGED_START_TOKEN = "test:43210:generation-1"


def _wedged_record(tmp_path: Path, *, dispatch_id: str = "wedged-worker") -> tuple[dict, Path, Path]:
    tail = tmp_path / f"{dispatch_id}.tail"
    tail.write_text("worker stopped mid-task\n", encoding="utf-8")
    project = tmp_path / "project"
    project.mkdir(exist_ok=True)
    record = {
        "schema": L.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "grok-code",
        "engine": "grok",
        "shape": "bash",
        "account": WEDGED_ACCOUNT,
        "effective_account": WEDGED_ACCOUNT,
        "transport": "dispatch",
        "project_root": str(project),
        "worker_cwd": str(project),
        "status_path": str(tmp_path / f"{dispatch_id}.status.json"),
        "stdout_path": str(tail),
        "state": "idle_timeout",
        "terminal_state": "inconclusive_timeout",
        "reason": "idle_timeout",
        "started_at": L.utc_now(),
        "attempt_id": "attempt-wedged-worker",
        "worker_pid": WEDGED_PID,
        "worker_pgid": WEDGED_PID + 1,
        "worker_identity": {
            "pid": WEDGED_PID,
            "start_token": WEDGED_START_TOKEN,
            "pgid": WEDGED_PID + 1,
            "comm": "grok",
        },
        "engine_session_id": WEDGED_SESSION_ID,
        "dispatch_argv": [
            "--agent", "grok-code",
            "--cwd", str(project),
            "--account", WEDGED_ACCOUNT,
            "--engine-session-id", WEDGED_SESSION_ID,
        ],
    }
    L.write_record(record)
    return record, project, tail


def _wedged_prompt(tmp_path: Path) -> Path:
    path = tmp_path / "resume-prompt.md"
    path.write_text("Continue the saved session.\n", encoding="utf-8")
    return path


def _run_wedged_action(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    record: dict,
    action: str,
) -> int:
    if action == "replace":
        return D._cmd_resume(
            [
                record["dispatch_id"],
                "--prompt-file",
                str(_wedged_prompt(tmp_path)),
                "--replace-wedged",
            ]
        )
    project = Path(record["project_root"])
    monkeypatch.setattr(
        D,
        "_withdraw_preflight",
        lambda _args, **_kwargs: (project, None, {}, record, {}, {}, False),
    )
    monkeypatch.setattr(D, "_validate_resume_worktree_source", lambda *_args: None)
    return D._cmd_withdraw(
        [
            record["dispatch_id"],
            "--retire-wedged",
            "--reason",
            "work already salvaged and redispatched",
            "--operator",
        ]
    )


def _patch_worker_liveness(
    monkeypatch: pytest.MonkeyPatch, alive: list[bool]
) -> None:
    monkeypatch.setattr(
        L,
        "identity_matches",
        lambda _record: (alive[0], "live" if alive[0] else "dead"),
    )


def test_terminal_live_worker_is_shared_by_steer_resume_and_status(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, _, _ = _wedged_record(tmp_path)
    _patch_worker_liveness(monkeypatch, [True])
    assert L.classify(record) == "expected_live"
    row = S._dashboard_status_row(record)
    assert row["classification"] == "expected_live"
    assert S.done_code(row) == 1

    monkeypatch.setattr(M, "_dispatch_record", lambda _dispatch_id: (record, None))
    monkeypatch.setattr(
        M.goalflight_steer_mailbox,
        "append_message_view",
        lambda dispatch_id, _envelope: (
            tmp_path / f"{dispatch_id}.steer.jsonl", {"seq": 1}
        ),
    )
    delivery = M._deliver_message_to_worker(
        record["dispatch_id"], {"source": {"transport": "steer"}}
    )
    assert delivery["delivered"] is True
    assert delivery["status"] == "worker_view_written"

    with pytest.raises(D.DispatchUsageError, match="still live") as refusal:
        D._assert_codex_resume_source_not_live(record, record["dispatch_id"])
    assert "--replace-wedged" in str(refusal.value)
    assert "idle_seconds=" in str(refusal.value)
    assert "child_count=" in str(refusal.value)


def test_terminal_worker_with_unknown_identity_is_not_reported_terminal(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, _, _ = _wedged_record(tmp_path)
    monkeypatch.setattr(L, "identity_matches", lambda _record: (False, "identity_indeterminate"))
    assert L.classify(record) == "identity_indeterminate"
    assert S._dashboard_status_row(record)["terminal_state"] == "unknown"
    monkeypatch.setattr(M, "_dispatch_record", lambda _dispatch_id: (record, None))
    delivery = M._deliver_message_to_worker(
        record["dispatch_id"], {"source": {"transport": "steer"}}
    )
    assert delivery["status"] == "worker_unavailable"
    assert delivery["status"] != "terminal_recorded_only"


def test_pid_identity_mismatch_is_indeterminate_and_resume_refuses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, _, _ = _wedged_record(tmp_path)
    monkeypatch.setattr(
        L, "identity_matches", lambda _record: (False, "identity_pid_mismatch")
    )

    assert L.worker_identity_liveness(record) == (
        "unknown",
        "identity_pid_mismatch",
    )
    with pytest.raises(D.DispatchUsageError, match="liveness is indeterminate"):
        D._assert_codex_resume_source_not_live(record, record["dispatch_id"])


def test_live_idle_timeout_does_not_commit_terminal_authority(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, _, _ = _wedged_record(tmp_path)
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(
        L.goalflight_journal,
        "open_or_create_journal",
        lambda *_args, **_kwargs: pytest.fail("live timeout must not commit"),
    )

    result = L.commit_terminal_authority(
        record,
        state="idle_timeout",
        reason="idle_timeout",
        terminal_state="inconclusive_timeout",
    )

    assert result.disposition == L.goalflight_journal.WriteDisposition.RETRYABLE
    assert "still alive" in str(result.reason)


@pytest.mark.parametrize("timeout_state", ["idle_timeout", "inconclusive_timeout"])
def test_live_timeout_journal_terminal_is_not_done(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    timeout_state: str,
) -> None:
    record, _, _ = _wedged_record(tmp_path)
    record.update(
        state=timeout_state,
        terminal_state=timeout_state,
        _wait_journal_terminal=True,
        _wait_snapshot_complete=True,
    )
    monkeypatch.setattr(L, "identity_matches", lambda _record: (True, "identity_match"))

    row = S._dashboard_status_row(record)
    assert row["terminal_state"] == "unknown"
    assert S.done_code(record) == 1
    assert S._terminal_done_code(record) == 1


def test_resume_without_replace_flag_reports_recovery_evidence(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record, _, tail = _wedged_record(tmp_path)
    os.utime(tail, (time.time() - 1200, time.time() - 1200))
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(D, "live_descendant_count", lambda _pid: 2)
    rc = D.main(
        ["resume", record["dispatch_id"], "--prompt-file", str(_wedged_prompt(tmp_path))]
    )
    error = capsys.readouterr().err
    assert rc == 64
    assert "--replace-wedged" in error
    assert "idle_seconds=" in error
    assert "child_count=2" in error


@pytest.mark.parametrize("action", ["replace", "retire"])
@pytest.mark.parametrize(
    ("child_count", "tail_age", "expected"),
    [
        (1, 1200, "no live child processes"),
        (0, 1, "idle for at least"),
    ],
)
def test_replace_wedged_refuses_children_or_recent_tail(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
    child_count: int,
    tail_age: int,
    expected: str,
) -> None:
    record, _, tail = _wedged_record(tmp_path)
    os.utime(tail, (time.time() - tail_age, time.time() - tail_age))
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(D, "DEFAULT_WEDGE_IDLE_SECS", 10)
    monkeypatch.setattr(D, "CODE_WRITER_MAX_IDLE_SECS", 10)
    monkeypatch.setattr(D, "live_descendant_count", lambda _pid: child_count)
    monkeypatch.setattr(
        D, "_pin_redispatch_wip", lambda *_args, **_kwargs: pytest.fail("must not pin")
    )
    monkeypatch.setattr(
        D,
        "terminate_indeterminate_worker",
        lambda *_args, **_kwargs: pytest.fail("must not terminate"),
    )
    rc = _run_wedged_action(monkeypatch, tmp_path, record, action)
    captured = capsys.readouterr()
    error = captured.out + captured.err
    assert rc == (64 if action == "replace" else 1)
    assert expected in error
    assert "child_count=" in error
    assert "idle_seconds=" in error


@pytest.mark.parametrize("action", ["replace", "retire"])
def test_wedged_worker_actions_refuse_an_unsettled_worker_question(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
) -> None:
    record, _, tail = _wedged_record(tmp_path)
    os.utime(tail, (time.time() - 1200, time.time() - 1200))
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(D, "DEFAULT_WEDGE_IDLE_SECS", 10)
    monkeypatch.setattr(D, "CODE_WRITER_MAX_IDLE_SECS", 10)
    monkeypatch.setattr(D, "live_descendant_count", lambda _pid: 0)
    outbox = D.goalflight_dispatch_paths.worker_question_outbox_dir(
        record["dispatch_id"]
    )
    outbox.mkdir(parents=True)
    D.goalflight_steer_mailbox.write_worker_question_request(
        outbox,
        dispatch_id=record["dispatch_id"],
        attempt_id=record["attempt_id"],
        wait_id="confirm-recovery",
        question_kind="USER-CONFIRM",
        question="May I continue this saved session?",
        timeout_s=60,
    )
    assert (outbox / "confirm-recovery.json").is_file()

    monkeypatch.setattr(
        D, "_pin_redispatch_wip", lambda *_args, **_kwargs: pytest.fail("must not pin")
    )
    rc = _run_wedged_action(monkeypatch, tmp_path, record, action)
    captured = capsys.readouterr()
    error = captured.out + captured.err
    assert rc == (64 if action == "replace" else 1)
    assert "unsettled worker question" in error


def test_replace_wedged_uses_the_larger_engine_idle_threshold(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, _, tail = _wedged_record(tmp_path)
    os.utime(tail, (time.time() - 1200, time.time() - 1200))
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(D, "DEFAULT_WEDGE_IDLE_SECS", 10)
    monkeypatch.setattr(D, "CODE_WRITER_MAX_IDLE_SECS", 3600)
    monkeypatch.setattr(D, "live_descendant_count", lambda _pid: 0)

    with pytest.raises(D.DispatchUsageError, match="idle for at least 3600s"):
        D._assert_wedged_worker_eligible(
            record,
            record["dispatch_id"],
            command="resume --replace-wedged",
        )


@pytest.mark.parametrize("action", ["replace", "retire"])
def test_wedged_worker_actions_refuse_recent_cpu_activity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
) -> None:
    record, _, tail = _wedged_record(tmp_path)
    os.utime(tail, (time.time() - 1200, time.time() - 1200))
    _patch_worker_liveness(monkeypatch, [True])
    monkeypatch.setattr(D, "DEFAULT_WEDGE_IDLE_SECS", 10)
    monkeypatch.setattr(D, "CODE_WRITER_MAX_IDLE_SECS", 10)
    monkeypatch.setattr(D, "live_descendant_count", lambda _pid: 0)
    samples = iter(({WEDGED_PID: 1.0}, {WEDGED_PID: 1.5}))
    monkeypatch.setattr(D, "pgroup_cputime_snapshot", lambda _pgid: next(samples))
    monkeypatch.setattr(D.time, "sleep", lambda _seconds: None)

    monkeypatch.setattr(
        D, "_pin_redispatch_wip", lambda *_args, **_kwargs: pytest.fail("must not pin")
    )
    rc = _run_wedged_action(monkeypatch, tmp_path, record, action)
    captured = capsys.readouterr()
    error = captured.out + captured.err
    assert rc == (64 if action == "replace" else 1)
    assert "accumulated CPU time" in error


@pytest.mark.parametrize("action", ["replace", "retire"])
def test_wedged_actions_pin_before_exact_stop_then_resume_or_retire(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    action: str,
) -> None:
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(300)"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    reaper = None
    try:
        record, project, tail = _wedged_record(tmp_path)
        subprocess.run(["git", "init", "-q", str(project)], check=True)
        subprocess.run(["git", "-C", str(project), "config", "user.name", "Test"], check=True)
        subprocess.run(
            ["git", "-C", str(project), "config", "user.email", "test@example.com"],
            check=True,
        )
        (project / "tracked.txt").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(project), "add", "tracked.txt"], check=True)
        subprocess.run(["git", "-C", str(project), "commit", "-qm", "fixture"], check=True)
        (project / "untracked-work.txt").write_text("preserve me\n", encoding="utf-8")
        if action == "retire":
            journal_root = tmp_path / "journal-project"
            journal_root.mkdir()
            record["project_root"] = str(journal_root)

        identity = L.process_identity(proc.pid)
        assert identity is not None and identity.get("start_token")
        identity = {**identity, "pgid": proc.pid}
        record.update(
            worker_pid=proc.pid,
            worker_pgid=proc.pid,
            worker_identity=identity,
        )
        L.write_record(record)
        os.utime(tail, (time.time() - 1200, time.time() - 1200))
        monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))

        alive = [True]
        _patch_worker_liveness(monkeypatch, alive)
        monkeypatch.setattr(D, "DEFAULT_WEDGE_IDLE_SECS", 10)
        monkeypatch.setattr(D, "CODE_WRITER_MAX_IDLE_SECS", 10)
        monkeypatch.setattr(
            D.goalflight_worktree_pool,
            "try_acquire_worktree_path_lock",
            lambda *_args: contextlib.nullcontext(),
        )
        monkeypatch.setattr(D, "_validate_resume_worktree_source", lambda *_args: None)
        keep_ref = f"refs/keep/{record['dispatch_id']}-wedged"
        stop_calls: list[tuple[int, int | None, dict]] = []
        release_calls: list[tuple[Path, Path, str]] = []
        real_terminate = D.terminate_indeterminate_worker

        def stop_exact_worker(pid: int, pgid: int | None, expected: dict) -> dict:
            stop_calls.append((pid, pgid, expected))
            assert pid == proc.pid
            assert pgid == proc.pid
            assert expected["start_token"] == identity["start_token"]
            pinned = subprocess.run(
                ["git", "-C", str(project), "show", f"{keep_ref}:untracked-work.txt"],
                check=True,
                capture_output=True,
                text=True,
            )
            assert pinned.stdout == "preserve me\n"
            assert proc.poll() is None
            disposition = real_terminate(pid, pgid, expected)
            alive[0] = False
            return disposition

        monkeypatch.setattr(D, "terminate_indeterminate_worker", stop_exact_worker)
        if action == "retire":
            monkeypatch.setattr(
                D,
                "_withdraw_preflight",
                lambda _args, **_kwargs: (
                    Path(record["project_root"]), None, {}, record, {}, {}, False
                ),
            )

            def release_seat(root: Path, path: Path, dispatch_id: str) -> tuple[bool, str]:
                assert proc.poll() is not None
                terminal = L.read_record(dispatch_id)
                assert terminal is not None
                assert terminal["reason"] == "wedged_retired"
                release_calls.append((root, path, dispatch_id))
                return True, "released stale worktree occupant"

            monkeypatch.setattr(
                D.goalflight_worktree_pool,
                "release_worktree_for_dispatch",
                release_seat,
            )
        monkeypatch.setattr(D, "_default_dispatch_id", lambda _prefix: "wedged-resume-child")
        monkeypatch.setattr(D, "_refuse_existing_dispatch_id_for_resume", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(
            D,
            "_preflight_resume_dispatch",
            lambda _source, *, candidate_argv, dispatch_id: {
                "dispatch_id": dispatch_id,
                "candidate_argv": candidate_argv,
            },
        )
        launched: list[list[str]] = []
        monkeypatch.setattr(
            D,
            "main",
            lambda argv, *, resume_plan=None: launched.append(list(argv)) or 0,
        )
        reaper = threading.Thread(target=proc.wait, daemon=True)
        reaper.start()

        if action == "replace":
            rc = D._cmd_resume(
                [
                    record["dispatch_id"],
                    "--prompt-file",
                    str(_wedged_prompt(tmp_path)),
                    "--replace-wedged",
                    "--unregistered-forced",
                ]
            )
        else:
            rc = D._cmd_withdraw(
                [
                    record["dispatch_id"],
                    "--retire-wedged",
                    "--reason",
                    "work already salvaged and redispatched",
                    "--operator",
                ]
            )

        assert rc == 0
        assert len(stop_calls) == 1
        assert stop_calls[0][0:2] == (proc.pid, proc.pid)
        assert stop_calls[0][2]["start_token"] == identity["start_token"]
        assert len(launched) == (1 if action == "replace" else 0)
        if action == "replace":
            launch = launched[0]
            assert D._option_value_before_worker_remainder(launch, "--cwd", last=True) == str(project)
            assert D._option_value_before_worker_remainder(launch, "--account", last=True) == WEDGED_ACCOUNT
            assert D._option_value_before_worker_remainder(launch, "--engine-session-id", last=True) == WEDGED_SESSION_ID
        terminal = L.read_record(record["dispatch_id"])
        assert terminal is not None
        assert terminal["reason"] == ("wedged_replaced" if action == "replace" else "wedged_retired")
        assert terminal["wedged_keep_ref"] == keep_ref
        if action == "retire":
            assert terminal["headline"] == "work already salvaged and redispatched"
            assert terminal["wedged_retired_at"]
            assert release_calls == [
                (Path(record["project_root"]), project, record["dispatch_id"])
            ]
        else:
            assert "wedged_retired_at" not in terminal
            assert release_calls == []
        reaper.join(timeout=5)
        assert not reaper.is_alive()
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)
        if reaper is not None:
            reaper.join(timeout=5)
