#!/usr/bin/env python3
"""Focused regressions for tracked Codex rollout resume dispatches."""

from __future__ import annotations

import contextlib
import datetime as dt
import errno
import gzip
import json
import multiprocessing as mp
import os
import queue
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_codex_sessions as S  # noqa: E402
import goalflight_dispatch as D  # noqa: E402
import goalflight_journal as J  # noqa: E402
import goalflight_ledger as L  # noqa: E402
import goalflight_reap_dispatch_homes as R  # noqa: E402
import goalflight_session_status as SS  # noqa: E402
import goalflight_wake as wake  # noqa: E402
import goalflight_watch as W  # noqa: E402
import goalflight_worktree_pool as WP  # noqa: E402


SESSION_ID = "00000000-0000-4000-8000-000000000033"
CANONICAL_SESSION_ID = "00000000-0000-4000-8000-000000000009"
OTHER_CANONICAL_SESSION_ID = "00000000-0000-4000-8000-000000000034"


pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Codex rollout resume is local POSIX-only",
)


@pytest.fixture(autouse=True)
def _isolated_state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    state = tmp_path / "state"
    monkeypatch.setenv("HOME", str(home))
    gitconfig = tmp_path / "gitconfig"
    gitconfig.write_text(
        "[user]\n"
        "\tname = Goal Flight Test\n"
        "\temail = goalflight-test@example.invalid\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(gitconfig))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.delenv("GIT_CONFIG_COUNT", raising=False)
    monkeypatch.delenv("GIT_CONFIG_PARAMETERS", raising=False)
    for key in (
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_DIR", str(state / "dispatch"))
    monkeypatch.setenv("GOALFLIGHT_CODEX_STATE_DIR", str(state))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journal"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    monkeypatch.setenv("GOALFLIGHT_WAKE_LEDGER_DIR", str(tmp_path / "wake-ledger"))
    monkeypatch.setenv("GOALFLIGHT_PIDFILE_DIR", str(tmp_path / "pidfiles"))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_WAIT_S", "0")
    monkeypatch.setenv("GOALFLIGHT_DISABLE_NUDGES", "1")
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.delenv("GOALFLIGHT_CODEX_CONTEXT_MODE", raising=False)
    # Resume tests exercise rollout/home ownership. Give their explicitly
    # named accounts the same fresh health evidence a real probe supplies so
    # they do not accidentally test the routing refusal path.
    monkeypatch.setattr(
        D,
        "_codex_usage_probe_says_usable",
        lambda _account, **_kwargs: True,
    )
    monkeypatch.setattr(
        D, "_codex_usage_probe_rows", lambda *_args, **_kwargs: []
    )
    for key in (
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_CONTROLLER_PID",
        "GOALFLIGHT_CONTROLLER_SESSION_ID",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
        "GOALFLIGHT_WORKTREE_LOCK_FD",
        "GOALFLIGHT_OCCUPANCY_LOCK_FD",
    ):
        monkeypatch.delenv(key, raising=False)


def _dispatch_home(tmp_path: Path, dispatch_id: str) -> Path:
    return tmp_path / "state" / "dispatch-homes" / dispatch_id


def _write_rollout(home: Path, session_id: str = SESSION_ID) -> Path:
    rollout = (
        home
        / "sessions"
        / "2026"
        / "07"
        / "28"
        / f"rollout-2026-07-28T12-00-00-{session_id}.jsonl"
    )
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_text('{"type":"session_meta"}\n', encoding="utf-8")
    return rollout


def _write_measured_rollout(home: Path, session_id: str, timestamp: str) -> Path:
    rollout = (
        home
        / "sessions"
        / "2026"
        / "09"
        / "11"
        / f"rollout-{timestamp}-{session_id}.jsonl"
    )
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_text('{"type":"session_meta"}\n', encoding="utf-8")
    return rollout


def _canonical_codex_home(tmp_path: Path, account: str) -> Path:
    return tmp_path / "home" / ".goal-flight" / "accounts" / account / "codex"


def _write_parent_record(
    tmp_path: Path,
    *,
    dispatch_id: str = "parent-dispatch",
    session_id: str | None = SESSION_ID,
    home: Path | None = None,
) -> dict:
    status_path = tmp_path / f"{dispatch_id}.status.json"
    record = {
        "schema": L.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "shape": "bash",
        "account": "old-seat",
        "transport": "dispatch",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "hostname": socket.gethostname(),
        "dispatch_argv": [
            "--agent",
            "codex",
            "--shape",
            "bash",
            "--dispatch-id",
            dispatch_id,
            "--cwd",
            str(tmp_path),
            "--in-place",
        ],
        "status_path": str(status_path),
        "state": "blocked",
        "terminal_state": "blocked",
        "started_at": L.utc_now(),
        "task_ids": ["t-123"],
    }
    if session_id is not None:
        record["codex_session_id"] = session_id
    if home is not None:
        record["codex_home"] = str(home)
        record["codex_home_owner_dispatch_id"] = dispatch_id
    L.write_record(record)
    return record


def _stub_detached_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[dict], list[str]]:
    spawn_calls: list[dict] = []
    leases: list[str] = []
    monkeypatch.setattr(D, "_reap_quota_stuck_before_bash_launch", lambda: None)
    monkeypatch.setattr(
        D,
        "_acquire_capacity",
        lambda *_args, **_kwargs: leases.append("lease-resume") or "lease-resume",
    )
    monkeypatch.setattr(D.goalflight_capacity, "mark_lease_spawning", lambda _lease_id: True)
    original_seed = D._seed_codex_resume_home_from_canonical

    def seed_resume_home(*args, **kwargs):
        source_home = Path(args[2])
        if (
            "dispatch-homes" in source_home.parts
            and kwargs.get("pre_resolved") is None
            and not kwargs.get("account")
        ):
            return str(source_home), "new-seat"
        return original_seed(*args, **kwargs)

    monkeypatch.setattr(D, "_seed_codex_resume_home_from_canonical", seed_resume_home)
    monkeypatch.setattr(D, "_mark_queue_claim_launch_started", lambda _args: None)
    monkeypatch.setattr(
        D, "_mark_queue_claim_worker_spawn_intent", lambda _args: None
    )
    monkeypatch.setattr(
        D, "_mark_queue_claim_worker_spawned", lambda _args, _pid: None
    )
    monkeypatch.setattr(
        D,
        "_process_identity_after_spawn",
        lambda pid: {
            "pid": pid,
            "pgid": pid,
            "lstart": "Mon Jul 28 12:00:00 2026",
            "comm": "codex",
        },
    )
    monkeypatch.setattr(D, "process_group_id", lambda pid: pid)
    monkeypatch.setattr(
        D, "_start_caffeinate", lambda *_args, **_kwargs: (None, None)
    )
    monkeypatch.setattr(D, "_attach_worker_to_lease", lambda *_args: None)
    monkeypatch.setattr(D, "_detach_lease_to_worker", lambda *_args: None)
    monkeypatch.setattr(D, "_write_pidfile", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        D, "_export_dashboard_status_for_project", lambda *_args: None
    )
    monkeypatch.setattr(
        D, "_upsert_project_registry_for_dispatch", lambda *_args: None
    )
    monkeypatch.setattr(
        D, "_start_dashboard_refresh_for_project", lambda *_args: None
    )

    def spawn(argv: list[str], **kwargs) -> int:
        spawn_calls.append(
            {
                "argv": list(argv),
                "env": dict(kwargs.get("env") or {}),
                "cwd": kwargs.get("cwd"),
                "stdin_path": kwargs.get("stdin_path"),
                "label": kwargs["label"],
            }
        )
        pid = 42000 + len(spawn_calls)
        return pid

    monkeypatch.setattr(D, "_spawn_daemonized_process", spawn)
    return spawn_calls, leases


def _stub_forked_runtime(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    home: Path,
) -> Path:
    """Use real ledger/home code while replacing provider and process launches."""
    markers = tmp_path / "process-markers"
    markers.mkdir(exist_ok=True)
    monkeypatch.setattr(D, "_reap_quota_stuck_before_bash_launch", lambda: None)

    def acquire(*_args, **_kwargs) -> str:
        (markers / f"{os.getpid()}-capacity").write_text("acquired")
        return f"lease-{os.getpid()}"

    def resolve(_project_root: Path, _account: str | None, dispatch_id: str) -> tuple[str, str]:
        target = _dispatch_home(tmp_path, dispatch_id)
        target.mkdir(parents=True, exist_ok=True)
        (target / "auth.json").write_text("new-seat", encoding="utf-8")
        return str(target), "new-seat"

    def spawn(argv: list[str], **kwargs) -> int:
        label = kwargs["label"]
        (markers / f"{os.getpid()}-{label}").write_text(
            json.dumps(list(argv)),
            encoding="utf-8",
        )
        pid = 500_000 + (os.getpid() % 10_000) + len(list(markers.iterdir()))
        return pid

    monkeypatch.setattr(D, "_acquire_capacity", acquire)
    monkeypatch.setattr(D.goalflight_capacity, "mark_lease_spawning", lambda _lease_id: True)
    monkeypatch.setattr(D, "resolve_codex_home", resolve)
    monkeypatch.setattr(D, "_spawn_daemonized_process", spawn)
    monkeypatch.setattr(D, "_mark_queue_claim_launch_started", lambda _args: None)
    monkeypatch.setattr(
        D, "_mark_queue_claim_worker_spawn_intent", lambda _args: None
    )
    monkeypatch.setattr(
        D, "_mark_queue_claim_worker_spawned", lambda _args, _pid: None
    )
    monkeypatch.setattr(
        D,
        "_process_identity_after_spawn",
        lambda pid: {
            "pid": pid,
            "pgid": pid,
            "lstart": "Mon Jul 28 12:00:00 2026",
            "comm": "codex",
        },
    )
    monkeypatch.setattr(D, "process_group_id", lambda pid: pid)
    monkeypatch.setattr(
        D, "_start_caffeinate", lambda *_args, **_kwargs: (None, None)
    )
    monkeypatch.setattr(D, "_attach_worker_to_lease", lambda *_args: None)
    monkeypatch.setattr(D, "_detach_lease_to_worker", lambda *_args: None)
    monkeypatch.setattr(D, "_write_pidfile", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        D, "_export_dashboard_status_for_project", lambda *_args: None
    )
    monkeypatch.setattr(
        D, "_upsert_project_registry_for_dispatch", lambda *_args: None
    )
    monkeypatch.setattr(
        D, "_start_dashboard_refresh_for_project", lambda *_args: None
    )
    return markers


def test_watcher_harvests_session_handle_into_status_and_ledger(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    previous_sigterm = signal.getsignal(signal.SIGTERM)
    dispatch_id = "harvest-session"
    home = _dispatch_home(tmp_path, dispatch_id)
    _write_rollout(home)
    _write_parent_record(
        tmp_path,
        dispatch_id=dispatch_id,
        session_id=None,
        home=home,
    )
    tail = tmp_path / "worker.tail"
    tail.write_text("", encoding="utf-8")
    status_path = tmp_path / "worker.status.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "goalflight_watch.py",
            "--pid",
            "99999999",
            "--tail",
            str(tail),
            "--status-json",
            str(status_path),
            "--dispatch-id",
            dispatch_id,
            "--agent",
            "codex",
            "--codex-dispatch-home-resolved",
            "--codex-dispatch-home",
            str(home),
            "--codex-home-owner-dispatch-id",
            dispatch_id,
            "--poll-secs",
            "0.01",
        ],
    )

    assert W.main() != 0
    assert signal.getsignal(signal.SIGTERM) == previous_sigterm
    status = json.loads(status_path.read_text(encoding="utf-8"))
    ledger = json.loads(L.record_path(dispatch_id).read_text(encoding="utf-8"))
    assert status["codex_session_id"] == SESSION_ID
    assert status["codex_home"] == str(home)
    assert status["codex_home_owner_dispatch_id"] == dispatch_id
    assert ledger["codex_session_id"] == SESSION_ID
    assert ledger["codex_home_owner_dispatch_id"] == dispatch_id
    assert home.is_dir(), "recorded sessions must survive terminal cleanup"


def test_handle_harvest_never_guesses_among_multiple_rollouts(
    tmp_path: Path,
) -> None:
    home = _dispatch_home(tmp_path, "ambiguous-sessions")
    _write_rollout(home)
    _write_rollout(home, "00000000-0000-4000-8000-000000000036")

    assert S.discover_session_id(home) is None


def test_shared_home_harvest_uses_this_dispatch_banner_not_newest_rollout(
    tmp_path: Path,
) -> None:
    home = _canonical_codex_home(tmp_path, "000003")
    wanted = _write_measured_rollout(
        home,
        CANONICAL_SESSION_ID,
        "2026-09-11T08-17-54",
    )
    newer = _write_measured_rollout(
        home,
        OTHER_CANONICAL_SESSION_ID,
        "2026-09-11T09-06-40",
    )
    os.utime(wanted, (1_789_126_674, 1_789_126_674))
    os.utime(newer, (1_789_129_600, 1_789_129_600))
    tail = tmp_path / "codex-12150-1789129071.tail"
    tail.write_text(
        "OpenAI Codex v0.137.0\n"
        "--------\n"
        "workdir: /Users/example-user/Repos/goal-flight\n"
        "model: gpt-5.5\n"
        "provider: openai\n"
        "approval: never\n"
        "sandbox: workspace-write [workdir, /tmp, $TMPDIR]\n"
        "reasoning effort: xhigh\n"
        "reasoning summaries: none\n"
        "session id: 00000000-0000-4000-8000-000000000009\n"
        "--------\n"
        "user\n",
        encoding="utf-8",
    )

    assert S.session_id_from_tail(home, tail) == CANONICAL_SESSION_ID
    tail.write_text(
        tail.read_text(encoding="utf-8").replace(
            CANONICAL_SESSION_ID,
            "00000000-0000-4000-8000-000000000035",
        ),
        encoding="utf-8",
    )
    assert S.session_id_from_tail(home, tail) is None


def test_shared_home_harvest_reads_compressed_dispatch_tail(tmp_path: Path) -> None:
    home = _canonical_codex_home(tmp_path, "000003")
    _write_measured_rollout(home, CANONICAL_SESSION_ID, "2026-09-11T08-17-54")
    tail = tmp_path / "compressed-dispatch.tail"
    with gzip.open(Path(str(tail) + ".gz"), "wb") as stream:
        stream.write(
            f"session id: {CANONICAL_SESSION_ID}\n".encode("utf-8")
        )

    assert not tail.exists()
    assert S.session_id_from_tail(home, tail) == CANONICAL_SESSION_ID


def test_canonical_home_launch_harvests_handle_and_validates_resume(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    dispatch_id = "codex-12150-1789129071"
    account = "000003"
    home = _canonical_codex_home(tmp_path, account)
    home.mkdir(parents=True)
    prompt = tmp_path / "brief-b359.md"
    prompt.write_text("Implement b-359.\n", encoding="utf-8")
    tail = tmp_path / f"{dispatch_id}.tail"
    status_path = tmp_path / f"{dispatch_id}.status.json"
    spawn_calls, leases = _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_codex_seat_api", lambda: None)

    rc = D.main(
        [
            "--agent",
            "codex",
            "--account",
            account,
            "--unregistered-forced",
            "--shape",
            "bash",
            "--dispatch-id",
            dispatch_id,
            "--cwd",
            str(tmp_path),
            "--in-place",
            "--prompt-file",
            str(prompt),
            "--tail",
            str(tail),
            "--status-json",
            str(status_path),
            "--launch-detached",
        ]
    )

    assert rc == 0
    assert leases == ["lease-resume"]
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    watcher = next(call for call in spawn_calls if call["label"] == "watcher")
    assert worker["env"]["CODEX_HOME"] == str(home)
    assert (
        watcher["argv"][watcher["argv"].index("--codex-dispatch-home") + 1]
        == str(home)
    )
    launch_record = json.loads(L.record_path(dispatch_id).read_text(encoding="utf-8"))
    assert launch_record["codex_home"] == str(home)
    assert launch_record["effective_account"] == account

    _write_measured_rollout(
        home,
        CANONICAL_SESSION_ID,
        "2026-09-11T08-17-54",
    )
    _write_measured_rollout(
        home,
        OTHER_CANONICAL_SESSION_ID,
        "2026-09-11T09-06-40",
    )
    tail.write_text(
        "OpenAI Codex v0.137.0\n"
        "--------\n"
        "workdir: /Users/example-user/Repos/goal-flight\n"
        "model: gpt-5.5\n"
        "provider: openai\n"
        "approval: never\n"
        "sandbox: workspace-write [workdir, /tmp, $TMPDIR]\n"
        "reasoning effort: xhigh\n"
        "reasoning summaries: none\n"
        "session id: 00000000-0000-4000-8000-000000000009\n"
        "--------\n"
        "user\n",
        encoding="utf-8",
    )
    watcher_argv = list(watcher["argv"][1:])
    watcher_argv[watcher_argv.index("--pid") + 1] = "99999999"
    # The launcher forwards only start_token identities (an lstart-only pin
    # would hold the watcher's exit observer indeterminate); this fixture's
    # worker has none, so the watcher pins its own startup identity.
    assert "--worker-identity-json" not in watcher_argv
    monkeypatch.setattr(sys, "argv", watcher_argv)

    assert W.main() != 0
    harvested = json.loads(L.record_path(dispatch_id).read_text(encoding="utf-8"))
    harvested_status = json.loads(status_path.read_text(encoding="utf-8"))
    assert harvested["codex_session_id"] == CANONICAL_SESSION_ID
    assert harvested["codex_home"] == str(home)
    assert harvested["effective_account"] == account
    assert harvested_status["codex_session_id"] == CANONICAL_SESSION_ID
    assert harvested_status["codex_home"] == str(home)
    assert harvested_status["effective_account"] == account
    _, accepted_home, session_id, _ = D._validate_codex_resume_source(dispatch_id)
    assert accepted_home == home.resolve()
    assert session_id == CANONICAL_SESSION_ID


def test_resume_after_startup_boot_orphan_uses_journal_seat_and_branch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    repo = tmp_path / "resume-reboot-repo"
    repo.mkdir()
    subprocess.run(
        ["git", "init", "-b", "main"], cwd=repo, check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.email", "goalflight-test@example.invalid"],
        cwd=repo,
        check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Goal Flight Test"],
        cwd=repo,
        check=True,
    )
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "add", "tracked.txt"], cwd=repo, check=True)
    subprocess.run(
        ["git", "commit", "-m", "base"], cwd=repo, check=True,
        capture_output=True,
    )
    monkeypatch.chdir(repo)
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    git_config = tmp_path / "resume-reboot.gitconfig"
    git_config.write_text(
        "[user]\n\tname = Goal Flight Test\n\temail = goalflight-test@example.invalid\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(git_config))
    parent_id = "journal-only-resume-parent"
    account = "resume-reboot-seat"
    home = _canonical_codex_home(tmp_path, account)
    home.mkdir(parents=True)
    prompt = tmp_path / "initial.md"
    prompt.write_text("Start the resumable work.\n", encoding="utf-8")
    tail = tmp_path / f"{parent_id}.tail"
    status_path = tmp_path / f"{parent_id}.status.json"
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_codex_seat_api", lambda: None)

    with monkeypatch.context() as patch:
        patch.setattr(J, "utc_now", lambda: "2000-01-01T00:00:00Z")
        assert D.main(
            [
                "--agent", "codex",
                "--account", account,
                "--unregistered-forced",
                "--shape", "bash",
                "--dispatch-id", parent_id,
                "--worktree", "HEAD",
                "--prompt-file", str(prompt),
                "--tail", str(tail),
                "--status-json", str(status_path),
                "--launch-detached",
            ]
        ) == 0

    source_record = L.read_record(parent_id)
    assert source_record is not None
    seat = Path(source_record["worktree_path"])
    branch = source_record["worktree_branch"]
    source_home = Path(source_record["codex_home"])
    _write_rollout(source_home, SESSION_ID)
    source_record.update(
        codex_session_id=SESSION_ID,
        engine_session_id=SESSION_ID,
    )
    L.write_record(source_record)
    authority = J.Journal.open_reader(repo)
    attempt = authority.read_all(
        "SELECT attempt_id, worker_instance_json FROM dispatch_attempts "
        "WHERE dispatch_id = ?",
        (parent_id,),
    )[0]
    worker = json.loads(attempt["worker_instance_json"])
    resume_metadata = worker["resume_metadata"]
    assert resume_metadata["read_only"] is False
    assert isinstance(resume_metadata["os_sandbox"], dict)
    assert resume_metadata["dispatch_argv"] == source_record["dispatch_argv"]
    worker.update(pid=2147483647, start_token="dead-after-reboot")
    worker.pop("machine_id", None)
    with sqlite3.connect(J.resolve_journal_path(repo)) as connection:
        connection.execute(
            "UPDATE dispatch_attempts SET state_updated_at = ?, "
            "worker_instance_json = ? WHERE attempt_id = ?",
            (
                "2000-01-01T00:00:00Z",
                json.dumps(worker),
                attempt["attempt_id"],
            ),
        )
    L.record_path(parent_id).unlink()
    Path(source_record["status_path"]).unlink(missing_ok=True)
    monkeypatch.setattr(
        J.goalflight_compat, "_current_boot_time", lambda: time.time() + 120
    )
    monkeypatch.setattr(
        J.goalflight_compat,
        "process_identity_matches",
        lambda _pid, _token: False,
    )
    monkeypatch.setattr(
        D.goalflight_worktree_pool,
        "boot_orphaned_lock_identities",
        lambda _root: {},
    )
    monkeypatch.setattr(SS, "_controller_project_root_refusal", lambda _root: None)
    monkeypatch.setattr(SS, "resolve_controller_label", lambda *_a, **_kw: "resume-test")
    monkeypatch.setattr(
        SS,
        "_resolve_optional_incarnation",
        lambda *_a, **_kw: (
            {"pid": os.getpid(), "process_identity": {"pid": os.getpid(), "start_token": "controller"}},
            None,
        ),
    )
    monkeypatch.setattr(SS, "_live_incumbent_label_for_principal", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        SS,
        "claim_session",
        lambda *_a, **_kw: {"label": "resume-test", "pid": os.getpid(), "id": "startup-session"},
    )
    monkeypatch.setattr(SS, "live_session", lambda *_a, **_kw: {"id": "startup-session"})
    monkeypatch.setattr(SS, "_listener_depth_after_claim", lambda *_a, **_kw: None)

    startup = SS.claim_controller_startup(
        repo, pid=os.getpid(), label="resume-test", hold_lock=True
    )

    assert startup["claimed"] is True
    row = authority.read_all(
        "SELECT lifecycle_state, terminal_state FROM dispatch_attempts "
        "WHERE dispatch_id = ?",
        (parent_id,),
    )[0]
    assert row["lifecycle_state"] == J.ATTEMPT_TERMINAL
    assert row["terminal_state"] == "boot_orphaned"

    resume_prompt = tmp_path / "resume.md"
    resume_prompt.write_text("Continue the same work.\n", encoding="utf-8")
    monkeypatch.setattr(D, "_default_dispatch_id", lambda _agent: "codex-resume-child")
    spawn_count_before_resume = len(spawn_calls)
    assert D.main(
        [
            "resume", parent_id,
            "--prompt-file", str(resume_prompt),
            "--unregistered-forced",
        ]
    ) == 0

    child = L.read_record("codex-resume-child")
    assert child is not None
    assert child["worktree_path"] == str(seat)
    assert child["worktree_branch"] == branch
    assert child["read_only"] is resume_metadata["read_only"]
    assert child["os_sandbox"] == resume_metadata["os_sandbox"]
    assert subprocess.run(
        ["git", "-C", str(seat), "rev-parse", "--abbrev-ref", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip() == branch
    resumed_worker = [
        call for call in spawn_calls[spawn_count_before_resume:]
        if call["label"] == "worker"
    ]
    assert len(resumed_worker) == 1
    assert "resume" in resumed_worker[0]["argv"]
    assert SESSION_ID in resumed_worker[0]["argv"]


def test_registration_check_precedes_worktree_admission(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    account = "old-seat"
    home = _canonical_codex_home(tmp_path, account)
    home.mkdir(parents=True)
    prompt = tmp_path / "registration-order.md"
    prompt.write_text("Check registration before touching a seat.\n", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_codex_seat_api", lambda: None)
    events: list[str] = []

    def registration(*_args, **_kwargs):
        events.append("registration")
        return None

    monkeypatch.setattr(D, "_prepare_attempt_controller_registration", registration)
    monkeypatch.setattr(
        D,
        "_admit_dispatch_worktree",
        lambda _args: events.append("worktree") or None,
    )

    assert D.main(
        [
            "--agent", "codex", "--account", account, "--unregistered-forced",
            "--shape", "bash", "--dispatch-id", "registration-order",
            "--cwd", str(tmp_path), "--prompt-file", str(prompt),
            "--tail", str(tmp_path / "registration-order.tail"),
            "--status-json", str(tmp_path / "registration-order.status.json"),
            "--launch-detached",
        ]
    ) == 0
    assert events == ["registration", "registration", "worktree"]


def test_canonical_resume_home_is_exactly_bound_to_recorded_account(
    tmp_path: Path,
) -> None:
    dispatch_id = "codex-48933-1789132000"
    account = "000004"
    home = _canonical_codex_home(tmp_path, account)
    _write_measured_rollout(
        home,
        OTHER_CANONICAL_SESSION_ID,
        "2026-09-11T09-06-40",
    )
    record = _write_parent_record(
        tmp_path,
        dispatch_id=dispatch_id,
        session_id=OTHER_CANONICAL_SESSION_ID,
        home=home,
    )
    record["effective_account"] = account
    L.write_record(record)

    _, accepted_home, session_id, _ = D._validate_codex_resume_source(dispatch_id)
    assert accepted_home == home.resolve()
    assert session_id == OTHER_CANONICAL_SESSION_ID

    rejected_homes = [
        _canonical_codex_home(tmp_path, "000003"),
        tmp_path / "arbitrary" / "codex",
        home / ".." / "000003" / "codex",
    ]
    for rejected in rejected_homes:
        record["codex_home"] = str(rejected)
        L.write_record(record)
        with pytest.raises(D.DispatchUsageError, match="invalid recorded codex home"):
            D._validate_codex_resume_source(dispatch_id)


def test_canonical_home_resume_uses_shared_source_without_rebuilding_it(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "codex-48933-1789132000"
    child_id = "canonical-home-resume-child"
    account = "000004"
    home = _canonical_codex_home(tmp_path, account)
    _write_measured_rollout(
        home,
        OTHER_CANONICAL_SESSION_ID,
        "2026-09-11T09-06-40",
    )
    record = _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        session_id=OTHER_CANONICAL_SESSION_ID,
        home=home,
    )
    record["effective_account"] = account
    L.write_record(record)
    prompt = tmp_path / "resume-canonical-home.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    rc = D.main(
        [
            "--agent",
            "codex",
            "--unregistered-forced",
            "--shape",
            "bash",
            "--dispatch-id",
            child_id,
            "--cwd",
            str(tmp_path),
            "--in-place",
            "--prompt-file",
            str(prompt),
            "--tail",
            str(tmp_path / f"{child_id}.tail"),
            "--status-json",
            str(tmp_path / f"{child_id}.status.json"),
            "--parent-dispatch-id",
            parent_id,
            "--codex-session-id",
            OTHER_CANONICAL_SESSION_ID,
            "--codex-resume-home",
            str(home),
            "--codex-home-owner-dispatch-id",
            parent_id,
            "--launch-detached",
        ]
    )

    assert rc == 0
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    assert worker["env"]["CODEX_HOME"] == str(home)
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["codex_home"] == str(home)
    assert child["effective_account"] == account
    assert child["codex_session_id"] == OTHER_CANONICAL_SESSION_ID


def test_resume_preflight_uses_canonical_cache_for_gpt_6_luna_max(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "luna-max-resume-parent"
    child_id = "luna-max-resume-child"
    source_home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source_home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=source_home)
    record.update(model="gpt-6-luna", reasoning_effort="max")
    L.write_record(record)

    canonical_home = Path(os.environ["HOME"]) / ".codex"
    canonical_home.mkdir(parents=True)
    (canonical_home / "models_cache.json").write_text(
        json.dumps(
            {
                "models": [
                    {
                        "slug": "gpt-6-luna",
                        "supported_reasoning_levels": [{"effort": "max"}],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    target_home = _dispatch_home(tmp_path, child_id)
    target_home.mkdir(parents=True)
    prompt = tmp_path / "luna-max-resume.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    monkeypatch.setattr(D, "_validate_before_side_effects", lambda *_args: {})
    monkeypatch.setattr(D, "_validate_resume_worktree_source", lambda *_args: None)
    monkeypatch.setattr(
        D, "_refuse_launch_blocked_by_completion_authority", lambda *_args: None
    )
    monkeypatch.setattr(D, "_mark_spawn_intent", lambda *_args: None)
    monkeypatch.setattr(D, "_refuse_walled_codex_account", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        D,
        "resolve_codex_home",
        lambda *_args, **_kwargs: (str(target_home), "resume-seat"),
    )
    monkeypatch.setattr(D, "_revalidate_codex_resume_claim", lambda **_kwargs: None)

    plan = D._preflight_resume_dispatch(
        {
            "record": record,
            "engine": "codex",
            "session_id": SESSION_ID,
            "codex_home": source_home,
            "codex_home_owner_dispatch_id": parent_id,
        },
        candidate_argv=[
            "--agent", "codex",
            "--shape", "bash",
            "--dispatch-id", child_id,
            "--cwd", str(tmp_path),
            "--prompt-file", str(prompt),
            "--parent-dispatch-id", parent_id,
            "--codex-session-id", SESSION_ID,
            "--account", "resume-seat",
            "--model", "gpt-6-luna",
            "--reasoning-effort", "max",
        ],
        dispatch_id=child_id,
    )

    assert plan["args"].model == "gpt-6-luna"
    assert plan["args"].reasoning_effort == "max"
    assert plan["account_env"] == {}
    assert not (target_home / "models_cache.json").exists()


def _tree_snapshot(root: Path) -> dict[str, tuple[int, bytes | None]]:
    """Every path under ``root`` mapped to (mode, bytes); directories carry None."""
    snapshot: dict[str, tuple[int, bytes | None]] = {}
    for path in sorted(root.rglob("*")):
        rel = str(path.relative_to(root))
        mode = path.lstat().st_mode
        snapshot[rel] = (mode, None if path.is_dir() else path.read_bytes())
    return snapshot


def _canonical_resume_argv(
    tmp_path: Path,
    *,
    parent_id: str,
    child_id: str,
    home: Path,
    prompt: Path,
    session_id: str | None,
    engine_session_id: str | None = None,
    account: str | None = None,
) -> list[str]:
    argv = [
        "--agent",
        "codex",
        "--unregistered-forced",
        "--shape",
        "bash",
        "--dispatch-id",
        child_id,
        "--cwd",
        str(tmp_path),
        "--in-place",
        "--prompt-file",
        str(prompt),
        "--tail",
        str(tmp_path / f"{child_id}.tail"),
        "--status-json",
        str(tmp_path / f"{child_id}.status.json"),
        "--parent-dispatch-id",
        parent_id,
        "--codex-resume-home",
        str(home),
        "--codex-home-owner-dispatch-id",
        parent_id,
        "--launch-detached",
    ]
    if engine_session_id is not None:
        argv += ["--engine-session-id", engine_session_id]
    if session_id is not None:
        argv += ["--codex-session-id", session_id]
    if account is not None:
        argv += ["--account", account]
    return argv


@pytest.mark.parametrize(
    ("engine_session_id", "codex_session_id"),
    [
        (SESSION_ID, OTHER_CANONICAL_SESSION_ID),
        (None, OTHER_CANONICAL_SESSION_ID),
        (OTHER_CANONICAL_SESSION_ID, None),
    ],
    ids=("engine-parent-codex-other", "codex-only-other", "engine-other-codex-absent"),
)
def test_direct_parent_codex_launch_rejects_each_mismatched_handle_before_journal(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    engine_session_id: str | None,
    codex_session_id: str | None,
) -> None:
    parent_id = "mismatched-session-parent"
    child_id = "mismatched-session-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home, SESSION_ID)
    _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        session_id=SESSION_ID,
        home=home,
    )
    prompt = tmp_path / "mismatched-session.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")

    monkeypatch.setattr(
        D,
        "_validate_resume_worktree_source",
        lambda *_args, **_kwargs: pytest.fail(
            "session mismatch must be refused before worktree validation"
        ),
    )

    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=home,
            prompt=prompt,
            session_id=codex_session_id,
            engine_session_id=engine_session_id,
        )
    )

    assert rc == 64
    assert "supplied Codex session does not match parent dispatch" in capsys.readouterr().err
    assert L.read_record(child_id) is None
    assert not (tmp_path / f"{child_id}.status.json").exists()
    assert not _dispatch_home(tmp_path, child_id).exists()


def test_direct_parent_codex_launches_when_both_handles_match(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "matching-session-parent"
    child_id = "matching-session-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home, SESSION_ID)
    _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        session_id=SESSION_ID,
        home=home,
    )
    prompt = tmp_path / "matching-session.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)

    assert D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=home,
            prompt=prompt,
            session_id=SESSION_ID,
            engine_session_id=SESSION_ID,
        )
    ) == 0
    assert len(spawn_calls) == 2
    assert "resume" in spawn_calls[0]["argv"]
    assert SESSION_ID in spawn_calls[0]["argv"]


def _assert_prelaunch_failed(dispatch_id: str) -> dict:
    record = L.read_record(dispatch_id)
    assert record is not None
    assert record["state"] == "prelaunch_failed"
    assert record["prelaunch_failure"] is True
    assert record["worker_still_alive"] is False
    assert record.get("worker_pid") is None
    assert record.get("worker_cwd") is None
    assert not any(
        record.get(key)
        for key in (
            "worktree_id",
            "worktree_path",
            "worktree_reclaimed_dispatch_id",
        )
    )
    status = json.loads(Path(record["status_path"]).read_text(encoding="utf-8"))
    assert status["state"] == "prelaunch_failed"
    assert status["prelaunch_failure"] is True
    assert status["worker_alive"] is False
    assert status.get("worktree_path") is None
    return record


def _write_canonical_parent(
    tmp_path: Path,
    *,
    parent_id: str,
    account: str,
    with_rollout: bool = True,
) -> tuple[Path, Path | None]:
    home = _canonical_codex_home(tmp_path, account)
    home.mkdir(parents=True, exist_ok=True)
    (home / "auth.json").write_text(f"{account}-login", encoding="utf-8")
    rollout = None
    if with_rollout:
        rollout = _write_measured_rollout(
            home, OTHER_CANONICAL_SESSION_ID, "2026-09-11T09-06-40"
        )
    # Another session this account ran. It belongs to the account, not to the
    # resumed dispatch, and must not follow the resume anywhere.
    _write_measured_rollout(home, CANONICAL_SESSION_ID, "2026-09-10T08-00-00")
    record = _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        session_id=OTHER_CANONICAL_SESSION_ID,
        home=home,
    )
    record["effective_account"] = account
    L.write_record(record)
    return home, rollout


def _configure_account(tmp_path: Path, account: str) -> Path:
    """Give an account its canonical home, as a configured account has."""
    home = _canonical_codex_home(tmp_path, account)
    home.mkdir(parents=True, exist_ok=True)
    (home / "auth.json").write_text(f"{account}-login", encoding="utf-8")
    return home


def test_cross_account_resume_copies_rollout_out_of_canonical_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A walled account's canonical-home session resumes on another account.

    A canonical account home is shared state -- that account's login and every
    session it has run -- so the resume must COPY the one rollout into a fresh
    home for the new account and leave the source byte-identical. Real case:
    codex-31568-1790103580 walled on 000003 after 21 commits and its resume on
    000002 was refused outright.
    """
    parent_id = "codex-31568-1790103580"
    child_id = "cross-account-canonical-child"
    source, rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="000003"
    )
    assert rollout is not None
    target_account_home = _configure_account(tmp_path, "000002")
    target_account_before = _tree_snapshot(target_account_home)
    before = _tree_snapshot(source)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    target = _dispatch_home(tmp_path, child_id)
    resolve_calls: list[tuple[str | None, str]] = []

    def resolve(
        _project_root: Path, explicit_account: str | None, dispatch_id: str
    ) -> tuple[str, str]:
        resolve_calls.append((explicit_account, dispatch_id))
        target.mkdir(parents=True)
        (target / "auth.json").write_text(f"{explicit_account}-login", encoding="utf-8")
        return str(target), str(explicit_account)

    monkeypatch.setattr(D, "resolve_codex_home", resolve)
    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=source,
            prompt=prompt,
            session_id=OTHER_CANONICAL_SESSION_ID,
            account="000002",
        )
    )

    assert rc == 0
    # The new account's home was built for THIS dispatch, pinned to 000002.
    assert resolve_calls == [("000002", child_id)]
    # The source account's canonical home is untouched, bytes and modes alike.
    assert _tree_snapshot(source) == before
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    assert worker["env"]["CODEX_HOME"] == str(target)
    copied = S.rollout_path(target, OTHER_CANONICAL_SESSION_ID)
    assert copied is not None
    assert copied.read_bytes() == rollout.read_bytes()
    # Only the resumed session travels; the account's other sessions stay put.
    assert S.rollout_path(target, CANONICAL_SESSION_ID) is None
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["codex_home"] == str(target)
    assert child["effective_account"] == "000002"
    assert child["codex_session_id"] == OTHER_CANONICAL_SESSION_ID
    # The child owns its new home, so the resumed dispatch is itself resumable.
    assert child["codex_home_owner_dispatch_id"] == child_id
    resumable_home, owner = D._codex_resume_home(child, child_id)
    assert resumable_home == target.resolve()
    assert owner == child_id
    # The new account's own canonical home is not written either.
    assert _tree_snapshot(target_account_home) == target_account_before
    original_rollout = rollout.read_bytes()
    with copied.open("ab") as child_rollout:
        child_rollout.write(b'{"type":"child_append"}\n')
    assert rollout.read_bytes() == original_rollout


@pytest.mark.skipif(sys.platform != "darwin", reason="requires macOS clonefile")
def test_clone_or_copy_uses_clonefile_on_apfs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.jsonl"
    destination = tmp_path / "destination.jsonl"
    source.write_bytes(b'{"type":"session_meta"}\n')
    native_clonefile = D.goalflight_task._clonefile
    attempts: list[tuple[Path, Path]] = []
    successes: list[tuple[Path, Path]] = []

    def tracked_clonefile(src: Path, dst: Path) -> None:
        pair = (Path(src), Path(dst))
        attempts.append(pair)
        native_clonefile(src, dst)
        successes.append(pair)

    monkeypatch.setattr(D.goalflight_task, "_clonefile", tracked_clonefile)
    D.goalflight_task._clone_or_copy(
        source, destination, darwin_clone_only=True
    )
    if not successes:
        pytest.skip("the test filesystem does not support APFS clonefile")

    assert attempts == [(source, destination)]
    assert destination.read_bytes() == source.read_bytes()
    source_bytes = source.read_bytes()
    with destination.open("ab") as child_rollout:
        child_rollout.write(b'{"type":"child_append"}\n')
    assert source.read_bytes() == source_bytes
    assert not os.path.samefile(source, destination)


@pytest.mark.parametrize("clone_errno", [errno.ENOTSUP, errno.EXDEV])
def test_clone_or_copy_falls_back_when_clonefile_is_unsupported(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clone_errno: int,
) -> None:
    source = tmp_path / "source.jsonl"
    destination = tmp_path / "destination.jsonl"
    source.write_bytes(b'{"type":"session_meta"}\n')
    monkeypatch.setattr(
        D.goalflight_task, "sys", SimpleNamespace(platform="darwin")
    )
    clone_calls: list[tuple[Path, Path]] = []
    copy_calls: list[tuple[Path, Path]] = []
    real_copy2 = shutil.copy2

    def unsupported_clone(src: Path, dst: Path) -> None:
        clone_calls.append((Path(src), Path(dst)))
        raise OSError(clone_errno, os.strerror(clone_errno), str(dst))

    def tracked_copy2(src: Path, dst: Path) -> str:
        copy_calls.append((Path(src), Path(dst)))
        return real_copy2(src, dst)

    monkeypatch.setattr(D.goalflight_task, "_clonefile", unsupported_clone)
    monkeypatch.setattr(D.shutil, "copy2", tracked_copy2)
    D.goalflight_task._clone_or_copy(
        source, destination, darwin_clone_only=True
    )

    assert clone_calls == [(source, destination)]
    assert copy_calls == [(source, destination)]
    assert destination.read_bytes() == source.read_bytes()


def test_clone_or_copy_uses_copy2_off_darwin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "source.jsonl"
    destination = tmp_path / "destination.jsonl"
    source.write_bytes(b'{"type":"session_meta"}\n')
    monkeypatch.setattr(
        D.goalflight_task, "sys", SimpleNamespace(platform="linux")
    )
    monkeypatch.setattr(
        D.goalflight_task,
        "_clonefile",
        lambda *_args: pytest.fail("clonefile must not be called off Darwin"),
    )
    copy_calls: list[tuple[Path, Path]] = []
    real_copy2 = shutil.copy2

    def tracked_copy2(src: Path, dst: Path) -> str:
        copy_calls.append((Path(src), Path(dst)))
        return real_copy2(src, dst)

    monkeypatch.setattr(D.shutil, "copy2", tracked_copy2)
    D.goalflight_task._clone_or_copy(
        source, destination, darwin_clone_only=True
    )

    assert copy_calls == [(source, destination)]
    assert destination.read_bytes() == source.read_bytes()


def test_resume_seed_removes_partial_after_clone_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent_id = "partial-clone-parent"
    child_id = "partial-clone-child"
    source_home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source_home)
    target_home = _dispatch_home(tmp_path, child_id)
    target_home.mkdir(parents=True)
    monkeypatch.setattr(
        D.goalflight_task, "sys", SimpleNamespace(platform="darwin")
    )
    monkeypatch.setattr(D, "cleanup_codex_dispatch_home", lambda _dispatch_id: None)

    def create_partial_then_fail(_source: Path, partial: Path) -> None:
        partial.write_bytes(b"incomplete rollout")
        raise OSError(errno.EIO, "clone failed", str(partial))

    monkeypatch.setattr(
        D.goalflight_task, "_clonefile", create_partial_then_fail
    )
    with pytest.raises(OSError, match="clone failed"):
        D._seed_codex_resume_home_from_canonical(
            tmp_path,
            parent_id,
            source_home,
            SESSION_ID,
            dispatch_id=child_id,
            account="new-seat",
            pre_resolved={"home": str(target_home), "account": "new-seat"},
        )

    assert list(target_home.rglob("*.partial-*")) == []
    assert S.rollout_path(target_home, SESSION_ID) is None


def test_failed_cross_account_resume_removes_only_its_new_home(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "codex-failed-home-parent"
    child_id = "codex-failed-home-child"
    source, rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="old-seat"
    )
    assert rollout is not None
    _configure_account(tmp_path, "new-seat")
    target = _dispatch_home(tmp_path, child_id)
    prompt = tmp_path / "failed-home.md"
    prompt.write_text("Continue on the new account.\n", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)

    def resolve(
        _project_root: Path,
        explicit_account: str | None,
        dispatch_id: str,
    ) -> tuple[str, str]:
        assert explicit_account == "new-seat"
        assert dispatch_id == child_id
        target.mkdir(parents=True, exist_ok=True)
        (target / "auth.json").write_text("new-seat-login", encoding="utf-8")
        return str(target), "new-seat"

    monkeypatch.setattr(D, "resolve_codex_home", resolve)
    monkeypatch.setattr(
        D,
        "_admit_dispatch_worktree",
        lambda _args: (_ for _ in ()).throw(
            WP.WorktreeSeatUnavailable("pre-spawn seat refusal")
        ),
    )
    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=source,
            prompt=prompt,
            session_id=OTHER_CANONICAL_SESSION_ID,
            account="new-seat",
        )
    )

    assert rc == 2
    assert not target.exists()
    assert S.rollout_path(source, OTHER_CANONICAL_SESSION_ID) == rollout


def test_same_account_canonical_resume_is_unchanged(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Naming the parent's own account keeps the shared-source path exactly."""
    parent_id = "codex-48933-1789132000"
    child_id = "same-account-canonical-child"
    source, _rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="000004"
    )
    before = _tree_snapshot(source)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(
        D,
        "resolve_codex_home",
        lambda *_a, **_k: pytest.fail("same-account resume must not build a home"),
    )
    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=source,
            prompt=prompt,
            session_id=OTHER_CANONICAL_SESSION_ID,
            account="000004",
        )
    )

    assert rc == 0
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    assert worker["env"]["CODEX_HOME"] == str(source)
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["codex_home"] == str(source)
    assert child["effective_account"] == "000004"
    assert child["codex_home_owner_dispatch_id"] == parent_id
    assert _tree_snapshot(source) == before
    assert not _dispatch_home(tmp_path, child_id).exists()


def test_resume_command_unpinned_canonical_home_uses_effective_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "unpinned-canonical-parent"
    child_id = "unpinned-canonical-child"
    source, rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="exhausted-seat"
    )
    assert rollout is not None
    target = _dispatch_home(tmp_path, child_id)
    prompt = tmp_path / "unpinned-resume.md"
    prompt.write_text("Continue on a healthy account.\n", encoding="utf-8")
    resolve_calls: list[tuple[str | None, str]] = []

    def resolve(
        _project_root: Path,
        explicit_account: str | None,
        dispatch_id: str,
    ) -> tuple[str, str]:
        resolve_calls.append((explicit_account, dispatch_id))
        target.mkdir(parents=True, exist_ok=True, mode=0o700)
        (target / "auth.json").write_text("healthy-seat-login", encoding="utf-8")
        return str(target), "healthy-seat"

    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    monkeypatch.setattr(
        D, "_codex_seat_api", lambda: SimpleNamespace(resolve_codex_seat=resolve)
    )
    monkeypatch.setattr(
        D,
        "select_codex_account",
        lambda **_kwargs: ("healthy-seat", []),
    )
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    capacity_accounts: list[str | None] = []
    monkeypatch.setattr(
        D,
        "_acquire_capacity",
        lambda args, **_kwargs: capacity_accounts.append(
            getattr(args, "_capacity_account", None)
        )
        or "lease-unpinned",
    )

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0

    assert resolve_calls == [("healthy-seat", child_id)]
    assert capacity_accounts == ["healthy-seat"]
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    assert worker["env"]["CODEX_HOME"] == str(target)
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["effective_account"] == "healthy-seat"
    assert child["codex_home"] == str(target)
    assert S.rollout_path(target, OTHER_CANONICAL_SESSION_ID) is not None
    assert S.rollout_path(source, OTHER_CANONICAL_SESSION_ID) == rollout


def test_sigterm_during_codex_snapshot_retry_exits_after_inline_watcher(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    dispatch_id = "sigterm-snapshot-retry"
    home = _dispatch_home(tmp_path, dispatch_id)
    _write_rollout(home)
    _write_parent_record(
        tmp_path,
        dispatch_id=dispatch_id,
        session_id=None,
        home=home,
    )
    tail = tmp_path / "worker.tail"
    tail.write_text("", encoding="utf-8")
    status_path = tmp_path / "worker.status.json"
    watcher_argv = [
        "goalflight_watch.py",
        "--pid",
        "99999999",
        "--tail",
        str(tail),
        "--status-json",
        str(status_path),
        "--dispatch-id",
        dispatch_id,
        "--agent",
        "codex",
        "--codex-dispatch-home-resolved",
        "--codex-dispatch-home",
        str(home),
        "--codex-home-owner-dispatch-id",
        dispatch_id,
        "--poll-secs",
        "0.01",
    ]
    ready_path = tmp_path / "resolver-entered"
    child_script = """
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, sys.argv[1])
watcher_argv = json.loads(sys.argv[2])
ready_path = Path(sys.argv[3])
sys.argv = watcher_argv
import goalflight_dispatch as D
import goalflight_watch as W
from types import SimpleNamespace

W.main()
def resolve_seat(_project_root, _account, _dispatch_id):
    ready_path.write_text("ready", encoding="utf-8")
    time.sleep(30)
    raise ValueError("simulated snapshot failure")

D._codex_seat_api = lambda: SimpleNamespace(resolve_codex_seat=resolve_seat)
D.select_codex_account = lambda **_kwargs: ("slow-seat", [])
D._resolve_codex_home_snapshot(Path.cwd(), None, "sigterm-snapshot-retry")
"""
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            child_script,
            str(ROOT / "scripts"),
            json.dumps(watcher_argv),
            str(ready_path),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while not ready_path.exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert ready_path.exists(), "snapshot retry did not start"
        child.send_signal(signal.SIGTERM)
        try:
            returncode = child.wait(timeout=2)
        except subprocess.TimeoutExpired:
            child.kill()
            returncode = child.wait(timeout=2)
        assert returncode == -signal.SIGTERM
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=2)


def test_unpinned_snapshot_stops_when_selector_repeats_failed_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    selections: list[set[str]] = []

    def select(*, exclude_accounts=None, **_kwargs):
        selections.append(set(exclude_accounts or set()))
        return "broken-seat", []

    def resolve_seat(_project_root, _account, _dispatch_id):
        raise ValueError("simulated snapshot failure")

    monkeypatch.setattr(D, "select_codex_account", select)
    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )

    with pytest.raises(D.DispatchUsageError, match="no other eligible account"):
        D._resolve_codex_home_snapshot(tmp_path, None, "repeated-selector")

    assert selections == [set(), {"broken-seat"}]


def test_cross_account_canonical_resume_without_rollout_fails_loudly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """No rollout, no resume: refuse before building anything for the new account."""
    parent_id = "codex-31568-1790103580"
    child_id = "cross-account-no-rollout-child"
    source, _rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="000003", with_rollout=False
    )
    _configure_account(tmp_path, "000002")
    before = _tree_snapshot(source)
    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue this exact session.\n", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(
        D,
        "resolve_codex_home",
        lambda *_a, **_k: pytest.fail(
            "no home may be built for the new account before the rollout is proven"
        ),
    )

    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=source,
            prompt=prompt,
            session_id=OTHER_CANONICAL_SESSION_ID,
            account="000002",
        )
    )

    assert rc == 64
    error = capsys.readouterr().err
    assert "rollout missing" in error
    assert OTHER_CANONICAL_SESSION_ID in error
    assert "Traceback" not in error
    assert _tree_snapshot(source) == before
    assert not _dispatch_home(tmp_path, child_id).exists()


def test_resume_explicit_host_account_uses_the_normal_codex_resolver(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        D, "_codex_seat_admission_reason", lambda _account: None, raising=False
    )
    parent_id = "host-login-parent"
    child_id = "host-login-child"
    home = _dispatch_home(tmp_path, parent_id)
    target = _dispatch_home(tmp_path, child_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record["effective_account"] = "source-account"
    L.write_record(record)
    _configure_account(tmp_path, "host-login")
    prompt = tmp_path / "host-login.md"
    prompt.write_text("Continue on the host login.\n", encoding="utf-8")
    calls: list[tuple[str | None, str]] = []

    def resolve_seat(_project_root: str, account: str | None, dispatch_id: str):
        calls.append((account, dispatch_id))
        assert dispatch_id == child_id
        target.mkdir(parents=True, exist_ok=True, mode=0o700)
        return str(target), "host-login"

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=home,
            prompt=prompt,
            session_id=SESSION_ID,
            account="host-login",
        )
    )

    assert rc == 0
    assert calls == [("host-login", child_id)]
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    assert worker["env"]["CODEX_HOME"] == str(target)
    assert S.rollout_path(home, SESSION_ID) is not None
    assert S.rollout_path(target, SESSION_ID) is not None
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["effective_account"] == "host-login"
    assert child["codex_home"] == str(target)
    assert child["codex_home_owner_dispatch_id"] == child_id


def test_resume_command_reuses_one_effective_account_preflight(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "single-preflight-parent"
    child_id = "single-preflight-child"
    source = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=source)
    record["effective_account"] = "source-account"
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--shape",
        "bash",
        "--cwd",
        str(tmp_path),
        "--in-place",
    ]
    L.write_record(record)
    _configure_account(tmp_path, "alias")
    prompt = tmp_path / "single-preflight.md"
    prompt.write_text("Continue exactly once.\n", encoding="utf-8")
    target = _dispatch_home(tmp_path, child_id)
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    calls: list[tuple[str | None, str]] = []

    def resolve(
        _project_root: Path,
        explicit_account: str | None,
        dispatch_id: str,
    ) -> tuple[str, str]:
        calls.append((explicit_account, dispatch_id))
        target.mkdir(parents=True, exist_ok=True)
        (target / "auth.json").write_text("effective-seat", encoding="utf-8")
        return str(target), "effective-seat"

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=resolve,
            cleanup_dispatch_home=lambda dispatch_id: target.exists()
            and shutil.rmtree(target),
        ),
    )
    monkeypatch.setattr(D, "resolve_codex_home", resolve)
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_reserve_resume_dispatch_id", lambda *_a, **_k: child_id)
    capacity_accounts: list[str | None] = []
    monkeypatch.setattr(
        D,
        "_acquire_capacity",
        lambda args, **_kwargs: capacity_accounts.append(
            getattr(args, "_capacity_account", None)
        )
        or "lease-resume",
    )

    assert D._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--account",
            "alias",
            "--unregistered-forced",
        ]
    ) == 0

    assert calls == [("alias", child_id)]
    assert capacity_accounts == ["effective-seat"]
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["effective_account"] == "effective-seat"
    assert child["codex_home"] == str(target)
    assert S.rollout_path(target, SESSION_ID) is not None


def test_grok_resume_rechecks_final_credential_owner_before_spawn(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "grok-restricted-parent"
    child_id = "grok-restricted-child"
    home = Path(os.environ["HOME"])
    restricted_home = home / ".goal-flight" / "accounts" / "restricted" / "grok"
    credential_dir = restricted_home / ".grok"
    credential_dir.mkdir(parents=True)
    (credential_dir / "auth.json").write_text("{}\n", encoding="utf-8")
    (credential_dir / "config.toml").write_text(
        '[cli]\n\n[ui]\npermission_mode = "always-approve"\n',
        encoding="utf-8",
    )
    private = tmp_path / "private-project"
    private.mkdir()
    subprocess.run(["git", "init", "-q", str(private)], check=True)
    subprocess.run(["git", "-C", str(private), "config", "user.name", "Test"], check=True)
    subprocess.run(
        ["git", "-C", str(private), "config", "user.email", "test@example.com"],
        check=True,
    )
    prompt = tmp_path / "grok-resume.md"
    prompt.write_text("Continue using the final credential owner.\n", encoding="utf-8")
    approved = tmp_path / "approved"
    approved.mkdir()
    subprocess.run(["git", "init", "-q", str(approved)], check=True)
    monkeypatch.setattr(
        D.goalflight_agent_limits,
        "LOCAL_OVERRIDES",
        {"account_project_allowlist": {"grok": {"restricted": [str(approved)]}}},
    )
    monkeypatch.setattr(D.goalflight_agent_limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)
    monkeypatch.setattr(
        D.goalflight_agent_limits,
        "ACCOUNT_PROJECT_ALLOWLIST_LOAD_ERROR",
        None,
        raising=False,
    )
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)
    parent_record = {
        "schema": L.SCHEMA,
        "dispatch_id": parent_id,
        "agent": "grok-code",
        "engine": "grok",
        "shape": "bash",
        "account": "public",
        "effective_account": "public",
        "engine_session_id": SESSION_ID,
        "worker_cwd": str(private),
        "project_root": str(private),
        "state": "blocked",
        "terminal_state": "blocked",
        "started_at": L.utc_now(),
        "status_path": str(tmp_path / f"{parent_id}.status.json"),
    }
    L.write_record(parent_record)
    session_dir = tmp_path / "source-session"
    session_dir.mkdir()
    monkeypatch.setattr(D, "_seat_session_dir", lambda *_args, **_kwargs: session_dir)
    monkeypatch.setattr(D, "_revalidate_resume_claim", lambda **_kwargs: None)
    args = D._build_launch_parser().parse_args(
        [
            "--agent", "grok-code",
            "--shape", "bash",
            "--dispatch-id", child_id,
            "--parent-dispatch-id", parent_id,
            "--engine-session-id", SESSION_ID,
            "--cwd", str(private),
            "--in-place",
            "--worktree", "off",
            "--prompt-file", str(prompt),
            "--tail", str(tmp_path / f"{child_id}.tail"),
            "--status-json", str(tmp_path / f"{child_id}.status.json"),
            "--account", "public",
            "--unregistered-forced",
        ]
    )
    args.task_ids = []
    args.project_root = str(private)
    args._original_argv = []
    args._capacity_account = "public"
    resume_plan = {
        "args": args,
        "account_env": {
            "HOME": str(restricted_home),
            "GROK_HOME": str(credential_dir),
        },
        "capacity_account": "public",
        "dispatch_id": child_id,
        "source": {
            "engine": "grok",
            "agent": "grok-code",
            "shape": "bash",
            "session_id": SESSION_ID,
            "record": {
                "dispatch_id": parent_id,
                "agent": "grok-code",
                "engine": "grok",
                "shape": "bash",
                "account": "public",
                "effective_account": "public",
                "worker_cwd": str(private),
                "project_root": str(private),
            },
        },
    }

    rc = D.main(["--agent", "grok-code", "--prompt-file", str(prompt)], resume_plan=resume_plan)

    assert rc == 64
    error = capsys.readouterr().err
    assert "restricted to an allowlist" in error, error
    assert spawn_calls == []


def test_dispatch_grok_allowlist_uses_the_worker_cwd_not_declared_project_root(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    child_id = "grok-worker-cwd-allowlist-refusal"
    home = Path(os.environ["HOME"])
    grok_home = home / ".goal-flight" / "accounts" / "restricted" / "grok"
    grok_credentials = grok_home / ".grok"
    grok_credentials.mkdir(parents=True)
    (grok_credentials / "auth.json").write_text("{}\n", encoding="utf-8")
    (grok_credentials / "config.toml").write_text(
        '[cli]\n\n[ui]\npermission_mode = "always-approve"\n',
        encoding="utf-8",
    )
    approved = tmp_path / "approved"
    private = tmp_path / "private"
    approved.mkdir()
    private.mkdir()
    subprocess.run(["git", "init", "-q", str(approved)], check=True)
    subprocess.run(["git", "init", "-q", str(private)], check=True)
    prompt = tmp_path / "worker-cwd.md"
    prompt.write_text("Run with the actual worker cwd.\n", encoding="utf-8")
    monkeypatch.setattr(
        D.goalflight_agent_limits,
        "LOCAL_OVERRIDES",
        {"account_project_allowlist": {"grok": {"restricted": [str(approved)]}}},
    )
    monkeypatch.setattr(D.goalflight_agent_limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)
    monkeypatch.setattr(
        D.goalflight_capacity,
        "ACCOUNT_CAPS",
        {"grok": {"restricted": 10, "default": 50}},
    )
    build_parser = D._build_launch_parser

    def parser_with_declared_project_root():
        parser = build_parser()
        parser.set_defaults(project_root=str(approved))
        return parser

    monkeypatch.setattr(D, "_build_launch_parser", parser_with_declared_project_root)
    monkeypatch.chdir(private)
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        [
            "--agent", "grok-code",
            "--shape", "bash",
            "--dispatch-id", child_id,
            "--worktree", "off",
            "--prompt-file", str(prompt),
            "--tail", str(tmp_path / f"{child_id}.tail"),
            "--status-json", str(tmp_path / f"{child_id}.status.json"),
            "--account", "restricted",
            "--launch-detached",
            "--unregistered-forced",
        ]
    )

    assert rc == 64
    assert "restricted to an allowlist" in capsys.readouterr().err
    assert spawn_calls == []


@pytest.mark.parametrize("account", ["gmail", "./gmail", "gmail/", "GMAIL"])
@pytest.mark.parametrize("restriction", ["account_cap", "project_allowlist"])
def test_dispatch_launch_uses_grok_account_identity_for_cap_and_allowlist(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    account: str,
    restriction: str,
) -> None:
    child_id = f"account-alias-{restriction}-{account.replace('/', 'slash')}"
    home = Path(os.environ["HOME"])
    grok_home = home / ".goal-flight" / "accounts" / "gmail" / "grok"
    auth = grok_home / ".grok" / "auth.json"
    auth.parent.mkdir(parents=True, exist_ok=True)
    auth.write_text("{}\n", encoding="utf-8")
    (auth.parent / "config.toml").write_text(
        '[ui]\npermission_mode = "always-approve"\n', encoding="utf-8"
    )
    accounts = home / ".goal-flight" / "accounts"
    if account == "GMAIL" and not (accounts / "GMAIL").exists():
        (accounts / "GMAIL").symlink_to(accounts / "gmail", target_is_directory=True)
    project = tmp_path / "project"
    project.mkdir()
    subprocess.run(["git", "init", "-q", str(project)], check=True)
    prompt = tmp_path / f"{child_id}.md"
    prompt.write_text("Run on the configured account.\n", encoding="utf-8")
    monkeypatch.setattr(
        D.goalflight_capacity,
        "ACCOUNT_CAPS",
        {"grok": {"gmail": 0 if restriction == "account_cap" else 10, "default": 50}},
    )
    expected = "cap=0"
    if restriction == "project_allowlist":
        monkeypatch.setattr(
            D.goalflight_agent_limits,
            "LOCAL_OVERRIDES",
            {"account_project_allowlist": {"grok": {"gmail": [str(project)]}}},
        )
        expected = "restricted to an allowlist"
    else:
        monkeypatch.setattr(D.goalflight_agent_limits, "LOCAL_OVERRIDES", {})
    monkeypatch.setattr(D.goalflight_agent_limits, "LOCAL_OVERRIDES_LOAD_ERROR", None)
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        [
            "--agent", "grok-code",
            "--shape", "bash",
            "--dispatch-id", child_id,
            "--cwd", str(project),
            "--in-place",
            "--prompt-file", str(prompt),
            "--tail", str(tmp_path / f"{child_id}.tail"),
            "--status-json", str(tmp_path / f"{child_id}.status.json"),
            "--account", account,
            "--launch-detached",
            "--unregistered-forced",
        ]
    )

    if restriction == "account_cap":
        assert rc == 64
        assert expected in capsys.readouterr().err
        assert spawn_calls == []
    else:
        assert rc == 0
        capsys.readouterr()
        assert any(call["label"] == "worker" for call in spawn_calls)


def test_reconstructed_codex_resume_checks_home_under_publication_lock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    parent_id = "reconstructed-resume-parent"
    home = tmp_path / "reaped-home"
    record = {
        "dispatch_id": parent_id,
        "engine": "codex",
        "codex_session_id": SESSION_ID,
        "codex_home": str(home),
    }
    monkeypatch.setattr(D, "_find_dispatch_record", lambda _dispatch_id: record)
    lock_calls = []

    @contextlib.contextmanager
    def resume_lock(locked_home, session_id):
        lock_calls.append((locked_home, session_id))
        yield

    monkeypatch.setattr(D, "_codex_resume_lock", resume_lock)
    args = SimpleNamespace(
        parent_dispatch_id=parent_id,
        dispatch_id="reconstructed-child",
        engine="codex",
        resume_reconstruction=True,
        codex_resume_home=str(home),
        codex_session_id=SESSION_ID,
    )

    with pytest.raises(D.DispatchUsageError, match="resume home was reaped"):
        with D._resume_publication_lock(args):
            pytest.fail("publication yielded for a missing Codex home")

    assert lock_calls == [(home, SESSION_ID)]


def test_sweep_report_only_home_allows_resume_publication(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "sweep-resume-race-parent"
    child_id = "sweep-resume-race-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record["ended_at"] = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=3)
    ).isoformat().replace("+00:00", "Z")
    L.write_record(record)
    prompt = tmp_path / "sweep-resume-race.md"
    prompt.write_text("Resume this source.", encoding="utf-8")
    _stub_forked_runtime(monkeypatch, tmp_path, home)
    monkeypatch.setattr(D, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(D, "_default_dispatch_id", lambda *_args: child_id)
    monkeypatch.setattr(R, "DISPATCH_ARTIFACT_BUDGET_BYTES", 0)
    legacy_scratch = tmp_path / "legacy-claude-scratch"
    legacy_scratch.mkdir()
    monkeypatch.setattr(
        R,
        "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, census_diagnostics=None: {
            os.path.abspath(path): (True, "test-clear") for path in paths
        },
    )
    monkeypatch.setattr(R, "_scratch_process_group_alive", lambda *_args, **_kwargs: False)

    def stamp_controller(args, _project_root, *, allow_claim=True):
        args.controller_label = "home-owner-refusal-controller"
        args.controller_session_id = "home-owner-refusal-session"
        args._controller_beacon_pid = os.getpid()
        return {"reason": "test-stamp"}

    monkeypatch.setattr(D, "_stamp_controller_session", stamp_controller)

    def sweep_validated_source(source_home, session_id, dispatch_id) -> None:
        assert source_home == home
        assert session_id == SESSION_ID
        assert dispatch_id == parent_id
        ctx = mp.get_context("fork")
        reports = ctx.Queue()

        def sweep() -> None:
            reports.put(
                R._run_dispatch_retention(
                    homes_dir=Path(os.environ["GOALFLIGHT_CODEX_STATE_DIR"])
                    / "dispatch-homes",
                    ledger_dir=L.runs_dir(create=True),
                    dispatch_dir=D._dispatch_base_dir(),
                    pidfile_dir=D.goalflight_dispatch_paths.pidfile_dir(),
                    legacy_scratch_dir=legacy_scratch,
                    now=(
                        dt.datetime.now(dt.timezone.utc)
                        + dt.timedelta(hours=3)
                    ),
                    identity_probe=lambda _row: (False, "dead"),
                )
            )

        process = ctx.Process(target=sweep)
        process.start()
        try:
            report = reports.get(timeout=5)
        finally:
            process.join(timeout=5)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
        assert process.exitcode == 0
        reports.close()
        reports.join_thread()
        # Round 10 keeps whole-home deletion report-only during the resume race.
        assert report["deleted_count"] == 0

    monkeypatch.setattr(D, "_CODEX_RESUME_CLAIM_VALIDATED_HOOK", sweep_validated_source)

    result = D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    )

    assert result == 0
    assert home.is_dir()
    child = L.read_record(child_id)
    assert child is not None
    assert child["controller_label"] == "home-owner-refusal-controller"
    assert child["controller_session_id"] == "home-owner-refusal-session"
    assert child["controller_pid"] == os.getpid()


def test_resume_account_refusal_rolls_back_auto_id_and_stamps_controller(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "rollback-account-parent"
    child_id = "rollback-account-child"
    source = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=source)
    record["effective_account"] = "source-account"
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--shape",
        "bash",
        "--cwd",
        str(tmp_path),
    ]
    L.write_record(record)
    prompt = tmp_path / "rollback-account.md"
    prompt.write_text("Continue.\n", encoding="utf-8")

    def resolve_seat(_project_root: str, _account: str | None, _dispatch_id: str):
        return None, None

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)
    def stamp_controller(args, _project_root, *, allow_claim=True):
        args.controller_label = "resume-refusal-controller"
        args.controller_session_id = "resume-refusal-session"
        args._controller_beacon_pid = os.getpid()
        return {"reason": "test-stamp"}

    monkeypatch.setattr(D, "_stamp_controller_session", stamp_controller)

    rc = D._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--account",
            "missing-seat",
        ]
    )

    assert rc == 64
    assert "missing-seat" in capsys.readouterr().err
    reservations = D._dispatch_base_dir() / ".dispatch-ids"
    assert not (reservations / f"{child_id}.json").exists()
    _assert_prelaunch_failed(child_id)
    record = L.read_record(child_id)
    assert record is not None
    assert record["controller_label"] == "resume-refusal-controller"
    assert record["controller_session_id"] == "resume-refusal-session"
    assert record["controller_pid"] == os.getpid()
    assert not _dispatch_home(tmp_path, child_id).exists()


@pytest.mark.parametrize(
    ("existing_state", "existing_terminal_state", "description"),
    [
        ("running", "unknown", "non-terminal"),
        ("complete", "complete", "terminal"),
    ],
)
def test_resume_replayed_child_id_refuses_before_account_home_build(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    existing_state: str,
    existing_terminal_state: str,
    description: str,
) -> None:
    parent_id = "replay-parent"
    child_id = "replay-child"
    source = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=source)
    existing = _write_parent_record(
        tmp_path,
        dispatch_id=child_id,
        session_id=OTHER_CANONICAL_SESSION_ID,
        home=_dispatch_home(tmp_path, child_id),
    )
    existing.update(
        {
            "state": existing_state,
            "terminal_state": existing_terminal_state,
            "parent_dispatch_id": parent_id,
        }
    )
    L.write_record(existing)
    existing_home = _dispatch_home(tmp_path, child_id)
    _write_rollout(existing_home, OTHER_CANONICAL_SESSION_ID)
    _configure_account(tmp_path, "new-account")
    prompt = tmp_path / "replay.md"
    prompt.write_text(
        "Continue without rebuilding the replayed child.\n", encoding="utf-8"
    )
    monkeypatch.setattr(D, "_reserve_resume_dispatch_id", lambda *_a, **_k: child_id)
    monkeypatch.setattr(D, "_codex_seat_api", lambda: SimpleNamespace())
    monkeypatch.setattr(
        D,
        "resolve_codex_home",
        lambda *_a, **_k: pytest.fail("replayed child must refuse before home build"),
    )

    rc = D.main(
        [
            "--agent",
            "codex",
            "--shape",
            "bash",
            "--dispatch-id",
            child_id,
            "--parent-dispatch-id",
            parent_id,
            "--codex-session-id",
            SESSION_ID,
            "--engine-session-id",
            SESSION_ID,
            "--codex-resume-home",
            str(source),
            "--codex-home-owner-dispatch-id",
            parent_id,
            "--prompt-file",
            str(prompt),
            "--account",
            "new-account",
            "--unregistered-forced",
        ]
    )

    assert rc == 64
    assert f"already has a {description} ledger record" in capsys.readouterr().err
    assert S.rollout_path(existing_home, OTHER_CANONICAL_SESSION_ID) is not None


def test_resume_legacy_controller_label_is_enforced_from_argv(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "legacy-label-parent"
    source = _dispatch_home(tmp_path, parent_id)
    _write_rollout(source)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=source)
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--cwd",
        str(tmp_path),
        "--controller-label",
        "old-label",
        "--controller-label=newer-label",
    ]
    L.write_record(record)
    prompt = tmp_path / "legacy-label.md"
    prompt.write_text("Continue.\n", encoding="utf-8")
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "legacy controller-label mismatch must refuse before reservation"
        ),
    )

    rc = D._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--controller-label",
            "new-label",
        ]
    )

    assert rc == 64
    assert capsys.readouterr().err == (
        "goalflight_dispatch: resume refused: --controller-label 'new-label' "
        "does not match the recorded controller label 'newer-label'\n"
    )


def test_resume_account_resolution_refuses_before_ledger_or_seat_mutation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "unresolvable-account-parent"
    child_id = "unresolvable-account-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record["effective_account"] = "source-account"
    L.write_record(record)
    _configure_account(tmp_path, "missing-seat")
    prompt = tmp_path / "missing-seat.md"
    prompt.write_text("Continue.\n", encoding="utf-8")

    def resolve_seat(_project_root: str, _account: str | None, _dispatch_id: str):
        return None, None

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )

    rc = D.main(
        _canonical_resume_argv(
            tmp_path,
            parent_id=parent_id,
            child_id=child_id,
            home=home,
            prompt=prompt,
            session_id=SESSION_ID,
            account="missing-seat",
        )
    )

    assert rc == 64
    assert "missing-seat" in capsys.readouterr().err
    _assert_prelaunch_failed(child_id)
    assert not (tmp_path / "worktrees").exists()


def test_unpinned_resume_resolves_account_before_seat_then_reuses_cwd(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "snapshot-failure-parent"
    failed_child = "snapshot-failure-child"
    resumed_child = "snapshot-retry-child"
    source, _rollout = _write_canonical_parent(
        tmp_path, parent_id=parent_id, account="source-account"
    )
    prompt = tmp_path / "snapshot-resume.md"
    prompt.write_text("Continue in the current checkout.\n", encoding="utf-8")
    phase = {"retry": False}
    admissions: list[str] = []
    _stub_detached_runtime(monkeypatch)

    def select_account(*, exclude_accounts=None, **_kwargs):
        candidates = ["healthy"] if phase["retry"] else ["broken"]
        selected = next(
            (account for account in candidates if account not in (exclude_accounts or set())),
            None,
        )
        return selected, []

    def resolve_seat(_project_root: str, account: str | None, dispatch_id: str):
        if account == "broken":
            raise ValueError("short access horizon")
        if account is None:
            return None, None
        target = _dispatch_home(tmp_path, dispatch_id)
        target.mkdir(parents=True, exist_ok=True, mode=0o700)
        (target / "auth.json").write_text("test account", encoding="utf-8")
        return str(target), account

    monkeypatch.setattr(D, "select_codex_account", select_account)
    monkeypatch.setattr(
        D, "_codex_seat_api", lambda: SimpleNamespace(resolve_codex_seat=resolve_seat)
    )
    monkeypatch.setattr(
        D,
        "_admit_dispatch_worktree",
        lambda args: admissions.append(str(args.cwd)) or None,
    )

    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", failed_child)
    failed = D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    )

    assert failed == 64
    assert "broken" in capsys.readouterr().err
    assert admissions == []
    failed_record = L.read_record(failed_child)
    assert failed_record is not None
    assert failed_record["state"] == "prelaunch_failed"
    assert failed_record["prelaunch_failure"] is True
    assert failed_record["worker_still_alive"] is False
    assert failed_record.get("worker_pid") is None
    assert failed_record.get("worker_cwd") is None
    assert failed_record.get("worktree_path") is None
    failed_status = json.loads(
        Path(failed_record["status_path"]).read_text(encoding="utf-8")
    )
    assert failed_status["state"] == "prelaunch_failed"
    assert failed_status["prelaunch_failure"] is True
    assert failed_status["worker_alive"] is False
    assert failed_status.get("worktree_path") is None

    phase["retry"] = True
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", resumed_child)
    succeeded = D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    )

    assert succeeded == 0
    assert admissions == [str(tmp_path)]
    assert L.record_path(resumed_child).is_file()


def test_launch_without_recordable_codex_home_warns_not_resumable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dispatch_id = "codex-no-recordable-home"
    prompt = tmp_path / "no-home.md"
    prompt.write_text("Do isolated work.\n", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_codex_seat_api", lambda: None)

    rc = D.main(
        [
            "--agent",
            "codex",
            "--unregistered-forced",
            "--shape",
            "bash",
            "--dispatch-id",
            dispatch_id,
            "--cwd",
            str(tmp_path),
            "--in-place",
            "--prompt-file",
            str(prompt),
            "--tail",
            str(tmp_path / f"{dispatch_id}.tail"),
            "--status-json",
            str(tmp_path / f"{dispatch_id}.status.json"),
            "--launch-detached",
        ]
    )

    assert rc == 0
    assert (
        f"goalflight_dispatch: dispatch {dispatch_id} will not be resumable: "
        "no recordable codex home\n"
    ) in capsys.readouterr().err


def test_resume_argv_places_flags_before_subcommand_and_feeds_prompt_via_stdin(
    tmp_path: Path,
) -> None:
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply the reviewed revisions.", encoding="utf-8")
    args = SimpleNamespace(
        agent="codex",
        codex_session_id=SESSION_ID,
        parent_dispatch_id="parent-dispatch",
        cwd=str(tmp_path),
        model=None,
        os_sandbox=None,
        read_only=False,
    )

    argv, stdin_path = D.build_worker(args, str(prompt), [])

    resume_index = argv.index("resume")
    assert argv[:2] == ["codex", "exec"]
    assert argv.index("--skip-git-repo-check") < resume_index
    assert argv.index("--sandbox") < resume_index
    assert argv.index("-c") < resume_index
    assert argv.index("-C") < resume_index
    assert argv[resume_index:] == [
        "resume",
        SESSION_ID,
        "-",  # prompt via stdin: argv would truncate long revision lists
    ]
    # The prompt is fed from a file, so codex never blocks waiting on EOF and a
    # long revision list cannot overflow argv.
    assert stdin_path == str(prompt)


def test_resume_verb_passes_lineage_and_tasks_to_normal_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "verb-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record["model"] = "recorded-model"
    record["reasoning_effort"] = "low"
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--model",
        "recorded-model",
        "--reasoning-effort",
        "low",
        "--task",
        "t-123",
        "--cwd",
        str(tmp_path),
    ]
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Revise the implementation.", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: "codex-resume-child",
    )
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )

    assert D._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--model",
            "gpt-5.6",
            "--reasoning-effort",
            "xhigh",
            "--unregistered-forced",
            "--controller-label",
            "resume-test",
            "--controller-pid",
            "12345",
            "--controller-session-id",
            "resume-test-nonce",
        ]
    ) == 0

    launch = captured[0]
    assert launch[launch.index("--dispatch-id") + 1] == "codex-resume-child"
    assert launch[launch.index("--parent-dispatch-id") + 1] == parent_id
    assert launch[launch.index("--codex-session-id") + 1] == SESSION_ID
    assert launch[launch.index("--engine-session-id") + 1] == SESSION_ID
    assert launch[launch.index("--codex-resume-home") + 1] == str(home)
    assert (
        launch[launch.index("--codex-home-owner-dispatch-id") + 1]
        == parent_id
    )
    assert launch[launch.index("--task") + 1] == "t-123"
    assert "--unregistered-forced" in launch
    assert launch[launch.index("--controller-label") + 1] == "resume-test"
    assert launch[launch.index("--controller-pid") + 1] == "12345"
    assert launch[launch.index("--controller-session-id") + 1] == (
        "resume-test-nonce"
    )
    assert launch.count("--model") == 1
    assert launch[launch.index("--model") + 1] == "gpt-5.6"
    assert launch.count("--reasoning-effort") == 1
    assert launch[launch.index("--reasoning-effort") + 1] == "xhigh"
    assert "--account" not in launch


def test_resume_reconnects_through_current_controller_after_restart(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "stale-controller-parent"
    child_id = "stale-controller-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "controller_label": "resume-controller",
            "controller_pid": 17677,
            "controller_session_id": "old-controller-session",
            "dispatch_argv": [
                "--agent",
                "codex",
                "--cwd",
                str(tmp_path),
                "--in-place",
                "--controller-label",
                "resume-controller",
                "--controller-beacon-pid",
                "17677",
                "--controller-session-id",
                "old-controller-session",
            ],
        }
    )
    L.write_record(record)
    authority = J.open_or_create_journal(tmp_path)
    principal = L.process_identity(os.getpid())
    assert principal is not None
    claimed = authority.claim_or_renew_lease(
        "resume-controller",
        principal=principal,
    )
    assert claimed.committed and claimed.value is not None
    holder = wake.register_lease_holder(
        tmp_path,
        controller_label="resume-controller",
        lease_nonce=claimed.value.nonce,
    )
    prompt = tmp_path / "restart-resume.md"
    prompt.write_text("Continue after the controller restart.\n", encoding="utf-8")
    monkeypatch.setattr(D, "_reserve_resume_dispatch_id", lambda *_a, **_k: child_id)
    _stub_detached_runtime(monkeypatch)

    try:
        assert D._cmd_resume([parent_id, "--prompt-file", str(prompt)]) == 0
    finally:
        holder.close()


def test_resume_legacy_duplicate_model_flags_keep_last_occurrence(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "legacy-duplicate-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.pop("model", None)
    record.pop("reasoning_effort", None)
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--model",
        "old-model",
        "--model=new-model",
        "--reasoning-effort",
        "low",
        "--reasoning-effort=max",
        "--cwd",
        str(tmp_path),
    ]
    L.write_record(record)
    prompt = tmp_path / "legacy-duplicate.md"
    prompt.write_text("Continue.\n", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: "legacy-duplicate-child",
    )
    monkeypatch.setattr(D, "_validate_codex_reasoning_effort", lambda *_args: None)
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0

    launch = captured[0]
    assert launch.count("--model") == 1
    assert launch[launch.index("--model") + 1] == "new-model"
    assert launch.count("--reasoning-effort") == 1
    assert launch[launch.index("--reasoning-effort") + 1] == "max"


def test_resume_refuses_child_id_reserved_in_journal_before_launch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "journal-parent"
    child_id = "journal-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    authority = J.open_or_create_journal(tmp_path)
    prepared = authority.prepare_attempt(child_id)
    assert prepared.committed and prepared.value is not None
    prompt = tmp_path / "journal-resume.md"
    prompt.write_text("Continue after the journal check.\n", encoding="utf-8")
    launched: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(
            resolve_codex_seat=lambda _root, account, dispatch_id: (
                str(_dispatch_home(tmp_path, dispatch_id)),
                account,
            )
        ),
    )
    monkeypatch.setattr(D, "_default_dispatch_id", lambda _agent: child_id)
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: launched.append(list(argv or [])) or 0,
    )

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 64

    assert launched == []
    assert not L.record_path(child_id).exists()
    assert "already has a journal attempt" in capsys.readouterr().err


def test_direct_resume_journal_fence_uses_parent_project_root(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "direct-journal-parent"
    child_id = "direct-journal-child"
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": parent_id,
            "agent": "grok-code",
            "engine": "grok",
            "shape": "bash",
            "state": "blocked",
            "terminal_state": "blocked",
            "project_root": str(tmp_path),
            "engine_session_id": SESSION_ID,
        }
    )
    prompt = tmp_path / "direct-journal.md"
    prompt.write_text("Continue.\n", encoding="utf-8")
    seen: list[tuple[str, str | Path | None]] = []

    def fence(dispatch_id: str, *, project_root=None) -> None:
        seen.append((dispatch_id, project_root))
        raise D.DispatchUsageError("journal fence")

    monkeypatch.setattr(D, "_refuse_existing_dispatch_id_for_resume", fence)

    assert D.main(
        [
            "--agent",
            "grok-code",
            "--shape",
            "bash",
            "--dispatch-id",
            child_id,
            "--parent-dispatch-id",
            parent_id,
            "--engine-session-id",
            SESSION_ID,
            "--cwd",
            str(tmp_path),
            "--prompt-file",
            str(prompt),
            "--unregistered-forced",
        ]
    ) == 64
    assert seen == [(child_id, str(tmp_path))]


def test_resume_final_id_reservation_does_not_suffix_the_fenced_id(
    tmp_path: Path,
) -> None:
    child_id = "exact-resume-child"
    ids = tmp_path / ".dispatch-ids"
    ids.mkdir(parents=True)
    (ids / f"{child_id}.json").write_text("reserved\n", encoding="utf-8")

    with pytest.raises(D.DispatchUsageError, match="reserved concurrently"):
        D._reserve_resume_dispatch_id("codex", tmp_path, child_id)
    assert not (ids / f"{child_id}-2.json").exists()


def test_resume_explicit_controller_beacon_replaces_recorded_identity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "explicit-controller-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record["dispatch_argv"] = [
        "--agent",
        "codex",
        "--cwd",
        str(tmp_path),
        "--controller-label",
        "resume-controller",
        "--controller-beacon-pid",
        "17677",
        "--controller-session-id",
        "old-controller-session",
    ]
    L.write_record(record)
    prompt = tmp_path / "explicit-controller.md"
    prompt.write_text("Continue.\n", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(D, "_default_dispatch_id", lambda _agent: "explicit-child")
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )

    assert D._cmd_resume(
        [
            parent_id,
            "--prompt-file",
            str(prompt),
            "--controller-beacon-pid",
            "38272",
        ]
    ) == 0

    launch = captured[0]
    assert launch[launch.index("--controller-beacon-pid") + 1] == "38272"
    assert "--controller-pid" not in launch
    assert "--controller-session-id" not in launch


def test_resumed_dispatch_refuses_without_live_controller(
    tmp_path: Path,
) -> None:
    parent_id = "no-live-controller-parent"
    prompt = tmp_path / "no-live-controller.md"
    prompt.write_text("Continue.\n", encoding="utf-8")
    source = {
        "record": {
            "worker_cwd": str(tmp_path),
            "controller_label": "resume-controller",
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--cwd",
                str(tmp_path),
                "--controller-label",
                "resume-controller",
                "--controller-beacon-pid",
                "17677",
                "--controller-session-id",
                "old-controller-session",
            ],
        },
        "engine": "grok",
        "agent": "grok-code",
        "shape": "bash",
        "session_id": "grok-resume-session",
    }
    resume_args = SimpleNamespace(
        dispatch_id=parent_id,
        cwd=None,
        unregistered_forced=False,
        controller_label=None,
        controller_beacon_pid=None,
        controller_pid=None,
        controller_session_id=None,
        account=None,
        os_sandbox=None,
        ignore_git_warn=True,
    )
    launch = D._resume_launch_argv(
        source,
        child_dispatch_id="no-live-controller-child",
        prompt_path=prompt,
        resume_args=resume_args,
    )
    assert launch.count("--ignore-git-warn") == 1
    args = D._build_launch_parser().parse_args(launch)
    D._stamp_controller_session(args, tmp_path)

    with pytest.raises(D.DispatchUsageError) as error:
        D._prepare_attempt_controller_registration(args, tmp_path)

    assert "controller not connected; reconnect as:" in str(error.value)
    assert "resume-controller" in str(error.value)


def test_resume_by_single_registered_controller_records_owner(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "owned-resume-parent"
    child_id = "owned-resume-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "owned-resume.md"
    prompt.write_text("Continue the registered turn.", encoding="utf-8")
    authority = J.open_or_create_journal(tmp_path)
    principal = L.process_identity(os.getpid())
    assert principal is not None
    claimed = authority.claim_or_renew_lease(
        "resume-controller",
        principal=principal,
    )
    assert claimed.committed and claimed.value is not None
    holder = wake.register_lease_holder(
        tmp_path,
        controller_label="resume-controller",
        lease_nonce=claimed.value.nonce,
    )
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: child_id,
    )
    _spawn_calls, leases = _stub_detached_runtime(monkeypatch)

    try:
        rc = D._cmd_resume([parent_id, "--prompt-file", str(prompt)])
    finally:
        holder.close()

    assert rc == 0
    assert leases == ["lease-resume"]
    record = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert record["controller_label"] == "resume-controller"
    assert record["controller_session_id"] == claimed.value.nonce
    owner = authority.read_all(
        """SELECT owner_controller_label, owner_session_digest
           FROM dispatch_attempts WHERE dispatch_id = ?""",
        (child_id,),
    )[0]
    assert owner["owner_controller_label"] == "resume-controller"
    assert owner["owner_session_digest"] == wake.controller_session_digest(
        claimed.value.nonce
    )


def test_resumed_turn_uses_normal_tracking_surfaces(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "tracked-parent"
    child_id = "tracked-child"
    config = tmp_path / ".goal-flight" / "remote-ci.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"runner": {
        "heavy_command_ids": ["resume-project-gate"]
    }}), encoding="utf-8")
    monkeypatch.delenv("GOALFLIGHT_REMOTE_CI_CONFIG", raising=False)
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revision one.", encoding="utf-8")
    tail = tmp_path / "child.tail"
    status_path = tmp_path / "child.status.json"
    spawn_calls, leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        [
            "--agent",
            "codex",
            "--unregistered-forced",
            "--shape",
            "bash",
            "--dispatch-id",
            child_id,
            "--cwd",
            str(tmp_path),
            "--in-place",
            "--prompt-file",
            str(prompt),
            "--tail",
            str(tail),
            "--status-json",
            str(status_path),
            "--parent-dispatch-id",
            parent_id,
            "--codex-session-id",
            SESSION_ID,
            "--codex-resume-home",
            str(home),
            "--codex-home-owner-dispatch-id",
            parent_id,
            "--model",
            "gpt-5.6",
            "--reasoning-effort",
            "xhigh",
            "--launch-detached",
        ]
    )

    assert rc == 0
    assert leases == ["lease-resume"]
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    watcher = next(call for call in spawn_calls if call["label"] == "watcher")
    assert worker["env"]["CODEX_HOME"] == str(home)
    assert worker["stdin_path"] is not None  # prompt fed from file, not argv
    assembled_prompt = Path(worker["stdin_path"]).read_text(encoding="utf-8")
    assert f"exact dispatch id `{child_id}`" in assembled_prompt
    assert assembled_prompt.count(
        "Remote CI: run test suites and other heavy CPU"
    ) == 1
    assert '"$GOALFLIGHT_REMOTE_RUN" --kind gate --cmd-id resume-project-gate' in assembled_prompt
    assert worker["argv"][worker["argv"].index("resume") + 1] == SESSION_ID
    assert worker["argv"].count("--model") == 1
    assert worker["argv"][worker["argv"].index("--model") + 1] == "gpt-5.6"
    assert '-c' in worker["argv"]
    assert 'model_reasoning_effort="xhigh"' in worker["argv"]
    assert (
        watcher["argv"][watcher["argv"].index("--codex-dispatch-home") + 1]
        == str(home)
    )
    assert "--codex-session-id" in watcher["argv"]
    assert "--parent-dispatch-id" in watcher["argv"]

    ledger = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    status = json.loads(status_path.read_text(encoding="utf-8"))
    assert ledger["state"] == "running"
    assert ledger["lease_id"] == "lease-resume"
    assert ledger["parent_dispatch_id"] == parent_id
    assert ledger["codex_session_id"] == SESSION_ID
    assert ledger["codex_home"] == str(home)
    assert ledger["codex_home_owner_dispatch_id"] == parent_id
    assert ledger["effective_account"] == "old-seat"
    assert ledger["model"] == "gpt-5.6"
    assert ledger["reasoning_effort"] == "xhigh"
    assert status["state"] == "starting"
    assert status["parent_dispatch_id"] == parent_id
    assert status["codex_session_id"] == SESSION_ID
    assert status["codex_home"] == str(home)
    assert status["codex_home_owner_dispatch_id"] == parent_id
    assert status["model"] == "gpt-5.6"
    assert status["reasoning_effort"] == "xhigh"
    aggregate = next(
        row
        for row in L.status_payload()["records"]
        if row["dispatch_id"] == child_id
    )
    assert aggregate["parent_dispatch_id"] == parent_id
    assert aggregate["codex_session_id"] == SESSION_ID
    assert aggregate["codex_home"] == str(home)
    assert aggregate["codex_home_owner_dispatch_id"] == parent_id


def test_concurrent_resumes_claim_before_capacity_and_only_one_launches(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Concurrent preflight passes; only one publishes a child row."""
    parent_id = "concurrent-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply the same revision once.", encoding="utf-8")
    markers = _stub_forked_runtime(monkeypatch, tmp_path, home)
    ctx = mp.get_context("fork")

    original_validate = D._validate_codex_resume_source
    claim_entries = ctx.Value("i", 0)
    validation_owner_pid = ctx.Value("i", 0)
    first_claim_validation = ctx.Event()
    second_claim_validation = ctx.Event()
    second_process_validation = ctx.Event()
    release_first_claim = ctx.Event()
    release_second_claim = ctx.Event()
    durable_claimed = ctx.Event()
    release_durable_claim = ctx.Event()

    def synchronized_validate(*args, **kwargs):
        pid = os.getpid()
        with validation_owner_pid.get_lock():
            if validation_owner_pid.value == 0:
                validation_owner_pid.value = pid
            elif validation_owner_pid.value != pid:
                second_process_validation.set()
        result = original_validate(*args, **kwargs)
        return result

    def claim_validated(*_args) -> None:
        with claim_entries.get_lock():
            claim_entries.value += 1
            entry = claim_entries.value
        if entry == 1:
            first_claim_validation.set()
            assert release_first_claim.wait(timeout=5)
        else:
            second_claim_validation.set()
            assert release_second_claim.wait(timeout=5)

    def pause_after_durable_claim(*_args) -> None:
        durable_claimed.set()
        assert release_durable_claim.wait(timeout=5)

    monkeypatch.setattr(D, "_validate_codex_resume_source", synchronized_validate)
    monkeypatch.setattr(D, "_CODEX_RESUME_CLAIM_VALIDATED_HOOK", claim_validated)
    monkeypatch.setattr(D, "_CODEX_RESUME_DURABLE_CLAIM_HOOK", pause_after_durable_claim)
    # This test isolates session-claim serialization. The parent record gives
    # both resumes the same project root, so leave occupancy admission to its
    # dedicated tests instead of allowing the first child to preempt the race.
    monkeypatch.setattr(D, "_prepare_attempt_worktree_occupancy", lambda _args: None)
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: f"resume-child-{os.getpid()}",
    )

    results = ctx.Queue()

    def run_resume() -> None:
        results.put(
            (
                os.getpid(),
                D._cmd_resume(
                    [
                        parent_id,
                        "--prompt-file",
                        str(prompt),
                        "--unregistered-forced",
                    ]
                ),
            )
        )

    processes = [
        ctx.Process(target=run_resume),
        ctx.Process(target=run_resume),
    ]
    for process in processes:
        process.start()
    assert first_claim_validation.wait(timeout=5)
    assert second_claim_validation.wait(timeout=5)
    assert second_process_validation.is_set()

    release_first_claim.set()
    assert durable_claimed.wait(timeout=5)
    durable_id = next(
        path.stem
        for path in L.runs_dir(create=False).glob("*.json")
        if path.stem.startswith("resume-child-")
    )
    assert L.record_path(durable_id).is_file()

    probe_results = ctx.Queue()

    def probe_replace_lock() -> None:
        with D._codex_resume_lock(home, SESSION_ID):
            probe_results.put("acquired")

    probe = ctx.Process(target=probe_replace_lock)
    probe.start()
    try:
        probe_results.get(timeout=0.5)
        claim_was_locked = False
    except queue.Empty:
        claim_was_locked = True

    release_second_claim.set()
    release_durable_claim.set()
    completed = [results.get(timeout=5), results.get(timeout=5)]
    loser_pid, loser_rc = next(result for result in completed if result[1] == 64)
    assert loser_rc == 64
    winner_pid, winner_rc = next(result for result in completed if result[1] == 0)
    assert winner_rc == 0
    assert probe_results.get(timeout=5) == "acquired"
    for process in [*processes, probe]:
        process.join(timeout=5)
        assert not process.is_alive()
        assert process.exitcode == 0
    for result_queue in (results, probe_results):
        result_queue.close()
        result_queue.join_thread()

    assert second_process_validation.is_set(), "both resumes reached preflight before publication"
    assert claim_was_locked, "the owner-home/session lock must cover the claim"
    assert winner_pid != loser_pid
    assert len(list(markers.glob("*-capacity"))) == 2
    assert len(list(markers.glob("*-worker"))) == 1
    assert len(list(markers.glob("*-watcher"))) == 1
    child_records = [
        L.read_record(f"resume-child-{process.pid}") for process in processes
    ]
    child_records = [record for record in child_records if record is not None]
    assert len(child_records) == 2
    refused = [
        record
        for record in child_records
        if record["state"] in {"failed_worktree", "prelaunch_failed"}
    ]
    assert len(refused) == 1
    refused_record = refused[0]
    assert refused_record["prelaunch_failure"] is True
    assert refused_record.get("worker_pid") is None
    assert refused_record.get("worker_cwd") is None
    assert not any(
        refused_record.get(key)
        for key in ("worktree_id", "worktree_path", "worktree_reclaimed_dispatch_id")
    )
    if refused_record["state"] == "failed_worktree":
        assert refused_record["terminal_state"] == "error"
        assert "worktree" in str(refused_record.get("reason", "")).casefold()
    else:
        assert refused_record["terminal_state"] == "prelaunch_failed"
        assert "non-terminal resume child" in str(
            refused_record.get("reason", "")
        )


def test_dead_preclaim_is_reconciled_before_retry(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A hard-killed claimant cannot strand the Codex rollout lineage."""
    parent_id = "crash-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Retry after the claimant dies.", encoding="utf-8")
    _stub_forked_runtime(monkeypatch, tmp_path, home)
    ctx = mp.get_context("fork")
    durable_claimed = ctx.Event()

    def pause_after_durable_claim(*_args) -> None:
        durable_claimed.set()
        ctx.Event().wait(timeout=30)

    monkeypatch.setattr(
        D,
        "_CODEX_RESUME_DURABLE_CLAIM_HOOK",
        pause_after_durable_claim,
    )
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: f"resume-child-{os.getpid()}",
    )

    claimant = ctx.Process(
        target=lambda: D._cmd_resume(
            [
                parent_id,
                "--prompt-file",
                str(prompt),
                "--unregistered-forced",
            ]
        )
    )
    claimant.start()
    assert durable_claimed.wait(timeout=5)
    stale_id = f"resume-child-{claimant.pid}"
    assert L.record_path(stale_id).is_file()
    claimant.kill()
    claimant.join(timeout=5)
    assert not claimant.is_alive()

    monkeypatch.setattr(D, "_CODEX_RESUME_DURABLE_CLAIM_HOOK", None)
    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0

    stale = json.loads(L.record_path(stale_id).read_text(encoding="utf-8"))
    assert stale["state"] == "failed"
    assert stale["terminal_state"] == "error"
    assert str(stale["reason"]).startswith("stale_codex_resume_preclaim:")
    retry = json.loads(
        L.record_path(f"resume-child-{os.getpid()}").read_text(encoding="utf-8")
    )
    assert retry["state"] == "running"


def test_closed_occupancy_fd_does_not_block_resume(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A leftover closed occupancy fd is ended state, not occupancy unknown."""
    parent_id = "closed-fd-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Retry after a closed occupancy fd.", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: "closed-fd-child",
    )
    # A closed descriptor number, not a live flock holder.
    monkeypatch.setenv(WP.OCCUPANCY_LOCK_FD_ENV, "999999")

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0
    retry = json.loads(L.record_path("closed-fd-child").read_text(encoding="utf-8"))
    assert retry["state"] == "running"


def test_live_occupancy_holder_still_blocks_resume(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A genuinely live occupancy lock still refuses a second writer."""
    parent_id = "live-occ-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Do not share this tree.", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: "live-occ-child",
    )
    lock = WP.try_acquire_worktree_path_lock(tmp_path, "live-holder")
    try:
        rc = D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
    finally:
        lock.release()

    assert rc == 64
    err = capsys.readouterr().err
    assert "already owned" in err
    record = L.read_record("live-occ-child")
    assert record is not None
    assert record["state"] == "failed_worktree"
    assert record["terminal_state"] == "error"
    assert record["prelaunch_failure"] is True
    assert record.get("worker_pid") is None
    assert record.get("worker_cwd") is None
    assert not any(
        record.get(key)
        for key in ("worktree_id", "worktree_path", "worktree_reclaimed_dispatch_id")
    )
    status = json.loads(Path(record["status_path"]).read_text(encoding="utf-8"))
    assert status["state"] == "failed_worktree"
    assert status["terminal_state"] == "error"
    assert status["prelaunch_failure"] is True
    assert status.get("worktree_path") is None


@pytest.mark.parametrize(
    "census_mode",
    (
        "mount_warning_rc0",
        "process_warning_rc1",
        "other_stderr_rc0",
        "empty_rc0",
        "transient_then_clear",
    ),
)
def test_completed_writer_resume_uses_its_recorded_seat_census(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    census_mode: str,
) -> None:
    """lsof's mount stat() warnings leave the census usable; anything else stays unknown.

    The mount warning family is what smbfs volumes under /Volumes produce
    (measured 2026-10-27): exit status 0, three stderr lines, complete -F
    records. A process lsof could not read (exit 1), any other diagnostic, or
    an empty inventory could hide a process using the seat, so resume refuses.
    """
    parent_id = "completed-seat-parent"
    child_id = "completed-seat-child"
    repo = tmp_path / "repo"
    repo.mkdir()
    for git_args in (
        ("init", "-q", "-b", "main"),
        ("config", "user.email", "goalflight-test@example.invalid"),
        ("config", "user.name", "Goal Flight Test"),
    ):
        result = subprocess.run(
            ["git", *git_args],
            cwd=repo,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (git_args, result.stderr)
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    for git_args in (("add", "tracked.txt"), ("commit", "-q", "-m", "base")):
        result = subprocess.run(
            ["git", *git_args],
            cwd=repo,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (git_args, result.stderr)

    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    monkeypatch.chdir(repo)
    parent_lease = WP.acquire_worktree_seat(repo, parent_id)
    seat = parent_lease.path
    branch = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=seat,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    ).stdout.strip()
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=seat,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    ).stdout.strip()
    parent_lease.release()

    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": branch,
            "worktree_head": head,
            "state": "complete",
            "terminal_state": "complete",
            "worker_pid": 2147483647,
            "worker_identity": {
                "pid": 2147483647,
                "start_token": "exited-test-worker",
            },
            "terminal_marker": {
                "kind": "COMPLETE",
                "dispatch_id": parent_id,
                "attempt_id": "completed-seat-attempt",
            },
            "dispatch_argv": [
                "--agent",
                "codex",
                "--shape",
                "bash",
                "--dispatch-id",
                parent_id,
                "--cwd",
                str(seat),
                "--worktree",
                "HEAD",
                "--prompt-file",
                str(tmp_path / "original.md"),
            ],
        }
    )
    L.write_record(record)
    lock_path = WP.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = WP._lock_metadata(lock_file)
        metadata.update(pid=2147483647, start_token="exited-test-worker")
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()

    census_calls: list[dict] = []
    original_census_runner = WP.goalflight_subprocess.run_with_deadline

    def run_census(args, **kwargs):
        if args != ["lsof", "-nP", "-d", "cwd", "-Fpfn"]:
            return original_census_runner(args, **kwargs)
        census_calls.append(dict(kwargs))
        time.sleep(0.05)
        retry_recovers = (
            census_mode == "transient_then_clear" and len(census_calls) > 1
        )
        effective_mode = (
            "mount_warning_rc0"
            if retry_recovers
            else (
                "process_warning_rc1"
                if census_mode == "transient_then_clear"
                else census_mode
            )
        )
        stdout = "" if effective_mode == "empty_rc0" else (
            f"p{os.getpid()}\nfcwd\nn{repo}\n"
        )
        stderr = {
            "mount_warning_rc0": (
                "lsof: WARNING: can't stat() smbfs file system /Volumes/warpx-data\n"
                "      Output information may be incomplete.\n"
                '      assuming "dev=36000007" from mount table\n'
            ),
            "process_warning_rc1": (
                "lsof: WARNING: can't stat() process 424242: Permission denied\n"
            ),
            "other_stderr_rc0": "lsof: unexpected diagnostic\n",
            "empty_rc0": "",
        }[effective_mode]
        return subprocess.CompletedProcess(
            args,
            1 if effective_mode == "process_warning_rc1" else 0,
            stdout,
            stderr,
        )

    monkeypatch.setattr(WP.goalflight_subprocess, "run_with_deadline", run_census)
    monkeypatch.setattr(
        WP.goalflight_compat, "process_identity_matches", lambda *_args: False
    )

    prompt = tmp_path / "resume.md"
    prompt.write_text("Continue in this seat.\n", encoding="utf-8")
    _configure_account(tmp_path, "resume-seat")

    def resolve_resume_home(
        _project_root: Path, account: str, dispatch_id: str
    ) -> tuple[str, str]:
        target = _dispatch_home(tmp_path, dispatch_id)
        target.mkdir(parents=True, exist_ok=True)
        return str(target), account

    monkeypatch.setattr(D, "resolve_codex_home", resolve_resume_home)
    spawn_calls, leases = _stub_detached_runtime(monkeypatch)
    monkeypatch.setattr(D, "_default_dispatch_id", lambda _agent: child_id)

    resume_argv = [
        parent_id,
        "--prompt-file",
        str(prompt),
        "--account",
        "resume-seat",
        "--unregistered-forced",
    ]
    if census_mode not in {"mount_warning_rc0", "transient_then_clear"}:
        assert D._cmd_resume(resume_argv) != 0
        error = capsys.readouterr().err
        assert "pool_reason=worker_cwd_unknown" in error
        expected_failure = {
            "process_warning_rc1": "census_rc",
            "other_stderr_rc0": "census_stderr",
            "empty_rc0": "census_parse",
        }[census_mode]
        assert expected_failure in error
        assert not any(call["label"] == "worker" for call in spawn_calls)
    else:
        assert D._cmd_resume(resume_argv) == 0

        worker = next(call for call in spawn_calls if call["label"] == "worker")
        assert leases == ["lease-resume"]
        assert Path(worker["cwd"]).resolve() == seat.resolve()
        child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
        assert child["state"] == "running"
        assert Path(child["worker_cwd"]).resolve() == seat.resolve()
        assert child["parent_dispatch_id"] == parent_id
    assert len(census_calls) == (1 if census_mode == "mount_warning_rc0" else 2)
    assert census_calls[0]["timeout"] == WP.PROCESS_CWD_SNAPSHOT_TIMEOUT_S == 30.0
    assert census_calls[0]["deadline"] is None


def test_capacity_refused_resume_does_not_bind_recorded_seat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Capacity refusal precedes exact-seat reattachment and holder rewrite."""
    for args in (
        ["git", "init", "-b", "main"],
        ["git", "config", "user.email", "goalflight-test@example.invalid"],
        ["git", "config", "user.name", "Goal Flight Test"],
    ):
        result = subprocess.run(
            args,
            cwd=tmp_path,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (args, result.stderr)
    (tmp_path / "tracked.txt").write_text("base\n", encoding="utf-8")
    for args in (["git", "add", "tracked.txt"], ["git", "commit", "-m", "base"]):
        result = subprocess.run(
            args,
            cwd=tmp_path,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (args, result.stderr)

    parent_id = "capacity-seat-parent"
    child_id = "capacity-seat-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    seat_lease = WP.acquire_worktree_seat(tmp_path, parent_id, base="HEAD")
    seat = seat_lease.path
    seat_lease.release()
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "project_root": str(tmp_path),
            "worker_cwd": str(seat),
            "dispatch_argv": [
                "--agent",
                "codex",
                "--shape",
                "bash",
                "--cwd",
                str(seat),
                "--worktree",
                "HEAD",
                "--prompt-file",
                str(tmp_path / "old.md"),
            ],
        }
    )
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Resume only after capacity admission.\n", encoding="utf-8")
    _stub_detached_runtime(monkeypatch)
    target = _dispatch_home(tmp_path, child_id)
    resolver_calls: list[str] = []

    def resolve(_project_root, _account, dispatch_id, **_kwargs):
        resolver_calls.append(dispatch_id)
        target.mkdir(parents=True, exist_ok=True)
        return str(target), "resolved-seat"

    monkeypatch.setattr(D, "resolve_codex_home", resolve)
    monkeypatch.setenv("GOALFLIGHT_DISPATCH_ID_SEED", child_id)

    def deny_capacity(_args, *, project_root, status_json):
        assert status_json is None
        raise SystemExit(2)

    monkeypatch.setattr(D, "_acquire_capacity", deny_capacity)
    def stamp_controller(args, _project_root, *, allow_claim=True):
        args.controller_label = "capacity-refusal-controller"
        args.controller_session_id = "capacity-refusal-session"
        args._controller_beacon_pid = os.getpid()
        return {"reason": "test-stamp"}

    monkeypatch.setattr(D, "_stamp_controller_session", stamp_controller)
    bind_calls: list[str] = []
    original_record = D._record_dispatch_worktree

    def record_bind(args, lease):
        bind_calls.append(str(lease.path))
        return original_record(args, lease)

    monkeypatch.setattr(D, "_record_dispatch_worktree", record_bind)
    monkeypatch.setattr(D, "_reserve_resume_dispatch_id", lambda *_args: child_id)

    with pytest.raises(SystemExit) as exc_info:
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
    assert exc_info.value.code == 2
    assert bind_calls == []
    assert resolver_calls == []
    assert not target.exists()
    record = L.read_record(child_id)
    assert record is not None
    assert record["controller_label"] == "capacity-refusal-controller"
    assert record["controller_session_id"] == "capacity-refusal-session"
    assert record["controller_pid"] == os.getpid()
    assert not (
        D._dispatch_base_dir() / ".dispatch-ids" / f"{child_id}.json"
    ).exists()
    # Repository-scoped pool lock files persist as registration metadata; the
    # refused child must not replace the recorded parent occupant.
    lock_path = WP.worktree_seat_lock_path(tmp_path, seat.name)
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == parent_id


def test_parent_child_grandchild_resume_preserves_original_home_owner(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "resume-parent"
    child_id = "resume-child"
    grandchild_id = "resume-grandchild"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply the next reviewed revision.", encoding="utf-8")
    dispatch_base = tmp_path / "dispatch"
    dispatch_base.mkdir()

    _stub_detached_runtime(monkeypatch)
    reserved_ids = iter((child_id, grandchild_id))
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda _agent, _base, _dispatch_id: next(reserved_ids),
    )
    monkeypatch.setattr(D, "_dispatch_base_dir", lambda: dispatch_base)

    assert D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0
    child = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert child["parent_dispatch_id"] == parent_id
    assert child["codex_home"] == str(home)
    assert child["codex_home_owner_dispatch_id"] == parent_id

    child.update(
        {
            "state": "blocked",
            "terminal_state": "blocked",
            "worker_pid": None,
            "worker_identity": None,
        }
    )
    L.write_record(child)

    assert D._cmd_resume(
        [child_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    ) == 0
    grandchild = json.loads(
        L.record_path(grandchild_id).read_text(encoding="utf-8")
    )
    assert grandchild["parent_dispatch_id"] == child_id
    assert grandchild["codex_session_id"] == SESSION_ID
    assert grandchild["codex_home"] == str(home)
    assert grandchild["codex_home_owner_dispatch_id"] == parent_id


@pytest.mark.parametrize(
    "case",
    [
        "missing_handle",
        "missing_home",
        "missing_rollout",
    ],
)
def test_resume_fails_honestly_without_fresh_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    parent_id = "failure-parent"
    home = _dispatch_home(tmp_path, parent_id)
    session_id = None if case == "missing_handle" else SESSION_ID
    if case in {"missing_handle", "missing_rollout"}:
        home.mkdir(parents=True)
    if case == "missing_handle":
        _write_rollout(home)
    _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        session_id=session_id,
        home=home,
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revisions.", encoding="utf-8")
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "honest failure must not allocate a fresh dispatch"
        ),
    )

    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])

    assert rc == 64
    expected = {
        "missing_handle": (
            "goalflight_dispatch: dispatch failure-parent has no recorded "
            "codex session handle\n"
        ),
        "missing_home": (
            f"goalflight_dispatch: dispatch home missing for failure-parent: {home}\n"
        ),
        "missing_rollout": (
            "goalflight_dispatch: rollout missing for dispatch failure-parent: "
            f"session {SESSION_ID} under {home / 'sessions'}\n"
        ),
    }[case]
    assert capsys.readouterr().err == expected


def test_resume_after_reclaimed_home_fails_clearly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "reclaimed-parent"
    home = _dispatch_home(tmp_path, parent_id)
    home.mkdir(parents=True, mode=0o700)
    home.chmod(0o700)
    home.parent.chmod(0o700)
    home.parent.parent.chmod(0o700)
    # This source has no rollout, so it is reclaimable. Retention's resumable
    # home protection has a separate regression.
    project_file = tmp_path / "project.txt"
    project_file.write_text("test project", encoding="utf-8")
    subprocess.run(["git", "init", "--quiet", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "project.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "commit", "--quiet", "-m", "test project"],
        check=True,
    )
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    now = dt.datetime.now(dt.timezone.utc)
    ended_at = now - dt.timedelta(days=2)
    record["state"] = "complete"
    record["terminal_state"] = "complete"
    record["ended_at"] = ended_at.isoformat().replace("+00:00", "Z")
    record["worker_pid"] = 2**30
    record["worker_identity"] = {
        "pid": 2**30,
        "start_token": "expired-test-worker",
    }
    L.write_record(record)
    old_mtime = ended_at.timestamp()
    for path in sorted(home.rglob("*"), key=lambda item: len(item.parts), reverse=True):
        os.utime(path, (old_mtime, old_mtime))
    os.utime(home, (old_mtime, old_mtime))
    monkeypatch.setattr(
        R,
        "_legacy_scratch_process_snapshot",
        lambda paths, *, deadline=None, census_diagnostics=None, **_kwargs: {
            os.path.abspath(path): (True, "test-clear") for path in paths
        },
    )
    monkeypatch.setattr(R, "_scratch_process_group_alive", lambda *_args, **_kwargs: False)
    inventory = R._complete_record_inventory(L.runs_dir(create=True))
    assert inventory is not None
    records, by_id, _children, _mtime_ns = inventory
    report = R._run_codex_home_maintenance(
        homes_dir=home.parent,
        ledger_dir=L.runs_dir(create=True),
        records=records,
        by_id=by_id,
        records_complete=True,
        now=now,
        identity_probe=lambda _row, **_kwargs: (False, "dead"),
        delete=True,
    )

    assert not home.exists(), report
    assert report["deleted_count"] == 1
    prompt = tmp_path / "reclaimed.md"
    prompt.write_text("Resume this source.", encoding="utf-8")
    monkeypatch.setattr(D, "_admit_dispatch_disk_floor", lambda: True)
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "reclaimed source must not allocate a fresh dispatch"
        ),
    )

    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])

    assert rc == 64
    assert capsys.readouterr().err == (
        f"goalflight_dispatch: dispatch home missing for {parent_id}: {home}\n"
    )


def test_resume_refuses_worker_dead_source_whose_pid_is_live(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """CONTROL: a dead label with a live pid is still the two-writer case.

    The lineage exemption must not become a way past the liveness probe.
    """
    parent_id = "dead-but-live"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        home=home,
    )
    record.update(
        {
            "state": "worker_dead",
            "terminal_state": "worker_dead",
            "worker_pid": 43210,
            "worker_identity": {
                "pid": 43210,
                "lstart": "Mon Jul 28 12:00:00 2026",
                "comm": "codex",
            },
        }
    )
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revisions.", encoding="utf-8")
    monkeypatch.setattr(L, "identity_matches", lambda _record: (True, "live"))
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "a live pid must not allocate a child dispatch"
        ),
    )

    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])

    assert rc == 64
    assert capsys.readouterr().err == (
        "goalflight_dispatch: dispatch dead-but-live is still live; "
        "wait for terminal before resume; use `resume dead-but-live "
        "--replace-wedged` only when the worker has been idle for at least "
        "3600s and has no live child processes (idle_seconds=unknown, "
        "child_count=unknown, cpu_delta_seconds=unknown)\n"
    )


@pytest.mark.parametrize(
    ("identity_result", "expected"),
    [
        (
            (True, "live"),
            "goalflight_dispatch: dispatch live-parent is still live; "
            "wait for terminal before resume; use `resume live-parent "
            "--replace-wedged` only when the worker has been idle for at least "
            "3600s and has no live child processes (idle_seconds=unknown, "
            "child_count=unknown, cpu_delta_seconds=unknown)\n",
        ),
        (
            (True, "identity_indeterminate"),
            "goalflight_dispatch: dispatch live-parent liveness is indeterminate; "
            "refusing resume (identity_indeterminate; idle_seconds=unknown, "
            "child_count=unknown, cpu_delta_seconds=unknown)\n",
        ),
    ],
)
def test_resume_refuses_live_or_indeterminate_source_with_exact_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    identity_result: tuple[bool, str],
    expected: str,
) -> None:
    parent_id = "live-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(
        tmp_path,
        dispatch_id=parent_id,
        home=home,
    )
    record.update(
        {
            "state": "running",
            "terminal_state": "unknown",
            "worker_pid": 43210,
            "worker_identity": {
                "pid": 43210,
                "lstart": "Mon Jul 28 12:00:00 2026",
                "comm": "codex",
            },
        }
    )
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revisions.", encoding="utf-8")
    monkeypatch.setattr(L, "identity_matches", lambda _record: identity_result)
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "live-source refusal must not allocate a child dispatch"
        ),
    )

    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])

    assert rc == 64
    assert capsys.readouterr().err == expected


def test_resume_refuses_existing_nonterminal_child_for_same_session(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent_id = "duplicate-parent"
    child_id = "duplicate-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    child = _write_parent_record(
        tmp_path,
        dispatch_id=child_id,
        home=home,
    )
    child.update(
        {
            "state": "running",
            "terminal_state": "unknown",
            "parent_dispatch_id": parent_id,
            "codex_home": str(_dispatch_home(tmp_path, child_id)),
            "codex_home_owner_dispatch_id": child_id,
        }
    )
    L.write_record(child)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revisions.", encoding="utf-8")
    monkeypatch.setattr(
        D,
        "_reserve_resume_dispatch_id",
        lambda *_args, **_kwargs: pytest.fail(
            "duplicate-child refusal must not allocate another child"
        ),
    )

    rc = D.main(["resume", parent_id, "--prompt-file", str(prompt)])

    assert rc == 64
    assert capsys.readouterr().err == (
        "goalflight_dispatch: dispatch duplicate-parent already has non-terminal "
        f"resume child duplicate-child for session {SESSION_ID}\n"
    )


def _from_queue_resume_argv(
    *,
    child_id: str,
    parent_id: str,
    prompt: Path,
    cwd: Path,
    home: Path,
    tail: Path,
    status_path: Path,
) -> list[str]:
    """Drain relaunch of an already-queued resume envelope."""
    return [
        "--agent",
        "codex",
        "--unregistered-forced",
        "--shape",
        "bash",
        "--dispatch-id",
        child_id,
        "--cwd",
        str(cwd),
        "--in-place",
        "--prompt-file",
        str(prompt),
        "--tail",
        str(tail),
        "--status-json",
        str(status_path),
        "--parent-dispatch-id",
        parent_id,
        "--codex-session-id",
        SESSION_ID,
        "--codex-resume-home",
        str(home),
        "--codex-home-owner-dispatch-id",
        parent_id,
        "--from-queue",
        "--launch-detached",
    ]


def _write_resume_child_record(
    tmp_path: Path,
    *,
    dispatch_id: str,
    parent_id: str,
    home: Path,
    state: str,
    worker_cwd: Path | None = None,
    worker_pid: int | None = None,
) -> dict:
    record = _write_parent_record(
        tmp_path,
        dispatch_id=dispatch_id,
        home=home,
    )
    record.update(
        {
            "state": state,
            "terminal_state": "unknown",
            "parent_dispatch_id": parent_id,
            "codex_home_owner_dispatch_id": parent_id,
            "worker_pid": worker_pid,
        }
    )
    if worker_cwd is not None:
        record["worker_cwd"] = str(worker_cwd)
    L.write_record(record)
    return record


def test_queued_resume_envelope_launches_when_only_nonterminal_child_is_itself(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Drain relaunch must not treat the envelope being launched as a duplicate."""
    parent_id = "selfblock-parent"
    child_id = "selfblock-queued"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    _write_resume_child_record(
        tmp_path,
        dispatch_id=child_id,
        parent_id=parent_id,
        home=home,
        state="queued",
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Continue the queued resume.", encoding="utf-8")
    tail = tmp_path / "queued.tail"
    status_path = tmp_path / "queued.status.json"
    spawn_calls, leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        _from_queue_resume_argv(
            child_id=child_id,
            parent_id=parent_id,
            prompt=prompt,
            cwd=tmp_path,
            home=home,
            tail=tail,
            status_path=status_path,
        )
    )

    assert rc == 0
    assert leases == ["lease-resume"]
    assert any(call["label"] == "worker" for call in spawn_calls)
    worker = next(call for call in spawn_calls if call["label"] == "worker")
    scratch = Path(worker["env"]["GOALFLIGHT_SCRATCH_DIR"])
    assert scratch == (
        Path(worker["env"]["GOALFLIGHT_DISPATCH_DIR"])
        / f"{child_id}.scratch"
    )
    assert scratch.is_dir()
    assert worker["env"]["TMPDIR"] == str(scratch)
    ledger = json.loads(L.record_path(child_id).read_text(encoding="utf-8"))
    assert ledger["state"] == "running"
    assert ledger["parent_dispatch_id"] == parent_id
    assert ledger["codex_session_id"] == SESSION_ID


def test_queued_resume_envelope_refuses_different_live_resume_child(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Excluding the mid-launch envelope must not admit a second live resume."""
    parent_id = "selfblock-parent"
    child_id = "selfblock-queued"
    other_id = "selfblock-zzz-live"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    _write_resume_child_record(
        tmp_path,
        dispatch_id=child_id,
        parent_id=parent_id,
        home=home,
        state="queued",
    )
    other_cwd = tmp_path / "other-tree"
    other_cwd.mkdir()
    _write_resume_child_record(
        tmp_path,
        dispatch_id=other_id,
        parent_id=parent_id,
        home=home,
        state="running",
        worker_cwd=other_cwd,
        worker_pid=43211,
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Do not share this session.", encoding="utf-8")
    tail = tmp_path / "queued.tail"
    status_path = tmp_path / "queued.status.json"
    spawn_calls, _leases = _stub_detached_runtime(monkeypatch)

    rc = D.main(
        _from_queue_resume_argv(
            child_id=child_id,
            parent_id=parent_id,
            prompt=prompt,
            cwd=tmp_path,
            home=home,
            tail=tail,
            status_path=status_path,
        )
    )

    assert rc == 64
    assert spawn_calls == []
    err = capsys.readouterr().err
    assert (
        "goalflight_dispatch: dispatch selfblock-parent already has non-terminal "
        f"resume child {other_id} for session {SESSION_ID}"
    ) in err
    assert f"resume child {child_id} " not in err


def test_main_reports_resume_build_usage_error_without_traceback(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Apply revisions.", encoding="utf-8")

    rc = D.main(
        [
            "--agent",
            "codex",
            "--unregistered-forced",
            "--shape",
            "bash",
            "--dispatch-id",
            "invalid-resume-child",
            "--cwd",
            str(tmp_path),
            "--prompt-file",
            str(prompt),
            "--parent-dispatch-id",
            "invalid-resume-parent",
        ]
    )

    assert rc == 64
    assert capsys.readouterr().err == (
        "goalflight_dispatch: codex resume launch requires a recorded session handle\n"
    )


def test_blocked_capacity_resume_status_preserves_full_lineage(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    parent_id = "capacity-parent"
    child_id = "capacity-child"
    home = _dispatch_home(tmp_path, parent_id)
    status_path = tmp_path / "capacity.status.json"
    waiting_payloads: list[dict] = []
    args = SimpleNamespace(
        agent="codex",
        dispatch_id=child_id,
        shape="bash",
        task_ids=["t-123"],
        parent_dispatch_id=parent_id,
        codex_session_id=SESSION_ID,
        codex_resume_home=str(home),
        codex_home_owner_dispatch_id=parent_id,
        max_idle_secs=300,
        priority="normal",
        controller_pid=None,
        capacity_wait_s=0,
    )

    def deny_capacity(_args, *, on_wait, **_kwargs):
        on_wait(1, 0.0, {"reason": "agent_worker_cap"})
        waiting_payloads.append(
            json.loads(status_path.read_text(encoding="utf-8"))
        )
        return {"decision": "deny", "reason": "agent_worker_cap"}

    monkeypatch.setattr(
        D.goalflight_capacity,
        "acquire_with_wait",
        deny_capacity,
    )

    with pytest.raises(SystemExit) as exc_info:
        D._acquire_capacity(
            args,
            project_root=tmp_path,
            status_json=status_path,
        )

    assert exc_info.value.code == 2
    blocked = json.loads(status_path.read_text(encoding="utf-8"))
    for payload, state in (
        (waiting_payloads[0], "waiting_capacity"),
        (blocked, "blocked_capacity"),
    ):
        assert payload["state"] == state
        assert payload["parent_dispatch_id"] == parent_id
        assert payload["codex_session_id"] == SESSION_ID
        assert payload["codex_home"] == str(home)
        assert payload["codex_home_owner_dispatch_id"] == parent_id


def _option_value(argv: list[str], flag: str) -> str | None:
    prefix = flag + "="
    for index, token in enumerate(argv):
        if token == "--":
            break
        if token == flag:
            if index + 1 >= len(argv):
                return None
            return argv[index + 1]
        if token.startswith(prefix):
            return token[len(prefix) :]
    return None


def test_resume_reuses_worktree_and_does_not_mint_a_new_seat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Failing-before / passing-after: resume keeps the parent tree.

    A parent launched with ``--worktree HEAD`` used to reconstruct that flag.
    The child then acquired a fresh pooled seat, reset it, and abandoned the
    partial work. Resume argv must pin the recorded cwd and leave exact-seat
    locking to the reconstructed dispatch path.
    """
    parent_id = "wt-resume-parent"
    worktree = tmp_path / "worktrees" / "controller" / "s-1"
    for git_args in (
        ("init", "-q", "-b", "main"),
        ("config", "user.email", "goalflight-test@example.invalid"),
        ("config", "user.name", "Goal Flight Test"),
    ):
        result = subprocess.run(
            ["git", *git_args],
            cwd=tmp_path,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (git_args, result.stderr)
    (tmp_path / "base.txt").write_text("base\n", encoding="utf-8")
    for git_args in (("add", "base.txt"), ("commit", "-q", "-m", "base")):
        result = subprocess.run(
            ["git", *git_args],
            cwd=tmp_path,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        assert result.returncode == 0, (git_args, result.stderr)
    result = subprocess.run(
        [
            "git",
            "worktree",
            "add",
            "-q",
            "-b",
            f"worktree/{parent_id}",
            str(worktree),
            "HEAD",
        ],
        cwd=tmp_path,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert result.returncode == 0, result.stderr
    (worktree / "partial.txt").write_text("keep me\n", encoding="utf-8")
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "worker_cwd": str(worktree),
            "state": "quota_exhausted",
            "terminal_state": "quota_exhausted",
            "dispatch_argv": [
                "--agent",
                "codex",
                "--shape",
                "bash",
                "--dispatch-id",
                parent_id,
                "--cwd",
                str(worktree),
                "--worktree",
                "HEAD",
                "--prompt-file",
                str(tmp_path / "old.md"),
            ],
        }
    )
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Continue in the same tree.\n", encoding="utf-8")
    acquire_calls: list[tuple] = []

    def refuse_acquire(*args, **kwargs):
        acquire_calls.append((args, kwargs))
        raise AssertionError("resume must not mint a sibling worktree")

    monkeypatch.setattr(WP, "acquire_worktree_seat", refuse_acquire)
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: "wt-resume-child",
    )
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )

    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert "--worktree" not in launch
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree.resolve()
    assert acquire_calls == []
    assert (worktree / "partial.txt").read_text(encoding="utf-8") == "keep me\n"


@pytest.mark.parametrize("lock_owner", ("parent-dispatch", "foreign-dispatch"))
def test_bind_dispatch_worktree_recovers_missing_recorded_seat_without_pin(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    lock_owner: str,
) -> None:
    parent_id = "parent-dispatch"
    child_id = "child-dispatch"
    repo = tmp_path / "repo"
    repo.mkdir()
    for git_args in (
        ("init", "-q", "-b", "main"),
        ("config", "user.email", "goalflight-test@example.invalid"),
        ("config", "user.name", "Goal Flight Test"),
    ):
        subprocess.run(["git", *git_args], cwd=repo, check=True)
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "add", "tracked.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=repo, check=True)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")
    parent_lease = WP.acquire_worktree_seat(repo, parent_id)
    seat = parent_lease.path
    branch = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=seat, text=True,
        stdout=subprocess.PIPE, check=True,
    ).stdout.strip()
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=seat, text=True,
        stdout=subprocess.PIPE, check=True,
    ).stdout.strip()
    parent_lease.release()

    record = _write_parent_record(tmp_path, dispatch_id=parent_id)
    record.update(
        project_root=str(repo), worker_cwd=str(seat), worktree_id=seat.name,
        worktree_path=str(seat), worktree_branch=branch, worktree_head=head,
        state="complete", terminal_state="complete", worker_pid=2147483647,
        worker_identity={"pid": 2147483647, "start_token": "exited-test-worker"},
    )
    L.write_record(record)
    lock_path = WP.worktree_seat_lock_path(repo, seat.name)
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = WP._lock_metadata(lock_file)
        metadata.update(
            dispatch_id=lock_owner, pid=2147483647,
            start_token="exited-test-worker",
        )
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(metadata, lock_file)
        lock_file.write("\n")
    occupancy_fd = WP._release_registered_occupancy_for_removal(
        WP.worktree_path_lock_path(seat),
        registry_root=WP._git_common_dir(repo),
    )
    if occupancy_fd is not None:
        os.close(occupancy_fd)
    subprocess.run(
        ["git", "worktree", "remove", "--force", str(seat)],
        cwd=repo, check=True,
    )
    assert not seat.exists()
    monkeypatch.setattr(D, "_project_root", lambda _args: repo)
    monkeypatch.setattr(D, "_controller_ring_label", lambda *_args: "controller")
    monkeypatch.setattr(WP, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(WP.goalflight_compat, "process_identity_matches", lambda *_args: False)
    args = SimpleNamespace(
        worktree="HEAD", parent_dispatch_id=parent_id, dispatch_id=child_id,
        cwd=str(seat), skip_seat_reset=True, in_place=False, _worktree_seat=None,
    )
    if lock_owner == "foreign-dispatch":
        with pytest.raises(WP.WorktreeSeatUnavailable, match="state_not_terminal"):
            D._bind_dispatch_worktree(args)
        assert not seat.exists()
        return

    resumed = D._bind_dispatch_worktree(args)
    try:
        assert resumed.path.is_dir()
        assert subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=resumed.path,
            text=True,
            stdout=subprocess.PIPE,
            check=True,
        ).stdout.strip() == branch
        assert subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=resumed.path,
            text=True,
            stdout=subprocess.PIPE,
            check=True,
        ).stdout.strip() == head
    finally:
        resumed.release()


def test_resume_of_quota_exhausted_dispatch_honors_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        D, "_codex_seat_admission_reason", lambda _account: None, raising=False
    )
    parent_id = "quota-parent"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    _configure_account(tmp_path, "000001")
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "state": "quota_exhausted",
            "terminal_state": "quota_exhausted",
            "effective_account": "000002",
            "account": "000002",
            "reason": {
                "limit_state": "quota_exhausted",
                "reset_at": "2033-09-07T02:18:00+00:00",
            },
        }
    )
    L.write_record(record)
    prompt = tmp_path / "revisions.md"
    prompt.write_text("Continue after quota death.\n", encoding="utf-8")
    captured: list[list[str]] = []
    target = _dispatch_home(tmp_path, "quota-resume-child")

    def resolve_seat(_project_root: str, account: str, dispatch_id: str):
        assert account == "000001"
        assert dispatch_id == "quota-resume-child"
        target.mkdir(parents=True, exist_ok=True, mode=0o700)
        return str(target), account

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: "quota-resume-child",
    )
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
                "000001",
            ]
        )
        == 0
    )
    launch = captured[0]
    assert _option_value(launch, "--account") == "000001"
    assert launch[launch.index("--parent-dispatch-id") + 1] == parent_id
    assert Path(_option_value(launch, "--cwd") or "").resolve() == tmp_path.resolve()


def test_resume_of_plan_approval_pause_reuses_worktree(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Plan-approval / !READY pause: resume is the continue, not a sibling tree."""
    parent_id = "plan-parent"
    worktree = tmp_path / "worktrees" / "b-0001"
    worktree.mkdir(parents=True)
    (worktree / "PLAN.md").write_text("# plan awaiting approval\n", encoding="utf-8")
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "worker_cwd": str(worktree),
            "state": "awaiting_user_confirm",
            "terminal_state": "unknown",
            "classification": "stale_dead",
            "dispatch_argv": [
                "--agent",
                "codex",
                "--cwd",
                str(worktree),
                "--worktree",
                "HEAD",
                "--prompt-file",
                str(tmp_path / "plan.md"),
            ],
        }
    )
    L.write_record(record)
    prompt = tmp_path / "approve.md"
    prompt.write_text("Controller approved the PLAN. Continue.\n", encoding="utf-8")
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: "plan-resume-child",
    )
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )

    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert "--worktree" not in launch
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree.resolve()
    assert (worktree / "PLAN.md").is_file()


def test_resume_occupancy_skips_parent_plan_approval_row(
    tmp_path: Path,
) -> None:
    parent_id = "occ-plan-parent"
    child_id = "occ-plan-child"
    home = _dispatch_home(tmp_path, parent_id)
    _write_rollout(home)
    record = _write_parent_record(tmp_path, dispatch_id=parent_id, home=home)
    record.update(
        {
            "worker_cwd": str(tmp_path),
            "state": "awaiting_user_confirm",
            "terminal_state": "unknown",
            "hostname": __import__("socket").gethostname(),
        }
    )
    L.write_record(record)
    args = SimpleNamespace(
        cwd=str(tmp_path),
        dispatch_id=child_id,
        parent_dispatch_id=parent_id,
        read_only=False,
        os_sandbox=None,
    )
    occupied, unknown, occupied_state = D._worktree_incumbent_reason(args)
    assert occupied is None
    assert unknown is None
    assert occupied_state is None


def test_unpinned_codex_selection_skips_recently_exhausted_seat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    state = Path(os.environ["GOALFLIGHT_CODEX_STATE_DIR"])
    state.mkdir(parents=True, exist_ok=True)
    (state / "codex-seat-states.json").write_text(
        json.dumps(
            {
                "version": 1,
                "updated_at": time.time(),
                "seats": {
                    "000004": {
                        "healthy": True,
                        "worst_used": 100,
                        "cooldown_until": "2033-09-07T02:18:00+00:00",
                    },
                    "000001": {"healthy": True, "worst_used": 20},
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    accounts = tmp_path / "home" / ".goal-flight" / "accounts"
    for name in ("000004", "000001"):
        (accounts / name / "codex").mkdir(parents=True)
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": "dead-seat-row",
            "agent": "codex",
            "engine": "codex",
            "effective_account": "000004",
            "state": "quota_exhausted",
            "terminal_state": "quota_exhausted",
            "reset_at": "2033-09-07T02:18:00+00:00",
            "started_at": L.utc_now(),
        }
    )
    seen: list[str | None] = []

    def resolve_seat(_project_root, explicit_account, _dispatch_id):
        seen.append(explicit_account)
        if explicit_account is None:
            return str(tmp_path / "home-000004"), "000004"
        return str(tmp_path / f"home-{explicit_account}"), explicit_account

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )
    monkeypatch.setattr(
        D,
        "_codex_usage_probe_says_usable",
        lambda account, **kwargs: account == "000001",
    )
    monkeypatch.setattr(
        D,
        "_codex_usage_probe_rows",
        lambda *_args, **_kwargs: [
            {
                "provider": "codex",
                "account": account,
                "remaining": "80%",
                "reset_at": "2030-01-02T03:04:05Z",
                "flags": [],
                "evidence": {
                    "probe": {
                        "state": "reported",
                        "observed_at": time.time(),
                    }
                },
            }
            for account in ("000004", "000001")
        ],
    )

    home, account = D.resolve_codex_home(tmp_path, None, "fresh-dispatch")
    assert seen == ["000001"]
    assert account == "000001"
    assert home.endswith("home-000001")


def test_explicit_account_is_honored_even_when_not_first(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        D, "_codex_seat_admission_reason", lambda _account: None, raising=False
    )
    seen: list[str | None] = []

    def resolve_seat(_project_root, explicit_account, _dispatch_id):
        seen.append(explicit_account)
        return str(tmp_path / "home-000003"), explicit_account

    monkeypatch.setattr(
        D,
        "_codex_seat_api",
        lambda: SimpleNamespace(resolve_codex_seat=resolve_seat),
    )
    home, account = D.resolve_codex_home(tmp_path, "000003", "pinned-dispatch")
    assert seen == ["000003"]
    assert account == "000003"
    assert home.endswith("home-000003")


def test_account_quota_blocked_holds_until_reset(tmp_path: Path) -> None:
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": "exhausted-row",
            "agent": "codex",
            "engine": "codex",
            "effective_account": "000005",
            "state": "quota_exhausted",
            "terminal_state": "quota_exhausted",
            "reset_at": "2033-09-07T02:18:00+00:00",
            "started_at": L.utc_now(),
        }
    )
    assert D._account_quota_blocked("000005", engine="codex") is True
    assert D._account_quota_blocked("000001", engine="codex") is False
