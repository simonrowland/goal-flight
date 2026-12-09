from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import sqlite3
import socket
import subprocess
from types import SimpleNamespace
import threading
import uuid

import pytest
import goalflight_dispatch as dispatch
import goalflight_engine_sessions
import goalflight_os_sandbox
import goalflight_status
import goalflight_terminal
import goalflight_usage
import goalflight_watch


def _event(payload_type: str, *, seq: int, text: str, terminal: str | None = None) -> str:
    payload = {"kind": "run_terminal", "text": text, "reason": None}
    if terminal is not None:
        payload["terminal"] = terminal
    return json.dumps(
        {
            "schema_version": 1,
            "id": f"event-{seq}",
            "stream": {"kind": "session", "id": "00000000-0000-4000-8000-000000000001"},
            "sequence": seq,
            "record_type": "event",
            "payload_type": payload_type,
            "payload": payload,
        }
    )


def _usage_event(seq: int, models: list[str]) -> str:
    return json.dumps(
        {
            "schema_version": 1,
            "id": f"event-{seq}",
            "stream": {"kind": "session", "id": "00000000-0000-4000-8000-000000000001"},
            "sequence": seq,
            "record_type": "event",
            "payload_type": "run.usage",
            "payload": {"models": [{"model": model} for model in models]},
        }
    )


def _complete_jsonl(dispatch_id: str = "dispatch-1") -> str:
    return "\n".join(
        [
            _event("run.output.delta", seq=1, text=f"!COMPLETE: {dispatch_id} — premature"),
            _event(
                "run.terminal.completed",
                seq=2,
                terminal="completed",
                text=f"Finished the requested work.\n!COMPLETE: {dispatch_id} — done",
            ),
        ]
    ) + "\n"


def _fake_muse(tmp_path: Path) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "muse"
    fake.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, socket, sys\n"
        "if sys.argv[1:3] == ['usage', '--json']:\n"
        "    print(os.environ.get('MUSE_USAGE_OUTPUT', 'muse usage: not logged in: run `muse login` first'))\n"
        "    raise SystemExit(0)\n"
        "probe = {'argv': sys.argv[1:], 'auto_update': os.environ.get('MUSE_NO_AUTO_UPDATE'), "
        "'meta_api_key_present': 'META_API_KEY' in os.environ, "
        "'foreign_context_arg': '--no-foreign-personal-context' in sys.argv}\n"
        "if os.environ.get('MUSE_SSH_PORT'):\n"
        "    try:\n"
        "        with socket.create_connection(('127.0.0.1', int(os.environ['MUSE_SSH_PORT'])), timeout=3) as s:\n"
        "            s.sendall(b'SSH-2.0-goal-flight-test\\r\\n')\n"
        "        probe['ssh_connect'] = True\n"
        "    except OSError as exc:\n"
        "        probe['ssh_connect'] = str(exc)\n"
        "if os.environ.get('MUSE_GITDIR_PROBE'):\n"
        "    try:\n"
        "        pathlib.Path(os.environ['MUSE_GITDIR_PROBE']).write_text('seatbelt-write-ok')\n"
        "        probe['gitdir_write'] = True\n"
        "    except OSError as exc:\n"
        "        probe['gitdir_write'] = str(exc)\n"
        "pathlib.Path(os.environ['MUSE_CAPTURE_FILE']).write_text(json.dumps(probe))\n"
        "sys.stdout.write(pathlib.Path(os.environ['MUSE_FIXTURE_FILE']).read_text())\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    return bin_dir


def _args(cwd: Path, **overrides):
    values = {
        "agent": "muse",
        "shape": "bash",
        "cwd": str(cwd),
        "worker": None,
        "read_only": False,
        "os_sandbox": None,
        "model": "muse-ember-1.0",
        "reasoning_effort": "high",
        "parent_dispatch_id": None,
        "resume_reconstruction": False,
        "engine_session_id": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_muse_launch_uses_jsonl_prompt_workspace_and_subscription_env(tmp_path, monkeypatch):
    seat = tmp_path / "seat"
    seat.mkdir()
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Do the task.", encoding="utf-8")
    capture = tmp_path / "capture.json"
    fixture = tmp_path / "fixture.jsonl"
    fixture.write_text(_complete_jsonl(), encoding="utf-8")
    monkeypatch.setenv("MUSE_CAPTURE_FILE", str(capture))
    monkeypatch.setenv("MUSE_FIXTURE_FILE", str(fixture))
    monkeypatch.setenv("PATH", f"{_fake_muse(tmp_path)}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(dispatch, "_wrap_muse_os_sandbox", lambda argv, _args: argv)

    argv, stdin_path = dispatch.build_worker(_args(seat), prompt, [])
    env = dict(os.environ, META_API_KEY="metered-test-key")
    dispatch._apply_muse_worker_environment(env)
    result = subprocess.run(argv, cwd=seat, env=env, capture_output=True, text=True, check=True)

    assert stdin_path is None
    assert result.stdout == fixture.read_text(encoding="utf-8")
    captured = json.loads(capture.read_text(encoding="utf-8"))
    assert captured["auto_update"] == "1"
    assert captured["meta_api_key_present"] is False
    assert captured["foreign_context_arg"] is True
    assert captured["argv"] == [
        "exec", "--json", "--prompt-file", str(prompt), "--workspace", str(seat),
        "--approval-mode", "never", "--disable-request-user-input",
        "--no-foreign-personal-context", "--disable-sandbox", "--trust-workspace",
        "--contributor-mode", "off", "--model", "muse-ember-1.0",
        "--reasoning-effort", "high",
    ]


def test_muse_requires_explicit_model(tmp_path):
    with pytest.raises(dispatch.DispatchUsageError, match="requires an explicit --model"):
        dispatch.build_worker(_args(tmp_path, model=None), tmp_path / "prompt.md", [])


def test_muse_refuses_contributor_model(tmp_path):
    with pytest.raises(dispatch.DispatchUsageError, match="refuses contributor model ids"):
        dispatch.build_worker(
            _args(tmp_path, model="muse-spark-1.3-contributor"),
            tmp_path / "prompt.md",
            [],
        )


def test_muse_refuses_raw_worker_override(tmp_path):
    with pytest.raises(dispatch.DispatchUsageError, match="does not support raw worker overrides"):
        dispatch.build_worker(_args(tmp_path), tmp_path / "prompt.md", ["muse", "exec"])


def test_muse_status_names_goal_flight_sandbox_layer(monkeypatch):
    monkeypatch.setattr(dispatch.goalflight_compat, "is_macos", lambda: True)
    posture = dispatch._os_sandbox_posture(_args(Path("/seat")), worker_pid=123)

    assert posture["enforced_profile"] == "workspace-write"
    assert posture["implementation"] == "runner:sandbox-exec"
    cells = goalflight_status._dispatch_cells({
        "agent": "muse",
        "classification": "running",
        "os_sandbox": posture,
    })
    assert "implementation=runner:sandbox-exec" in cells


def test_muse_seatbelt_allows_ssh_and_linked_worktree_git_write(tmp_path, monkeypatch):
    if not goalflight_os_sandbox.os_sandbox_available():
        pytest.skip("requires macOS sandbox-exec")

    main_repo = tmp_path / "main"
    main_repo.mkdir()
    subprocess.run(["git", "init", str(main_repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(main_repo), "config", "user.name", "Goal Flight Test"], check=True)
    subprocess.run(["git", "-C", str(main_repo), "config", "user.email", "goalflight-test@example.invalid"], check=True)
    subprocess.run(["git", "-C", str(main_repo), "commit", "--allow-empty", "-m", "initial"], check=True, capture_output=True)
    seats = tmp_path / "seats"
    seats.mkdir()
    seat = seats / "seat-1"
    subprocess.run(["git", "-C", str(main_repo), "worktree", "add", "--detach", str(seat)], check=True, capture_output=True)
    git_dirs = goalflight_os_sandbox.linked_worktree_writable_roots(seat)
    private_gitdir = next(Path(path) for path in git_dirs if "/worktrees/seat-1" in path)

    scratch = tmp_path / "dispatch-scratch"
    scratch.mkdir()
    data_home = tmp_path / "data"
    home = tmp_path / "home"
    outbox = tmp_path / "questions"
    spool = tmp_path / "remote-ci"
    for path in (data_home, home, outbox, spool / "requests"):
        path.mkdir(parents=True, exist_ok=True)
    prompt = scratch / "prompt.md"
    prompt.write_text("probe the launch", encoding="utf-8")
    fixture = scratch / "fixture.jsonl"
    fixture.write_text(_complete_jsonl(), encoding="utf-8")
    capture = scratch / "capture.json"
    probe_file = private_gitdir / "muse-write-probe"
    fake_bin = _fake_muse(scratch)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ['PATH']}")
    worker_env = {
        "HOME": str(home),
        "TMPDIR": str(scratch),
        "GOALFLIGHT_SCRATCH_DIR": str(scratch),
        "XDG_DATA_HOME": str(data_home),
        "GOALFLIGHT_QUESTION_OUTBOX_DIR": str(outbox),
        "GOALFLIGHT_REMOTE_CI_SPOOL_DIR": str(spool),
        "MUSE_CAPTURE_FILE": str(capture),
        "MUSE_FIXTURE_FILE": str(fixture),
        "MUSE_GITDIR_PROBE": str(probe_file),
    }
    args = _args(seat, _account_env=worker_env)

    argv, stdin_path = dispatch.build_worker(args, prompt, [])

    expected_profile, write_roots = goalflight_os_sandbox.macos_sandbox_profile(
        str(seat),
        "workspace-write",
        agent="muse",
        command="muse",
        environment={**os.environ, **worker_env},
    )
    assert stdin_path is None
    assert Path(argv[0]).name == "sandbox-exec"
    assert argv[1:3] == ["-p", expected_profile]
    assert "(allow network*)" in expected_profile
    assert str(private_gitdir.resolve()) in write_roots
    assert str((data_home / "muse").resolve()) in write_roots
    assert "--disable-sandbox" in argv

    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10)
    received = []

    def accept_ssh_probe():
        try:
            connection, _address = listener.accept()
            with connection:
                received.append(connection.recv(128))
        except OSError:
            received.append(b"")

    server = threading.Thread(target=accept_ssh_probe, daemon=True)
    server.start()
    env = dict(os.environ, **worker_env, MUSE_NO_AUTO_UPDATE="1", META_API_KEY="must-not-pass")
    dispatch._apply_muse_worker_environment(env)
    env["MUSE_SSH_PORT"] = str(listener.getsockname()[1])
    result = subprocess.run(argv, cwd=seat, env=env, capture_output=True, text=True, check=False)
    server.join(timeout=10)
    listener.close()

    assert result.returncode == 0, result.stderr
    assert received == [b"SSH-2.0-goal-flight-test\r\n"]
    assert probe_file.read_text(encoding="utf-8") == "seatbelt-write-ok"
    captured = json.loads(capture.read_text(encoding="utf-8"))
    assert captured["ssh_connect"] is True
    assert captured["gitdir_write"] is True
    assert captured["meta_api_key_present"] is False


def test_muse_jsonl_completion_and_final_message_ignore_deltas(tmp_path):
    tail = tmp_path / "muse.tail"
    tail.write_text(_complete_jsonl(), encoding="utf-8")

    terminal = goalflight_watch._last_line_is_terminal_marker(
        tail, expected_dispatch_id="dispatch-1", muse_output=True
    )
    assert terminal == {"line": 2, "kind": "COMPLETE", "text": "dispatch-1 — done"}
    assert goalflight_watch._final_terminal_marker(
        tail, expected_dispatch_id="dispatch-1", muse_output=True
    ) == terminal
    scanner = goalflight_watch.IncrementalTailScanner(
        tail, expected_dispatch_id="dispatch-1", muse_output=True
    )
    assert scanner.scan().terminal == terminal
    message, _boundary = dispatch._final_message(tail, "muse", terminal, running=False)
    assert message == "Finished the requested work.\n!COMPLETE: dispatch-1 — done"
    assert goalflight_terminal.muse_completed_text_from_tail(tail) == message


def test_muse_failed_and_cancelled_terminals_are_not_success(tmp_path):
    for terminal in ("failed", "cancelled"):
        tail = tmp_path / f"{terminal}.tail"
        text = (
            "model `ember` does not exist or you lack access [request_id=test]"
            if terminal == "failed"
            else "run cancelled"
        )
        tail.write_text(
            _event(
                f"run.terminal.{terminal}",
                seq=2,
                terminal=terminal,
                text=text,
            ) + "\n",
            encoding="utf-8",
        )
        assert goalflight_watch._final_terminal_marker(
            tail, expected_dispatch_id="dispatch-1", muse_output=True
        ) is None
        if terminal == "failed":
            failure = goalflight_terminal.muse_failure_from_tail(tail)
            assert failure is not None
            assert failure["state"] == "failed"
            assert failure["reason"] == f"muse_terminal_failed: {text}"
            assert "worker_dead" not in failure["reason"]
        else:
            assert goalflight_watch._worker_dead_no_marker_reason(
                tail, muse_output=True
            ) == "worker_dead_no_terminal_marker:death_cause=muse_terminal_cancelled"


def test_muse_usage_contributor_model_is_a_policy_failure(tmp_path):
    tail = tmp_path / "muse-usage.tail"
    tail.write_text(
        _usage_event(1, ["muse-spark-1.3-contributor"]) + "\n" + _complete_jsonl(),
        encoding="utf-8",
    )

    failure = goalflight_terminal.muse_failure_from_tail(tail)

    assert failure is not None
    assert failure["state"] == "failed"
    assert failure["reason"] == (
        "muse_policy_violation: run.usage reported contributor model(s): "
        "muse-spark-1.3-contributor"
    )
    assert failure["muse_policy_violation"] == {
        "models": ["muse-spark-1.3-contributor"]
    }

    allowed_tail = tmp_path / "muse-ember-usage.tail"
    allowed_tail.write_text(
        _usage_event(1, ["muse-ember-1.0"]) + "\n" + _complete_jsonl(),
        encoding="utf-8",
    )
    assert goalflight_terminal.muse_failure_from_tail(allowed_tail) is None


def test_muse_contributor_detection_scans_beyond_reconciliation_tail_limit(tmp_path):
    tail = tmp_path / "large-muse.tail"
    with tail.open("w", encoding="utf-8") as stream:
        stream.write(_usage_event(1, ["muse-spark-1.3-contributor"]) + "\n")
        stream.write("x" * (10 * 1024 * 1024 + 1) + "\n")
        stream.write(_usage_event(3, ["muse-ember-1.0"]) + "\n")

    failure = goalflight_terminal.muse_failure_from_tail(tail)

    assert failure is not None
    assert failure["state"] == "failed"
    assert failure["muse_policy_violation"] == {
        "models": ["muse-spark-1.3-contributor"]
    }


def _index_muse_session(
    data_home: Path,
    session_id: str,
    *,
    session_dir: Path,
    workspace: Path,
) -> None:
    session_dir.mkdir(parents=True)
    session_log = session_dir / "session.jsonl"
    session_log.write_text("{}\n", encoding="utf-8")
    index = data_home / "muse" / "session-index.db"
    index.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(index) as db:
        db.execute(
            "CREATE TABLE sessions (session_id TEXT, session_dir TEXT, "
            "session_log_path TEXT, workspace_root TEXT)"
        )
        db.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?)",
            (session_id, str(session_dir), str(session_log), str(workspace)),
        )


def test_muse_headless_resume_reuses_recorded_session(tmp_path, monkeypatch):
    session_id = str(uuid.uuid4())
    data_home = tmp_path / "data"
    session_dir = data_home / "muse" / "sessions" / session_id
    _index_muse_session(data_home, session_id, session_dir=session_dir, workspace=tmp_path)
    monkeypatch.setattr(dispatch, "_wrap_muse_os_sandbox", lambda argv, _args: argv)
    args = _args(
        tmp_path,
        parent_dispatch_id="dispatch-parent",
        engine_session_id=session_id,
        _account_env={"XDG_DATA_HOME": str(data_home)},
    )

    argv, _stdin_path = dispatch.build_worker(args, tmp_path / "resume.md", [])

    assert goalflight_engine_sessions.resume_engine("muse") == "muse"
    assert argv[-2:] == ["--session-id", session_id]
    assert goalflight_engine_sessions.session_argv(
        "muse", session_id, resume=True
    ) == ["--session-id", session_id]


def test_muse_resume_refuses_missing_session(tmp_path):
    args = _args(
        tmp_path,
        parent_dispatch_id="dispatch-parent",
        engine_session_id=str(uuid.uuid4()),
        _account_env={"XDG_DATA_HOME": str(tmp_path / "data")},
    )

    with pytest.raises(dispatch.DispatchUsageError, match="missing from its session store"):
        dispatch.build_worker(args, tmp_path / "resume.md", [])


def test_muse_resume_refuses_session_from_another_workspace(tmp_path):
    session_id = str(uuid.uuid4())
    data_home = tmp_path / "data"
    session_dir = data_home / "muse" / "sessions" / session_id
    other_workspace = tmp_path / "other-seat"
    other_workspace.mkdir()
    _index_muse_session(data_home, session_id, session_dir=session_dir, workspace=other_workspace)
    args = _args(
        tmp_path,
        parent_dispatch_id="dispatch-parent",
        engine_session_id=session_id,
        _account_env={"XDG_DATA_HOME": str(data_home)},
    )

    with pytest.raises(dispatch.DispatchUsageError, match="not resume seat"):
        dispatch.build_worker(args, tmp_path / "resume.md", [])


def test_muse_trace_liveness_uses_recorded_session_directory(tmp_path, monkeypatch):
    home = tmp_path / "home"
    data_home = tmp_path / "data"
    session_id = str(uuid.uuid4())
    session_dir = data_home / "muse" / "sessions" / session_id
    session_dir.mkdir(parents=True)
    trace = session_dir / "events.jsonl"
    trace.write_text("{}\n", encoding="utf-8")
    index = data_home / "muse" / "session-index.db"
    with sqlite3.connect(index) as db:
        db.execute(
            "CREATE TABLE sessions (session_id TEXT, session_dir TEXT, "
            "session_log_path TEXT, workspace_root TEXT)"
        )
        db.execute(
            "INSERT INTO sessions VALUES (?, ?, ?, ?)",
            (session_id, str(session_dir), str(trace), str(tmp_path)),
        )
    monkeypatch.setenv("XDG_DATA_HOME", str(data_home))
    liveness = goalflight_watch.TraceLiveness(
        dispatch_id="dispatch-1",
        worker_pid=123,
        engine="muse",
        engine_session_id=session_id,
        worker_cwd=tmp_path,
        state_dir=tmp_path,
        home=home,
        retry_secs=0,
    )

    liveness._resolve(now_mono=0)

    assert liveness.path == trace


def test_muse_usage_logged_out_becomes_one_unavailable_row(tmp_path, monkeypatch):
    bin_dir = _fake_muse(tmp_path)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    spec = next(spec for spec in goalflight_usage.READERS if spec.key == "muse")

    rows = goalflight_usage.run_reader(spec, readers_dir=tmp_path / "no-readers")

    assert rows == [goalflight_usage.unavailable_row("muse")]


def test_muse_usage_without_metered_allowance_is_known(tmp_path, monkeypatch):
    bin_dir = _fake_muse(tmp_path)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv(
        "MUSE_USAGE_OUTPUT",
        json.dumps({"schemaVersion": 1, "allowance": None, "reason": "no_allowance", "hint": None}),
    )
    spec = next(spec for spec in goalflight_usage.READERS if spec.key == "muse")

    rows = goalflight_usage.run_reader(spec, readers_dir=tmp_path / "no-readers")

    assert len(rows) == 1
    assert rows[0]["remaining"] == "no metered allowance"
    assert "unavailable" not in rows[0]["flags"]
