#!/usr/bin/env python3
"""b-217 / b-227: queued and resumed launches must keep dispatch-affecting flags.

Two reconstruction sites used to rebuild a launch argv from a remembered list.
Each dropped whatever its author did not think to copy: queue replay collapsed
``--cwd`` through ``resolve_project_root``, and resume omitted ``--os-sandbox``,
``--read-only``, and the original worker cwd. Assert on the launched argv
(``-C`` / dispatch flags), not on artifacts — artifacts pass while the process
is still rooted in the shared checkout.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_task as T  # noqa: E402
import goalflight_dispatch as D  # noqa: E402
import goalflight_ledger as L  # noqa: E402
import goalflight_dispatch_paths as dispatch_paths  # noqa: E402
import goalflight_steer_mailbox as steer  # noqa: E402
import goalflight_watch as W  # noqa: E402


SESSION_ID = "00000000-0000-4000-8000-000000000033"
CURSOR_HELP_FIXTURE = """                               including write and shell. (default: false)
  --output-format <format>     Output format (only works with --print): text |
                               json | stream-json (default: "text")
  --stream-partial-output      Stream partial output as individual text deltas
                               (only works with --print and stream-json format)
                               (default: false)
  --mode <mode>                Start in the given execution mode. plan:
                               read-only/planning (analyze, propose plans, no
                               edits). ask: Q&A style for explanations and
                               questions (read-only). (choices: "plan", "ask")
  --plan                       Start in plan mode (shorthand for --mode=plan).
                               (default: false)
  --resume [chatId]            Select a session to resume (default: false)
  --continue                   Continue previous session (default: false)
  --model <model>              Model to use (e.g., gpt-5, sonnet-4-thinking).
                               Parameterized models accept quoted bracket
                               overrides, e.g.
                               'claude-opus-4-8[context=1m,effort=high,fast=false]'
  --list-models                List available models and exit (default: false)
  -f, --force                  Force allow commands unless explicitly denied
                               (default: false)
  --yolo                       Alias for --force (Run Everything) (default:
                               false)
  --auto-review                Use Auto-review (Smart Auto): a server classifier
                               auto-runs safe tool calls and prompts for the
                               rest (default: false)
  --sandbox <mode>             Explicitly enable or disable sandbox mode
                               (overrides config) (choices: "enabled",
                               "disabled")
  --approve-mcps               Automatically approve all MCP servers (default: false)
  --trust                      Trust the current workspace without prompting
                               (default: false)
  --workspace <path-or-name>   Workspace directory or saved workspace name to
                               use (defaults to current working directory)
  --add-dir <path>             Add an additional workspace root directory
"""


def _grok_read_only_account_env() -> dict[str, str]:
    account_home = Path.home() / ".goal-flight" / "accounts" / "probe" / "grok"
    return {
        "HOME": str(account_home),
        "XDG_CONFIG_HOME": str(account_home / ".config"),
        "XDG_STATE_HOME": str(account_home / ".local" / "state"),
        "XDG_DATA_HOME": str(account_home / ".local" / "share"),
    }


pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="worktree cwd and worker-CLI resume are local POSIX-only",
)


def test_submit_flag_is_rejected_by_argparse() -> None:
    with pytest.raises(SystemExit) as exc_info:
        D._build_launch_parser().parse_args(["--submit"])
    assert exc_info.value.code == 2


def test_read_only_help_names_worker_limits() -> None:
    help_text = " ".join(D._build_launch_parser().format_help().split())
    assert "Bash/Write/Edit" in help_text
    assert "cannot commit or write a review artifact" in help_text


def _cursor_worker_args(*, read_only: bool) -> argparse.Namespace:
    return argparse.Namespace(
        agent="cursor",
        cwd="/repo/worktrees/s-1",
        model="grok-4.7-high",
        os_sandbox=None,
        read_only=read_only,
        parent_dispatch_id=None,
        cursor_session_id=None,
        dispatch_id="cursor-argv-test",
        resume_reconstruction=False,
    )


def test_cursor_read_only_argv_uses_native_read_only_mode_and_sandbox(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    monkeypatch.setattr(D.shutil, "which", lambda _name: sys.executable)

    def fake_help(argv, **kwargs):
        assert argv == [sys.executable, "--help"]
        assert kwargs["timeout"] == 3
        return subprocess.CompletedProcess(argv, 0, stdout=CURSOR_HELP_FIXTURE, stderr="")

    monkeypatch.setattr(D.subprocess, "run", fake_help)
    monkeypatch.setattr(D, "_wrap_cursor_os_sandbox", lambda argv, _args: argv)
    args = _cursor_worker_args(read_only=True)
    args._account_env = {
        "GOALFLIGHT_REMOTE_CI_SPOOL_DIR": "/state/goal-flight/remote-ci/spool",
        "GOALFLIGHT_QUESTION_OUTBOX_DIR": "/state/goal-flight/dispatch/cursor-argv-test.questions",
    }
    argv, stdin_path = D.build_worker(args, "/tmp/prompt.md", [])

    assert argv[:2] == ["cursor-agent", "-p"]
    assert argv[argv.index("--mode") + 1] in {"ask", "plan"}
    assert argv[argv.index("--sandbox") + 1] == "enabled"
    add_dir = argv.index("--add-dir")
    assert argv[add_dir + 1] == "/state/goal-flight/remote-ci/spool/requests"
    assert argv[argv.index("--add-dir", add_dir + 2) + 1] == (
        "/state/goal-flight/dispatch/cursor-argv-test.questions"
    )
    assert not {"--force", "-f", "--yolo"}.intersection(argv)
    assert stdin_path == "/tmp/prompt.md"


def test_cursor_writer_argv_keeps_justified_force_flag() -> None:
    args = _cursor_worker_args(read_only=False)
    args._account_env = {
        "GOALFLIGHT_QUESTION_OUTBOX_DIR": "/state/goal-flight/dispatch/cursor-argv-test.questions",
    }
    argv, stdin_path = D.build_worker(args, "/tmp/prompt.md", [])

    assert argv[:8] == [
        "cursor-agent",
        "-p",
        "--force",
        "--add-dir",
        "/state/goal-flight/dispatch/cursor-argv-test.questions",
        "--trust",
        "--output-format",
        "text",
    ]
    assert argv[8:] == [
        "--workspace",
        "/repo/worktrees/s-1",
        "--model",
        "grok-4.7-high",
    ]
    assert "--mode" not in argv
    assert "--sandbox" not in argv
    assert stdin_path == "/tmp/prompt.md"


@pytest.mark.parametrize(
    "raw",
    [
        ["cursor-agent", "-p", "--mode", "plan", "--sandbox", "enabled"],
        [
            "/bin/sh",
            "-c",
            "cursor-agent -p --force --trust",
            "--mode",
            "ask",
            "--sandbox",
            "enabled",
        ],
    ],
    ids=["native-flags", "shell-wrapped-bypass"],
)
def test_cursor_read_only_raw_argv_is_always_refused(raw: list[str]) -> None:
    with pytest.raises(D.DispatchUsageError, match="raw cursor argv is not allowed"):
        D.build_worker(_cursor_worker_args(read_only=True), None, raw)


def test_cursor_read_only_raw_refusal_is_permanent_and_exits_64(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = D.main(
        [
            "--agent", "cursor", "--read-only", "--dispatch-id", "cursor-raw-refused",
            "--prompt", "read only", "--", "/bin/sh", "-c",
            "cursor-agent -p --force --trust", "--mode", "ask", "--sandbox", "enabled",
        ]
    )
    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        line for line in captured.out.splitlines()
        if line.startswith(D.DISPATCH_REFUSED_PREFIX)
    )
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == "cursor-raw-refused"
    assert payload["permanent"] is True
    assert payload["state"] == "refused"
    assert payload["reason"] == (
        "raw cursor argv is not allowed for read-only; use the preset"
    )


def test_cursor_read_only_acp_is_permanently_refused(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = D.main(
        [
            "--agent", "cursor", "--shape", "acp", "--read-only",
            "--dispatch-id", "cursor-acp-refused", "--prompt", "read only",
        ]
    )
    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        line for line in captured.out.splitlines()
        if line.startswith(D.DISPATCH_REFUSED_PREFIX)
    )
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == "cursor-acp-refused"
    assert payload["permanent"] is True
    assert payload["state"] == "refused"
    assert "ACP" in payload["reason"]


@pytest.mark.parametrize(
    ("agent", "shape_args"),
    [
        ("Cursor", ["--shape", "acp"]),
        (" cursor ", ["--shape", "acp"]),
        ("Cursor-Agent", ["--shape", "acp"]),
        ("Cursor-Agent", ["--interactive"]),
    ],
    ids=["uppercase", "whitespace", "cursor-agent-alias", "interactive"],
)
def test_cursor_acp_alias_read_only_is_permanently_refused_before_launch(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    agent: str,
    shape_args: list[str],
) -> None:
    later_policy_checks: list[str] = []
    acp_launches: list[str] = []

    def stop_after_read_only_guard(*_args, **_kwargs):
        later_policy_checks.append("reached")
        raise D.DispatchUsageError("test stop after Cursor read-only guard")

    monkeypatch.setattr(D, "_refuse_launch_model_policy", stop_after_read_only_guard)
    monkeypatch.setattr(
        D,
        "_run_acp_shape",
        lambda args, **_kwargs: acp_launches.append(args.agent),
    )
    dispatch_id = "cursor-acp-alias-refused"
    code = D.main(
        [
            "--agent", agent, *shape_args, "--read-only", "--dispatch-id",
            dispatch_id, "--prompt", "read only",
        ]
    )

    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        line for line in captured.out.splitlines()
        if line.startswith(D.DISPATCH_REFUSED_PREFIX)
    )
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == dispatch_id
    assert payload["permanent"] is True
    assert payload["state"] == "refused"
    assert "ACP" in payload["reason"]
    assert later_policy_checks == []
    assert acp_launches == []


@pytest.mark.parametrize("agent", ["Cursor", " cursor ", "Cursor-Agent"])
def test_cursor_acp_alias_respects_kill_switch(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    agent: str,
) -> None:
    later_launch_steps: list[str] = []
    monkeypatch.setattr(D, "_cursor_acp_enabled", lambda: False)
    monkeypatch.setattr(D, "_refuse_launch_model_policy", lambda *_args: None)

    def stop_if_kill_switch_is_missed(_args):
        later_launch_steps.append("engine session")
        raise AssertionError("Cursor ACP kill switch did not stop launch")

    monkeypatch.setattr(
        D, "_ensure_assigned_engine_session", stop_if_kill_switch_is_missed
    )
    code = D.main(
        [
            "--agent", agent, "--shape", "acp", "--dispatch-id",
            "cursor-acp-kill-switch", "--prompt", "read only",
        ]
    )

    captured = capsys.readouterr()
    assert code == 64
    assert "cursor over acp is blocked pending a fix" in captured.err
    assert later_launch_steps == []


def test_read_only_worker_label_refuses_raw_cursor_executable() -> None:
    args = _cursor_worker_args(read_only=True)
    args.agent = "worker"
    raw = ["cursor-agent", "-p", "--force", "--trust", "write a marker"]

    with pytest.raises(D.DispatchUsageError, match="raw cursor argv is not allowed"):
        D.build_worker(args, None, raw)


def test_read_only_worker_label_cursor_refusal_is_permanent(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    later_policy_checks: list[str] = []

    def stop_after_cursor_guard(*_args, **_kwargs):
        later_policy_checks.append("reached")
        raise D.DispatchUsageError("test stop after raw Cursor guard")

    monkeypatch.setattr(D, "_refuse_launch_model_policy", stop_after_cursor_guard)
    dispatch_id = "worker-raw-cursor-refused"
    code = D.main(
        [
            "--agent", "worker", "--read-only", "--dispatch-id", dispatch_id,
            "--prompt", "read only", "--", "cursor-agent", "-p", "--force",
            "--trust", "write a marker",
        ]
    )

    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        line for line in captured.out.splitlines()
        if line.startswith(D.DISPATCH_REFUSED_PREFIX)
    )
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == dispatch_id
    assert payload["permanent"] is True
    assert payload["state"] == "refused"
    assert payload["reason"] == (
        "raw cursor argv is not allowed for read-only; use the preset"
    )
    assert later_policy_checks == []


@pytest.mark.parametrize(
    "failure", ["missing-binary", "nonzero", "timeout", "oserror", "file-not-found"]
)
def test_cursor_read_only_refuses_when_help_probe_fails(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    calls: list[list[str]] = []
    if failure == "missing-binary":
        monkeypatch.setattr(D.shutil, "which", lambda _name: None)
    else:
        monkeypatch.setattr(D.shutil, "which", lambda _name: sys.executable)

        def fake_help(argv, **kwargs):
            calls.append(argv)
            assert kwargs["timeout"] == 3
            if failure == "timeout":
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            if failure == "oserror":
                raise OSError("probe failed")
            if failure == "file-not-found":
                raise FileNotFoundError("cursor-agent disappeared")
            return subprocess.CompletedProcess(argv, 2, stdout="", stderr="failed")

        monkeypatch.setattr(D.subprocess, "run", fake_help)

    with pytest.raises(D.DispatchUsageError, match="cursor --read-only"):
        D.build_worker(_cursor_worker_args(read_only=True), "/tmp/prompt.md", [])
    assert len(calls) == (0 if failure == "missing-binary" else 1)
    if failure in {"missing-binary", "timeout", "oserror", "file-not-found"}:
        with pytest.raises(D.DispatchUsageError):
            D.build_worker(_cursor_worker_args(read_only=True), "/tmp/prompt.md", [])
        assert len(calls) == (0 if failure == "missing-binary" else 2)
        assert D._probe_cursor_read_only_mode.cache_info().currsize == 0
    else:
        with pytest.raises(D.DispatchUsageError):
            D.build_worker(_cursor_worker_args(read_only=True), "/tmp/prompt.md", [])
        assert len(calls) == 1
        assert D._probe_cursor_read_only_mode.cache_info().currsize == 1


def test_cursor_read_only_help_probe_cache_tracks_binary_mtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    monkeypatch.setattr(D.shutil, "which", lambda _name: "/fake/cursor-agent")
    mtime_ns = [100]

    class _FakeStat:
        @property
        def st_mtime_ns(self) -> int:
            return mtime_ns[0]

    monkeypatch.setattr(D.Path, "stat", lambda _path: _FakeStat())
    calls: list[list[str]] = []

    def fake_help(argv, **kwargs):
        calls.append(argv)
        assert kwargs["timeout"] == 3
        return subprocess.CompletedProcess(argv, 0, stdout=CURSOR_HELP_FIXTURE, stderr="")

    monkeypatch.setattr(D.subprocess, "run", fake_help)
    assert D._cursor_read_only_mode() in {"ask", "plan"}
    assert D._cursor_read_only_mode() in {"ask", "plan"}
    assert len(calls) == 1
    mtime_ns[0] = 101
    assert D._cursor_read_only_mode() in {"ask", "plan"}
    assert len(calls) == 2


@pytest.mark.parametrize("failure", ["timeout", "oserror", "file-not-found"])
def test_cursor_read_only_probe_failure_emits_retryable_refusal(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: str,
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    real_run = subprocess.run
    real_which = shutil.which
    binary = sys.executable
    monkeypatch.setattr(
        D.shutil,
        "which",
        lambda name: binary if name == "cursor-agent" else real_which(name),
    )
    calls: list[list[str]] = []

    def fake_help(argv, *args, **kwargs):
        if argv == [binary, "--help"]:
            calls.append(argv)
            if failure == "timeout":
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            if failure == "file-not-found":
                raise FileNotFoundError("cursor-agent disappeared")
            raise OSError("cursor-agent could not be executed")
        return real_run(argv, *args, **kwargs)

    monkeypatch.setattr(D.subprocess, "run", fake_help)
    code = D.main(
        [
            "--agent", "cursor", "--read-only", "--dispatch-id",
            f"cursor-probe-{failure}", "--model", "grok-4.7-high",
            "--unregistered-forced", "--in-place", "--prompt", "read only",
        ]
    )
    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        line for line in captured.out.splitlines()
        if line.startswith(D.DISPATCH_REFUSED_PREFIX)
    )
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == f"cursor-probe-{failure}"
    assert payload["permanent"] is False
    assert payload["state"] == "refused"
    assert "cursor --read-only transient:" in payload["reason"]
    attempt = subprocess.CompletedProcess(
        ["goalflight_dispatch.py"], code, stdout=captured.out, stderr=captured.err
    )
    assert D._classify_local_pre_spawn_attempt(attempt) == (
        D.LAUNCH_ATTEMPT_CLASS_PROVEN_TRANSIENT
    )
    with pytest.raises(D.DispatchUsageError):
        D._cursor_read_only_mode()
    assert len(calls) == 2


@pytest.mark.parametrize(
    ("dispatch_id", "help_text", "expected_reason"),
    [
        (
            "cursor-missing-mode",
            CURSOR_HELP_FIXTURE.replace(
                'choices: "plan", "ask"', 'choices: "edit"'
            ),
            "must advertise --mode ask or --mode plan",
        ),
        (
            "cursor-disabled-sandbox",
            CURSOR_HELP_FIXTURE.replace(
                '"enabled",\n                               "disabled")', '"disabled")'
            ),
            "--sandbox enabled",
        ),
    ],
    ids=["no-supported-mode", "sandbox-disabled-only"],
)
def test_cursor_read_only_refuses_without_required_help_choice(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    dispatch_id: str,
    help_text: str,
    expected_reason: str,
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    for name, path in {
        "GOALFLIGHT_STATE_DIR": tmp_path / "state",
        "GOALFLIGHT_DISPATCH_DIR": tmp_path / "dispatch",
        "GOALFLIGHT_JOURNAL_DIR": tmp_path / "journal",
        "GOALFLIGHT_WAKE_LEDGER": tmp_path / "wake-ledger.jsonl",
        "GOALFLIGHT_MESSAGES_DIR": tmp_path / "messages",
        "GOALFLIGHT_TASK_STORE": tmp_path / "task-store",
        "GOALFLIGHT_PIDFILE_DIR": tmp_path / "pidfiles",
    }.items():
        monkeypatch.setenv(name, str(path))
    monkeypatch.setenv("GOALFLIGHT_CAPACITY_CONF", "/dev/null")
    real_run = subprocess.run
    real_which = shutil.which
    binary = sys.executable
    calls: list[list[str]] = []
    monkeypatch.setattr(
        D.shutil,
        "which",
        lambda name: binary if name == "cursor-agent" else real_which(name),
    )

    def fake_help(argv, *args, **kwargs):
        if argv == [binary, "--help"]:
            calls.append(argv)
            return subprocess.CompletedProcess(
                argv, 0, stdout=help_text, stderr=""
            )
        return real_run(argv, *args, **kwargs)

    monkeypatch.setattr(D.subprocess, "run", fake_help)
    original_build_worker = D.build_worker
    built_argv: list[list[str]] = []

    def stop_if_read_only_check_accepts_unsafe_help(args, prompt_path, raw_argv):
        worker_argv, _stdin_path = original_build_worker(args, prompt_path, raw_argv)
        built_argv.append(worker_argv)
        raise D.DispatchUsageError("test stop after unsafe Cursor argv construction")

    monkeypatch.setattr(D, "build_worker", stop_if_read_only_check_accepts_unsafe_help)
    code = D.main(
        [
            "--agent", "cursor", "--read-only", "--dispatch-id",
            dispatch_id, "--model", "grok-4.7-high",
            "--unregistered-forced", "--in-place", "--prompt", "read only",
        ]
    )

    captured = capsys.readouterr()
    assert code == 64
    refusal = next(
        (
            line for line in captured.out.splitlines()
            if line.startswith(D.DISPATCH_REFUSED_PREFIX)
        ),
        None,
    )
    assert refusal is not None, f"stdout={captured.out!r}; stderr={captured.err!r}"
    payload = json.loads(refusal[len(D.DISPATCH_REFUSED_PREFIX) :])
    assert payload["dispatch_id"] == dispatch_id
    assert payload["permanent"] is True
    assert payload["state"] == "refused"
    assert expected_reason in payload["reason"]
    assert built_argv == []
    assert len(calls) == 1


@pytest.mark.parametrize(
    "help_text",
    [
        CURSOR_HELP_FIXTURE.replace(
            '  --mode <mode>                Start in the given execution mode. plan:\n'
            '                               read-only/planning (analyze, propose plans, no\n'
            '                               edits). ask: Q&A style for explanations and\n'
            '                               questions (read-only). (choices: "plan", "ask")\n',
            "",
        ),
        CURSOR_HELP_FIXTURE.replace(
            '  --sandbox <mode>             Explicitly enable or disable sandbox mode\n'
            '                               (overrides config) (choices: "enabled",\n'
            '                               "disabled")\n',
            "",
        ),
    ],
    ids=["missing-sandbox-flag", "missing-mode-flag"],
)
def test_cursor_read_only_refuses_when_required_cli_flag_is_missing(
    monkeypatch: pytest.MonkeyPatch, help_text: str
) -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    monkeypatch.setattr(D.shutil, "which", lambda _name: sys.executable)

    def fake_help(argv, **_kwargs):
        return subprocess.CompletedProcess(argv, 0, stdout=help_text, stderr="")

    monkeypatch.setattr(D.subprocess, "run", fake_help)

    with pytest.raises(D.DispatchUsageError, match="cursor --read-only refused"):
        D.build_worker(_cursor_worker_args(read_only=True), "/tmp/prompt.md", [])


def test_installed_cursor_help_advertises_read_only_flags_when_available() -> None:
    D._probe_cursor_read_only_mode.cache_clear()
    binary = shutil.which("cursor-agent")
    if binary is None:
        pytest.skip("cursor-agent is not installed")
    try:
        mode = D._cursor_read_only_mode()
    except D.DispatchUsageError as exc:
        message = str(exc).lower()
        if "permissionerror" in message and (
            "operation not permitted" in message or "permission denied" in message
        ):
            pytest.skip("sandbox denies exec of cursor-agent")
        raise
    assert mode in {"ask", "plan"}
    try:
        result = subprocess.run(
            [binary, "--help"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except PermissionError:
        pytest.skip("sandbox denies exec of cursor-agent")

    assert result.returncode == 0, result.stderr
    help_text = " ".join((result.stdout + "\n" + result.stderr).split())
    mode_start = help_text.find("--mode <mode>")
    sandbox_start = help_text.find("--sandbox <mode>")
    assert mode_start >= 0, help_text
    assert sandbox_start > mode_start, help_text
    mode_help = help_text[mode_start:sandbox_start]
    assert '"ask"' in mode_help or '"plan"' in mode_help
    assert '"enabled"' in help_text[sandbox_start : sandbox_start + 300]


def test_removed_bulk_dispatch_commands_are_rejected_and_absent_from_help() -> None:
    parser = T.build_parser()
    help_text = parser.format_help()
    frontier_command = "dispatch" + "-frontier"
    assert frontier_command not in help_text
    assert "pipe" not in help_text
    for command in (frontier_command, "pipe"):
        with pytest.raises(SystemExit) as exc_info:
            parser.parse_args([command])
        assert exc_info.value.code == 2


@pytest.fixture(autouse=True)
def _isolated_state(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()
    state = tmp_path / "state"
    monkeypatch.setenv("HOME", str(home))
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
    monkeypatch.delenv("GOALFLIGHT_PROJECT_ROOT", raising=False)
    for key in (
        "GOALFLIGHT_CONTROLLER_LABEL",
        "GOALFLIGHT_CONTROLLER_PID",
        "GOALFLIGHT_CONTROLLER_SESSION_ID",
        "GOALFLIGHT_CONTROLLER_LEASE_NONCE",
    ):
        monkeypatch.delenv(key, raising=False)


def test_daemon_spawn_uses_file_backed_spec_stdin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed: dict[str, object] = {}

    def fake_run(argv, **kwargs):
        assert "input" not in kwargs
        spec_file = kwargs["stdin"]
        spec_file.seek(0)
        observed["spec"] = json.loads(spec_file.read().decode("utf-8"))
        return subprocess.CompletedProcess(
            argv, 0, stdout='{"pid": 123}\n', stderr=""
        )

    monkeypatch.setattr(D.subprocess, "run", fake_run)
    prompt = "prompt-" + ("x" * 100_000)
    pid = D._spawn_daemonized_process(
        ["worker", prompt], env={}, label="file-backed-spec"
    )

    assert pid == 123
    assert observed["spec"]["argv"] == ["worker", prompt]


@pytest.mark.parametrize(
    ("overrides", "filter_stdout", "expected"),
    [
        ({}, True, True),
        ({"output_redaction_filter": True}, True, True),
        ({"output_redaction_filter": False}, True, False),
        ({"output_redaction_filter": False}, False, False),
    ],
)
def test_daemon_spawn_redaction_filter_uses_machine_override(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    overrides: dict,
    filter_stdout: bool,
    expected: bool,
) -> None:
    observed: dict[str, object] = {}

    def fake_run(argv, **kwargs):
        spec_file = kwargs["stdin"]
        spec_file.seek(0)
        observed["spec"] = json.loads(spec_file.read().decode("utf-8"))
        return subprocess.CompletedProcess(
            argv, 0, stdout='{"pid": 123}\n', stderr=""
        )

    monkeypatch.setattr(D, "LOCAL_OVERRIDES", overrides)
    monkeypatch.setattr(D.subprocess, "run", fake_run)
    D._spawn_daemonized_process(
        ["worker"],
        env={},
        stdout_path=tmp_path / "worker.tail",
        serialize_stdout=True,
        filter_stdout=filter_stdout,
        label="worker",
    )

    assert observed["spec"]["redact_stdout"] is expected


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", *args],
        cwd=str(repo),
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@t",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@t",
        },
    )


def _make_repo_with_worktree(root: Path) -> tuple[Path, Path]:
    main = root / "repo"
    main.mkdir()
    _git(main, "init", "-b", "main")
    (main / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(main, "add", "tracked.txt")
    _git(main, "commit", "-m", "base")
    worktree = root / "wt"
    _git(main, "worktree", "add", "-q", "-b", "feat", str(worktree))
    return main.resolve(), worktree.resolve()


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


def _codex_dash_c(cwd: str) -> str:
    argv, _stdin = D.build_worker(
        argparse.Namespace(
            agent="codex",
            cwd=cwd,
            model=None,
            os_sandbox=None,
            read_only=False,
            parent_dispatch_id=None,
            codex_session_id=None,
        ),
        "/tmp/p.md",
        [],
    )
    value = _option_value(argv, "-C")
    assert value is not None, argv
    return value


def _replay_namespace(cwd: str, **over) -> argparse.Namespace:
    base = dict(
        agent="codex",
        dispatch_id="cwd-replay",
        cwd=cwd,
        shape="bash",
        priority="normal",
        billing="sub",
        poll_secs=2.0,
        max_idle_secs=600.0,
        prompt_file="/tmp/p.md",
        prompt=None,
        task_ids=[],
        model=None,
        os_sandbox=None,
        read_only=False,
        fast=False,
        web_research_ok=False,
        web_qa=False,
        ignore_git_warn=True,
        no_orientation=True,
        capacity_wait_s=None,
        account=None,
        interactive=False,
        permission_mode="auto",
        permission_dir=None,
        permission_inline_timeout_s=None,
        permission_user_timeout_s=None,
        permission_allow_tool_title_pattern=[],
        controller_pid=None,
        unregistered_forced=True,
    )
    base.update(over)
    return argparse.Namespace(**base)


def test_canonical_replay_from_original_argv_does_not_collapse_worktree_cwd(
    tmp_path: Path,
) -> None:
    main, worktree = _make_repo_with_worktree(tmp_path)
    args = _replay_namespace(
        str(worktree),
        _original_argv=[
            "--agent",
            "codex",
            "--cwd",
            str(worktree),
            "--prompt-file",
            "/tmp/p.md",
            "--dispatch-id",
            "cwd-replay",
        ],
    )
    argv = D._canonical_replay_argv(
        args,
        [],
        tail=tmp_path / "t.tail",
        status_json=tmp_path / "t.status.json",
    )
    stored = _option_value(argv, "--cwd")
    assert stored is not None, argv
    assert Path(stored).resolve() == worktree
    assert Path(stored).resolve() != main
    assert _codex_dash_c(stored) == str(Path(stored))


def _write_codex_parent(
    tmp_path: Path,
    *,
    dispatch_id: str,
    worktree: Path,
    dispatch_argv: list[str] | None = None,
    os_sandbox: dict | None = None,
    worker_cwd: str | None = None,
) -> Path:
    home = tmp_path / "state" / "dispatch-homes" / dispatch_id
    rollout = (
        home
        / "sessions"
        / "2026"
        / "07"
        / "28"
        / f"rollout-2026-07-28T12-00-00-{SESSION_ID}.jsonl"
    )
    rollout.parent.mkdir(parents=True, exist_ok=True)
    rollout.write_text('{"type":"session_meta"}\n', encoding="utf-8")
    status_path = tmp_path / f"{dispatch_id}.status.json"
    record = {
        "schema": L.SCHEMA,
        "dispatch_id": dispatch_id,
        "agent": "codex",
        "engine": "codex",
        "shape": "bash",
        "account": "old-seat",
        "transport": "dispatch",
        "project_root": str(tmp_path / "repo"),
        "status_path": str(status_path),
        "state": "blocked",
        "terminal_state": "blocked",
        "started_at": L.utc_now(),
        "task_ids": ["t-123"],
        "codex_session_id": SESSION_ID,
        "codex_home": str(home),
        "codex_home_owner_dispatch_id": dispatch_id,
    }
    if dispatch_argv is not None:
        record["dispatch_argv"] = list(dispatch_argv)
        record["request_envelope"] = {"dispatch_argv": list(dispatch_argv)}
    if os_sandbox is not None:
        record["os_sandbox"] = os_sandbox
    if worker_cwd is not None:
        record["worker_cwd"] = worker_cwd
    L.write_record(record)
    return home


def _capture_resume(
    monkeypatch: pytest.MonkeyPatch, child_id: str
) -> list[list[str]]:
    captured: list[list[str]] = []
    monkeypatch.setattr(
        D,
        "_default_dispatch_id",
        lambda _agent: child_id,
    )
    monkeypatch.setattr(
        D,
        "main",
        lambda argv=None, **_kwargs: captured.append(list(argv or [])) or 0,
    )
    return captured


def test_resume_preserves_os_sandbox_and_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legal recorded pair: --os-sandbox off, no --read-only.

    The parser refuses --read-only with a non-read-only --os-sandbox; a fixture
    that plants both would not round-trip through the real launch parser.
    """
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-flags-parent"
    recorded = [
        "--agent",
        "codex",
        "--shape",
        "bash",
        "--dispatch-id",
        parent_id,
        "--cwd",
        str(worktree),
        "--prompt-file",
        str(worktree / "old.md"),
        "--os-sandbox",
        "off",
        "--tail",
        str(tmp_path / "parent.tail"),
        "--status-json",
        str(tmp_path / "parent.status.json"),
        "--task",
        "t-123",
    ]
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        dispatch_argv=recorded,
        worker_cwd=str(worktree),
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-child")

    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree
    assert Path(_option_value(launch, "--cwd") or "").resolve() != main
    assert _option_value(launch, "--os-sandbox") == "off"
    assert "--read-only" not in launch
    assert "--tail" not in launch
    assert "--status-json" not in launch
    assert launch[launch.index("--parent-dispatch-id") + 1] == parent_id
    assert launch[launch.index("--dispatch-id") + 1] == "codex-resume-child"

    child_id = launch[launch.index("--dispatch-id") + 1]
    wait_id = "parent-late-reply"
    question = "authorize the guarded action?"
    parent_mailbox = dispatch_paths.steer_file(parent_id)
    parent_outbox = dispatch_paths.worker_question_outbox_dir(
        parent_id,
        dispatch_dir=parent_mailbox.parent,
    )
    parent_outbox.mkdir(parents=True, exist_ok=True)
    request = steer.write_worker_question_request(
        parent_outbox,
        dispatch_id=parent_id,
        attempt_id="parent-attempt",
        wait_id=wait_id,
        question_kind="USER-CONFIRM",
        question=question,
        timeout_s=30,
    )
    arm = steer.append_worker_wait_started(
        parent_mailbox,
        dispatch_id=parent_id,
        timeout_secs=30,
        question_kind="USER-CONFIRM",
        question_text=question,
        wait_id=wait_id,
        attempt_id="parent-attempt",
        waiter_pid=os.getpid(),
    )
    steer.append_worker_wait_ended(
        parent_mailbox,
        arm,
        decision="timeout",
        context={"reason": "parent wait timed out"},
    )
    late = steer.append_worker_wait_reply(
        parent_mailbox,
        dispatch_id=parent_id,
        wait_id=wait_id,
        text="approved after timeout",
        decision="yes",
    )
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": child_id,
            "parent_dispatch_id": parent_id,
            "project_root": str(main),
            "state": "running",
            "attempt_id": "child-attempt",
        }
    )
    child_mailbox = dispatch_paths.steer_file(child_id)
    child_mailbox.parent.mkdir(parents=True, exist_ok=True)
    child_mailbox.touch()
    child_outbox = dispatch_paths.worker_question_outbox_dir(
        child_id,
        dispatch_dir=child_mailbox.parent,
    )
    child_outbox.mkdir(parents=True, exist_ok=True)
    child_tail = tmp_path / "child.tail"
    child_tail.write_text(f"!STEER-ACK: {late['seq']}\n", encoding="utf-8")
    child_env = os.environ.copy()
    child_env.update(
        {
            "GOALFLIGHT_DISPATCH_ID": child_id,
            "GOALFLIGHT_ATTEMPT_ID": "child-attempt",
            "GOALFLIGHT_STEER_FILE": str(child_mailbox),
            "GOALFLIGHT_QUESTION_OUTBOX_DIR": str(child_outbox),
            "GOALFLIGHT_WORKER_TAIL_FILE": str(child_tail),
        }
    )
    child_env["PYTHONPATH"] = str(ROOT / "scripts") + os.pathsep + child_env.get(
        "PYTHONPATH", ""
    )
    proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "goalflight_dispatch.py"),
            "steer",
            child_id,
            "--wait",
            "--question-kind",
            "USER-CONFIRM",
            "--resume-wait-id",
            wait_id,
            question,
        ],
        env=child_env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert '"text": "approved after timeout"' in proc.stdout, proc.stdout
    assert late["context"]["attempt_id"] == "parent-attempt"
    child_receipt = steer.read_worker_question_settlement(
        child_outbox,
        {
            "dispatch_id": parent_id,
            "attempt_id": "parent-attempt",
            "wait_id": wait_id,
            "deadline_at": request["deadline_at"],
        },
    )
    assert child_receipt and child_receipt["state"] == "reply", child_receipt

    # The resumed child's receipt is first sandboxed in its own outbox. The
    # unsandboxed watcher promotes it to the parent's wait record so sibling
    # resumes observe the same durable consumed-reply identity.
    child_identity = W.goalflight_compat.process_start_identity(os.getpid()) or {}
    W.consume_worker_question_outbox(
        child_outbox,
        child_mailbox,
        child_id,
        worker_pid=os.getpid(),
        worker_start_token=child_identity.get("start_token"),
        worker_pgid=os.getpgrp(),
        active_attempt_id="child-attempt",
        publish_func=lambda _event: None,
    )
    parent_receipt = steer.read_worker_question_settlement(parent_outbox, {
        "dispatch_id": parent_id,
        "attempt_id": "parent-attempt",
        "wait_id": wait_id,
        "deadline_at": request["deadline_at"],
    })
    assert parent_receipt and parent_receipt["state"] == "reply", parent_receipt
    assert parent_receipt["reply_seq"] == late["seq"], parent_receipt

    sibling_id = "codex-resume-sibling"
    sibling_captured = _capture_resume(monkeypatch, sibling_id)
    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    sibling_launch = sibling_captured[0]
    assert sibling_launch[sibling_launch.index("--dispatch-id") + 1] == sibling_id
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": sibling_id,
            "parent_dispatch_id": parent_id,
            "project_root": str(main),
            "state": "running",
            "attempt_id": "sibling-attempt",
        }
    )
    sibling_mailbox = dispatch_paths.steer_file(sibling_id)
    sibling_mailbox.parent.mkdir(parents=True, exist_ok=True)
    sibling_mailbox.touch()
    sibling_outbox = dispatch_paths.worker_question_outbox_dir(
        sibling_id,
        dispatch_dir=sibling_mailbox.parent,
    )
    sibling_outbox.mkdir(parents=True, exist_ok=True)
    sibling_env = dict(child_env)
    sibling_env.update(
        {
            "GOALFLIGHT_DISPATCH_ID": sibling_id,
            "GOALFLIGHT_ATTEMPT_ID": "sibling-attempt",
            "GOALFLIGHT_STEER_FILE": str(sibling_mailbox),
            "GOALFLIGHT_QUESTION_OUTBOX_DIR": str(sibling_outbox),
            "GOALFLIGHT_WORKER_TAIL_FILE": str(tmp_path / "sibling.tail"),
        }
    )
    sibling_proc = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "goalflight_dispatch.py"),
            "steer",
            sibling_id,
            "--wait",
            "--question-kind",
            "USER-CONFIRM",
            "--resume-wait-id",
            wait_id,
            question,
        ],
        env=sibling_env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert sibling_proc.returncode == 64, sibling_proc.stdout + sibling_proc.stderr
    assert "approved after timeout" not in sibling_proc.stdout, sibling_proc.stdout
    assert not steer.worker_question_settlement_path(sibling_outbox, wait_id).exists()


def test_legacy_resume_replays_recorded_model(tmp_path: Path) -> None:
    argv = D._synthesize_resume_base_argv(
        {
            "agent": "grok-code",
            "shape": "bash",
            "record": {"model": "grok-build"},
        },
        cwd=tmp_path,
    )

    assert _option_value(argv, "--model") == "grok-build"


def test_legacy_dispatch_argv_model_reaches_account_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worktree = tmp_path / "grok-worktree"
    worktree.mkdir()
    prompt = tmp_path / "resume.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    model = "grok-build"
    source = {
        "record": {
            "worker_cwd": str(worktree),
            "effective_account": "seat-a",
            "account": "default",
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--shape",
                "bash",
                "--dispatch-id",
                "legacy-model-parent",
                "--cwd",
                str(worktree),
                "--model",
                model,
            ],
        },
        "engine": "grok",
        "agent": "grok-code",
        "shape": "bash",
        "session_id": SESSION_ID,
    }
    resume_args = argparse.Namespace(
        dispatch_id="legacy-model-parent",
        cwd=None,
        unregistered_forced=True,
        controller_label=None,
        controller_pid=None,
        controller_session_id=None,
        account=None,
        os_sandbox=None,
    )
    observed_models = []
    monkeypatch.setattr(D, "_configured_account_names", lambda _engine: ["seat-a"])
    monkeypatch.setattr(D, "_seat_probe_says_usable", lambda _seat, _engine: True)
    monkeypatch.setattr(D, "_account_quota_blocked", lambda *_a, **_k: False)
    monkeypatch.setattr(
        D,
        "_grok_account_admission_reason",
        lambda _account, *, model=None: observed_models.append(model) or None,
    )

    launch = D._resume_launch_argv(
        source,
        child_dispatch_id="legacy-model-child",
        prompt_path=prompt,
        resume_args=resume_args,
    )

    assert _option_value(launch, "--model") == model
    assert observed_models == [model]


def test_resume_preserves_read_only_without_os_sandbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-readonly-parent"
    recorded = [
        "--agent",
        "codex",
        "--shape",
        "bash",
        "--dispatch-id",
        parent_id,
        "--cwd",
        str(worktree),
        "--prompt-file",
        str(worktree / "old.md"),
        "--read-only",
        "--task",
        "t-123",
    ]
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        dispatch_argv=recorded,
        worker_cwd=str(worktree),
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-ro-child")
    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert "--read-only" in launch
    assert "--os-sandbox" not in launch
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree


def test_resume_can_override_inherited_read_only_sandbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-readonly-override-parent"
    recorded = [
        "--agent",
        "codex",
        "--shape",
        "bash",
        "--dispatch-id",
        parent_id,
        "--cwd",
        str(worktree),
        "--prompt-file",
        str(worktree / "old.md"),
        "--read-only",
        "--task",
        "t-123",
    ]
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        dispatch_argv=recorded,
        worker_cwd=str(worktree),
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue with the authorized write.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-writable-child")

    assert (
        D._cmd_resume(
            [
                parent_id,
                "--prompt-file",
                str(prompt),
                "--unregistered-forced",
                "--os-sandbox",
                "workspace-write",
            ]
        )
        == 0
    )
    launch = captured[0]
    assert _option_value(launch, "--os-sandbox") == "workspace-write"
    assert "--read-only" not in launch
    assert "--readonly" not in launch


def test_grok_resume_workspace_write_removes_read_only_deny_rules(
    tmp_path: Path,
) -> None:
    worktree = tmp_path / "grok-worktree"
    worktree.mkdir()
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue with the authorized write.\n", encoding="utf-8")
    parent_id = "grok-readonly-parent"
    source = {
        "record": {
            "worker_cwd": str(worktree),
            "dispatch_argv": [
                "--agent",
                "grok-code",
                "--shape",
                "bash",
                "--dispatch-id",
                parent_id,
                "--cwd",
                str(worktree),
                "--prompt-file",
                str(tmp_path / "old.md"),
                "--read-only",
            ],
        },
        "engine": "grok",
        "agent": "grok-code",
        "shape": "bash",
        "session_id": SESSION_ID,
    }
    resume_args = argparse.Namespace(
        dispatch_id=parent_id,
        cwd=None,
        unregistered_forced=True,
        controller_label=None,
        controller_pid=None,
        controller_session_id=None,
        account=None,
        os_sandbox="workspace-write",
    )

    launch = D._resume_launch_argv(
        source,
        child_dispatch_id="grok-writable-child",
        prompt_path=prompt,
        resume_args=resume_args,
    )

    assert "--read-only" not in launch
    assert "--readonly" not in launch
    assert "--os-sandbox" not in launch
    parsed = D._build_launch_parser().parse_args(launch)
    D._validate_agent_os_sandbox(parsed)
    worker_argv, _stdin = D.build_worker(parsed, prompt, [])
    assert "--deny" not in worker_argv


@pytest.mark.parametrize(
    "recorded_sandbox",
    [
        {"read_only": True},
        {"os_sandbox": {"requested_profile": "read-only"}},
    ],
    ids=["top-level-bit", "sandbox-posture"],
)
def test_synthesized_grok_resume_preserves_legacy_read_only_record(
    tmp_path: Path,
    recorded_sandbox: dict,
) -> None:
    worktree = tmp_path / "legacy-grok-worktree"
    worktree.mkdir()
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue the review.\n", encoding="utf-8")
    parent_id = "legacy-grok-readonly-parent"
    source = {
        "record": {
            "worker_cwd": str(worktree),
            **recorded_sandbox,
        },
        "engine": "grok",
        "agent": "grok-code",
        "shape": "bash",
        "session_id": SESSION_ID,
    }
    resume_args = argparse.Namespace(
        dispatch_id=parent_id,
        cwd=None,
        unregistered_forced=True,
        controller_label=None,
        controller_pid=None,
        controller_session_id=None,
        account=None,
        os_sandbox=None,
    )

    launch = D._resume_launch_argv(
        source,
        child_dispatch_id="legacy-grok-readonly-child",
        prompt_path=prompt,
        resume_args=resume_args,
    )

    assert "--read-only" in launch
    parsed = D._build_launch_parser().parse_args(launch)
    D._validate_agent_os_sandbox(parsed)
    if D.goalflight_compat.is_macos():
        # sandbox-exec refuses a cwd below the system temp root because that
        # root is itself writable in the profile. The argv contract under test
        # is independent of the temporary fixture path.
        parsed.cwd = str(ROOT)
        parsed.account = "probe"
        scratch_dir = tmp_path / "dispatch-scratch"
        scratch_dir.mkdir()
        parsed._account_env = _grok_read_only_account_env()
        parsed._account_env["GOALFLIGHT_SCRATCH_DIR"] = str(scratch_dir)
    worker_argv, _stdin = D.build_worker(parsed, prompt, [])
    if D.goalflight_compat.is_macos():
        assert Path(worker_argv[0]).name == "sandbox-exec", worker_argv
        assert worker_argv.count("--deny") == 2
        assert all(tool in worker_argv for tool in ("Write", "Edit"))
        assert "Bash" not in worker_argv
    else:
        assert worker_argv.count("--deny") == 3
        assert all(tool in worker_argv for tool in ("Write", "Edit", "Bash"))


def test_resume_refuses_old_record_without_cwd_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Real old-shape rows have project_root, not worker_cwd or dispatch_argv.

    Falling back to the shared checkout is the hazard: a write-capable resume
    rooted in the wrong tree can commit successfully before anyone notices.
    """
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-old-shape-parent"
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        os_sandbox={
            "shape": "bash",
            "requested_profile": "off",
            "supported_profile": "off",
            "enforced_profile": "off",
        },
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-old-child")
    rc = D._cmd_resume(
        [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
    )
    assert rc == 64
    assert captured == []
    err = capsys.readouterr().err
    assert "worker_cwd" in err
    assert "dispatch_argv" in err
    assert "--cwd" in err
    with pytest.raises(D.DispatchUsageError) as raised:
        D._resume_worker_cwd(
            {
                "project_root": str(main),
                "os_sandbox": {"requested_profile": "off"},
            }
        )
    message = str(raised.value)
    assert "worker_cwd" in message
    assert "dispatch_argv" in message
    assert "--cwd" in message


def test_resume_explicit_cwd_overrides_missing_cwd_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Operator --cwd is informed consent; the shared checkout is not."""
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-cwd-override-parent"
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        os_sandbox={
            "shape": "bash",
            "requested_profile": "off",
            "supported_profile": "off",
            "enforced_profile": "off",
        },
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-override-child")
    assert (
        D._cmd_resume(
            [
                parent_id,
                "--prompt-file",
                str(prompt),
                "--unregistered-forced",
                "--cwd",
                str(worktree),
            ]
        )
        == 0
    )
    launch = captured[0]
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree
    assert Path(_option_value(launch, "--cwd") or "").resolve() != main
    assert _option_value(launch, "--os-sandbox") == "off"


def test_resume_binds_worker_cwd_without_dispatch_argv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round-1 records store worker_cwd even when dispatch_argv is absent."""
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-meta-parent"
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        worker_cwd=str(worktree),
        os_sandbox={
            "shape": "bash",
            "requested_profile": "off",
            "supported_profile": "off",
            "enforced_profile": "off",
        },
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-meta-child")
    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree
    assert Path(_option_value(launch, "--cwd") or "").resolve() != main
    assert _option_value(launch, "--os-sandbox") == "off"


def test_resume_strips_worktree_and_keeps_recorded_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resume must not replay --worktree: that mints a sibling pooled seat."""
    main, worktree = _make_repo_with_worktree(tmp_path)
    parent_id = "resume-worktree-parent"
    recorded = [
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
        str(worktree / "old.md"),
        "--task",
        "t-123",
    ]
    _write_codex_parent(
        tmp_path,
        dispatch_id=parent_id,
        worktree=worktree,
        dispatch_argv=recorded,
        worker_cwd=str(worktree),
    )
    prompt = tmp_path / "revisions.md"
    prompt.write_text("continue.\n", encoding="utf-8")
    captured = _capture_resume(monkeypatch, "codex-resume-wt-child")
    assert (
        D._cmd_resume(
            [parent_id, "--prompt-file", str(prompt), "--unregistered-forced"]
        )
        == 0
    )
    launch = captured[0]
    assert "--worktree" not in launch
    assert Path(_option_value(launch, "--cwd") or "").resolve() == worktree
    assert Path(_option_value(launch, "--cwd") or "").resolve() != main


def test_every_launch_flag_is_classified() -> None:
    """A new launch-parser flag must be classified, or it will be dropped silently.

    Preserve-class flags are carried by reconstructing from the original
    invocation. Replace/inject/strip are the per-attempt exceptions. Adding a
    dispatch-affecting flag without classifying it must fail here.
    """
    parser = D._build_launch_parser()
    observed = set(parser._option_string_actions)
    classified = set(D.LAUNCH_ARGV_CLASS)
    extra = sorted(observed - classified)
    missing = sorted(classified - observed)
    assert extra == [], f"unclassified launch flags: {extra}"
    assert missing == [], f"classified flags missing from parser: {missing}"
    boolean_types = {"_StoreTrueAction", "_StoreFalseAction", "_HelpAction"}
    for flag, cls in D.LAUNCH_ARGV_CLASS.items():
        if cls not in {"strip", "inject", "ignore", "replace"}:
            continue
        action = parser._option_string_actions[flag]
        takes_value = type(action).__name__ not in boolean_types
        if takes_value and flag != "--stats":
            assert flag in D._REPLAY_VALUE_OPTIONS, flag


def test_preserve_class_flags_survive_original_argv_replay(tmp_path: Path) -> None:
    parser = D._build_launch_parser()
    original: list[str] = [
        "--agent",
        "codex",
        "--dispatch-id",
        "class-replay",
        "--prompt-file",
        "/tmp/p.md",
    ]
    dummies = {
            "--cwd": str(tmp_path),
            "--worktree-root": str(tmp_path / "worktrees"),
            "--worktree-pin-holder": "pin-holder",
            "--worktree": "HEAD",
        "--at": "HEAD",
        "--os-sandbox": "off",
        "--model": "gpt-test",
        "--reasoning-effort": "xhigh",
        "--priority": "bulk",
        "--account": "seat-a",
        "--billing": "sub",
        "--shape": "bash",
        "--permission-mode": "auto",
        "--poll-secs": "3.0",
        "--max-idle-secs": "90",
        "--capacity-wait-s": "1.0",
        "--task": "t-1",
        "--permission-dir": "/tmp/perm",
        "--permission-inline-timeout-s": "4",
        "--permission-user-timeout-s": "5",
        "--permission-allow-tool-title-pattern": "title",
        "--controller-label": "lab",
        "--controller-pid": "1",
        "--controller-beacon-pid": "2",
        "--controller-session-id": "nonce",
        "--parent-dispatch-id": "parent",
        "--engine-session-id": "sess",
        "--codex-session-id": "sess",
        "--codex-resume-home": "/tmp/home",
        "--codex-home-owner-dispatch-id": "parent",
        "--session-label": "lab",
    }
    boolean_preserve = []
    for flag, cls in D.LAUNCH_ARGV_CLASS.items():
        if cls != "preserve":
            continue
        if flag in {
            "--agent",
            "--dispatch-id",
            "--prompt-file",
            "--prompt",
        }:
            continue
        action = parser._option_string_actions[flag]
        if type(action).__name__ in {"_StoreTrueAction", "_StoreFalseAction"}:
            boolean_preserve.append(flag)
            original.append(flag)
        elif flag in dummies:
            original.extend([flag, dummies[flag]])
        else:
            raise AssertionError(f"preserve flag {flag} has no dummy value")

    args = parser.parse_args(original)
    args.task_ids = D._parse_task_ids(getattr(args, "tasks", None))
    args._original_argv = list(original)
    replay = D._canonical_replay_argv(
        args,
        [],
        tail=tmp_path / "t.tail",
        status_json=tmp_path / "t.status.json",
    )
    for flag in boolean_preserve:
        assert flag in replay, flag
    for flag, value in dummies.items():
        got = _option_value(replay, flag)
        if flag == "--cwd":
            assert got is not None, flag
            assert Path(got).resolve() == Path(value).resolve(), (flag, got, value)
        else:
            assert got == value, (flag, got, value)
    assert "--readonly" in replay
    assert "--session-label" in replay
    assert _option_value(replay, "--session-label") == "lab"


def test_reconstruct_consults_launch_argv_class() -> None:
    """Classification, not a parallel caller list, is what reconstruction uses.

    A mis-classified inject/strip flag used to survive because _reconstruct
    only dropped what the caller remembered to pass.
    """
    inject_flags = [flag for flag, cls in D.LAUNCH_ARGV_CLASS.items() if cls == "inject"]
    strip_flags = [flag for flag, cls in D.LAUNCH_ARGV_CLASS.items() if cls == "strip"]
    ignore_flags = [
        flag
        for flag, cls in D.LAUNCH_ARGV_CLASS.items()
        if cls == "ignore" and flag not in {"--help", "-h"}
    ]
    recorded = ["--agent", "codex"]
    for flag in (*inject_flags, *strip_flags, *ignore_flags):
        if flag in D._REPLAY_VALUE_OPTIONS or flag == "--stats":
            recorded.extend([flag, "stale"])
        else:
            recorded.append(flag)
    rebuilt = D._reconstruct_launch_argv(recorded)
    for flag in (*inject_flags, *strip_flags, *ignore_flags):
        assert flag not in rebuilt, flag
    assert "--agent" in rebuilt


def test_drain_strips_stale_inject_flags_before_replay(tmp_path: Path) -> None:
    recorded = [
        "--agent",
        "codex",
        "--dispatch-id",
        "drain-double",
        "--from-queue",
        "--launch-detached",
        "--queue-launch-token",
        "stale-token",
        "--queue-claim-path",
        str(tmp_path / "stale.json"),
    ]
    rebuilt = D._drain_launch_argv(
        recorded,
        capacity_wait_s=0.0,
        queue_launch_token="fresh-token",
        queue_claim_path=tmp_path / "fresh.json",
    )
    assert rebuilt.count("--from-queue") == 1, rebuilt
    assert rebuilt.count("--launch-detached") == 1, rebuilt
    assert rebuilt.count("--queue-launch-token") == 1, rebuilt
    assert rebuilt.count("--queue-claim-path") == 1, rebuilt
    assert _option_value(rebuilt, "--queue-launch-token") == "fresh-token"
    assert _option_value(rebuilt, "--queue-claim-path") == str(tmp_path / "fresh.json")


def test_inert_os_sandbox_is_refused_per_combination() -> None:
    refused = (
        ("grok-code", "bash", "read-only"),
        ("grok-code", "bash", "workspace-write"),
        ("grok-code", "bash", "off"),
        ("grok-research", "bash", "read-only"),
        ("claude", "bash", "read-only"),
        ("claude", "acp", "read-only"),
        ("claude-acp", "acp", "workspace-write"),
    )
    if sys.platform != "darwin":
        refused += (
            ("grok-acp", "acp", "read-only"),
            ("codex-acp", "acp", "workspace-write"),
            ("cursor", "acp", "read-only"),
            ("cursor", "bash", "read-only"),
            ("cursor-agent", "bash", "workspace-write"),
        )
    for agent, shape, profile in refused:
        args = argparse.Namespace(
            agent=agent, shape=shape, os_sandbox=profile, read_only=False
        )
        with pytest.raises(D.UnsupportedAgentSandboxRequest) as raised:
            D._validate_agent_os_sandbox(args)
        message = str(raised.value)
        assert "--os-sandbox" in message, (agent, shape, profile, message)
        assert f"agent={agent}" in message, (agent, shape, profile, message)
        assert f"shape={shape}" in message, (agent, shape, profile, message)
        # Names a working alternative without pinning a canned vendor sentence.
        assert "--read-only" in message, (agent, shape, profile, message)


def test_grok_read_only_posture_records_the_preset_wrapper(monkeypatch) -> None:
    args = argparse.Namespace(
        agent="grok-code",
        shape="bash",
        os_sandbox=None,
        read_only=True,
        worker=["--"],
        model=None,
        reasoning_effort=None,
        cwd=None,
    )
    monkeypatch.setattr(D.goalflight_compat, "is_macos", lambda: True)
    wrapped = []

    def record_wrapper(argv, _args):
        wrapped.append(list(argv))
        return ["sandbox-exec", "-p", "(version 1)", *argv]

    monkeypatch.setattr(D, "_wrap_grok_read_only_os_sandbox", record_wrapper)
    raw = D._raw_worker_args(args)

    assert raw == []
    D.build_worker(args, "/tmp/prompt.md", raw)
    assert wrapped, "the delimiter-only launch must use the Grok preset wrapper"
    assert D._os_sandbox_posture(args, worker_pid=123) == {
        "shape": "bash",
        "requested_profile": "read-only",
        "supported_profile": "read-only",
        "enforced_profile": "read-only",
    }
    assert D._enforced_os_sandbox_profile(args, worker_pid=None) is None

    args.worker = ["--", "grok", "--prompt-file", "/tmp/prompt.md"]
    raw = D._raw_worker_args(args)
    assert raw == ["grok", "--prompt-file", "/tmp/prompt.md"]
    assert D._supported_os_sandbox_profile(args) is None
    assert D._enforced_os_sandbox_profile(args, worker_pid=123) is None


def test_raw_cursor_sandbox_wrapper_is_recorded(monkeypatch) -> None:
    import goalflight_adapter_readiness

    monkeypatch.setattr(
        goalflight_adapter_readiness,
        "validate_os_sandbox_request",
        lambda _agent, _profile: None,
    )
    wrapped = []

    def record_wrapper(argv, _args):
        wrapped.append(list(argv))
        return ["sandbox-exec", "-p", "(version 1)", *argv]

    monkeypatch.setattr(D, "_wrap_cursor_os_sandbox", record_wrapper)
    args = argparse.Namespace(
        agent="cursor",
        shape="bash",
        os_sandbox="workspace-write",
        read_only=False,
        worker=["--", "/bin/echo", "sandboxed"],
    )
    raw = D._raw_worker_args(args)

    argv, stdin_path = D.build_worker(args, None, raw)
    assert argv == ["/bin/echo", "sandboxed"]
    assert wrapped == []
    argv = D._wrap_worker_os_sandbox_after_isolation(argv, args)
    assert wrapped == [["/bin/echo", "sandboxed"]]
    assert argv[:3] == ["sandbox-exec", "-p", "(version 1)"]
    assert stdin_path is None
    posture = D._os_sandbox_posture(args, worker_pid=123)
    assert posture["supported_profile"] == "workspace-write"
    assert posture["enforced_profile"] == "workspace-write"


def test_honored_os_sandbox_and_read_only_still_launch() -> None:
    allowed = (
        argparse.Namespace(agent="codex", shape="bash", os_sandbox="off", read_only=False),
        argparse.Namespace(
            agent="codex", shape="bash", os_sandbox="read-only", read_only=False
        ),
        argparse.Namespace(
            agent="codex", shape="bash", os_sandbox="workspace-write", read_only=False
        ),
        argparse.Namespace(agent="codex", shape="bash", os_sandbox=None, read_only=True),
        argparse.Namespace(
            agent="grok-code", shape="bash", os_sandbox=None, read_only=True
        ),
        argparse.Namespace(
            agent="grok-research", shape="bash", os_sandbox=None, read_only=True
        ),
        argparse.Namespace(
            agent="moonshot", shape="bash", os_sandbox="off", read_only=False
        ),
        argparse.Namespace(
            agent="cursor", shape="bash", os_sandbox="off", read_only=False
        ),
        argparse.Namespace(
            agent="cursor-agent", shape="bash", os_sandbox="off", read_only=False
        ),
        argparse.Namespace(
            agent="grok-acp", shape="acp", os_sandbox="off", read_only=False
        ),
        argparse.Namespace(
            agent="codex-acp", shape="acp", os_sandbox="off", read_only=False
        ),
    )
    if sys.platform == "darwin":
        allowed += (
            argparse.Namespace(
                agent="grok-acp", shape="acp", os_sandbox="read-only", read_only=False
            ),
            argparse.Namespace(
                agent="grok-acp",
                shape="acp",
                os_sandbox="workspace-write",
                read_only=False,
            ),
            argparse.Namespace(
                agent="codex-acp",
                shape="acp",
                os_sandbox="workspace-write",
                read_only=False,
            ),
            argparse.Namespace(
                agent="cursor", shape="acp", os_sandbox="read-only", read_only=False
            ),
            argparse.Namespace(
                agent="cursor", shape="bash", os_sandbox="read-only", read_only=False
            ),
            argparse.Namespace(
                agent="cursor", shape="bash", os_sandbox="workspace-write", read_only=False
            ),
            argparse.Namespace(
                agent="cursor-agent",
                shape="bash",
                os_sandbox="workspace-write",
                read_only=False,
            ),
            argparse.Namespace(
                agent="cursor",
                shape="bash",
                os_sandbox="read-only",
                read_only=False,
                model="kimi-k3-high",
            ),
        )
    for args in allowed:
        D._validate_agent_os_sandbox(args)


def test_os_sandbox_help_names_acp_honouring() -> None:
    help_text = D._build_launch_parser().format_help()
    assert "ACP" in help_text
    assert "inert" in help_text.lower()


def test_raw_remainder_still_refuses_inert_os_sandbox() -> None:
    """`-- <cmd>` skips preset guards, not the dispatch-level safety flag."""
    args = argparse.Namespace(
        agent="grok-code",
        shape="bash",
        os_sandbox="read-only",
        read_only=False,
        cwd=None,
    )
    with pytest.raises(D.UnsupportedAgentSandboxRequest) as raised:
        D._validate_before_side_effects(args, [sys.executable, "-c", "print(1)"])
    message = str(raised.value)
    assert "--os-sandbox" in message
    assert "agent=grok-code" in message


def test_permanent_refusal_parser_reads_child_text_not_capacity() -> None:
    refused = subprocess.CompletedProcess(
        args=["dispatch"],
        returncode=64,
        stdout=(
            D.DISPATCH_REFUSED_PREFIX
            + json.dumps(
                {
                    "dispatch_id": "inert-queued",
                    "permanent": True,
                    "reason": (
                        "--os-sandbox read-only is ignored for "
                        "agent=grok-code shape=bash; refusing to launch "
                        "with an inert safety flag."
                    ),
                    "state": "blocked_os_sandbox",
                },
                sort_keys=True,
            )
            + "\n"
        ),
        stderr="goalflight_dispatch: --os-sandbox read-only is ignored\n",
    )
    reason = D._permanent_pre_spawn_refusal_reason(refused)
    assert reason is not None
    assert "--os-sandbox read-only" in reason
    assert "agent=grok-code" in reason

    capacity = subprocess.CompletedProcess(
        args=["dispatch"],
        returncode=2,
        stdout='DISPATCH-BLOCKED {"state": "blocked_capacity"}\n',
        stderr="",
    )
    assert D._permanent_pre_spawn_refusal_reason(capacity) is None

    usage = subprocess.CompletedProcess(
        args=["dispatch"],
        returncode=64,
        stdout="",
        stderr="goalflight_dispatch: label in use; rerun with --takeover\n",
    )
    assert D._permanent_pre_spawn_refusal_reason(usage) is None


def test_drain_terminalizes_permanently_inert_queued_argv(
    tmp_path: Path,
) -> None:
    """A queued grok --os-sandbox combo recorded before the refusal existed
    must not restore-to-queued. Stays red if that restore branch returns.
    """
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Review the change.\n", encoding="utf-8")
    dispatch_id = "inert-queued-grok"
    queue = D._dispatch_queue_dir()
    queue.mkdir(parents=True, exist_ok=True)
    queue_path = queue / f"{dispatch_id}.json"
    argv = [
        "--agent",
        "grok-code",
        "--os-sandbox",
        "read-only",
        "--prompt-file",
        str(prompt),
        "--dispatch-id",
        dispatch_id,
        "--cwd",
        str(tmp_path),
        "--unregistered-forced",
        "--no-orientation",
        "--ignore-git-warn",
        "--tail",
        str(tmp_path / f"{dispatch_id}.tail"),
        "--status-json",
        str(tmp_path / f"{dispatch_id}.status.json"),
    ]
    D._write_json_atomic(
        queue_path,
        {
            "schema": D.DISPATCH_QUEUE_SCHEMA,
            "state": "queued",
            "dispatch_id": dispatch_id,
            "agent": "grok-code",
            "shape": "bash",
            "project_root": str(tmp_path),
            "process_cwd": str(tmp_path),
            "created_at": "2026-01-01T00:00:00+00:00",
            "updated_at": "2026-01-01T00:00:00+00:00",
            "queue_path": str(queue_path),
            "dispatch_argv": argv,
            "request": {
                "agent": "grok-code",
                "cwd": str(tmp_path),
                "os_sandbox": "read-only",
                "prompt_file": str(prompt),
                "tail": str(tmp_path / f"{dispatch_id}.tail"),
                "status_json": str(tmp_path / f"{dispatch_id}.status.json"),
            },
        },
    )
    L.write_record(
        {
            "schema": L.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "grok-code",
            "engine": "grok",
            "shape": "bash",
            "transport": "dispatch",
            "project_root": str(tmp_path),
            "state": "queued",
            "started_at": L.utc_now(),
            "dispatch_argv": argv,
        }
    )
    payload = D._drain_queue_once(
        argparse.Namespace(
            queue_dir=str(queue),
            capacity_wait_s=0.0,
            claim_stale_s=D.QUEUE_CLAIM_STALE_S,
            limit=0,
            remote_node=None,
        )
    )
    detail = next(
        row for row in payload["details"] if row.get("dispatch_id") == dispatch_id
    )
    assert detail["state"] != "queued", detail
    assert not str(detail.get("reason") or "").startswith(
        "launch_refused_pre_spawn:"
    ), detail
    assert payload["left_queued"] == 0, payload
    assert queue_path.exists() is False, "restore-to-queued returned"
    failed_records = list(queue.glob(f"{dispatch_id}.json.claimed-*.failed"))
    assert failed_records, (payload, list(queue.iterdir()))
    failed = json.loads(failed_records[0].read_text(encoding="utf-8"))
    assert failed["state"] == "failed", failed
    child_reason = str(failed.get("reason") or "")
    assert "--os-sandbox" in child_reason, failed
    assert "inert" in child_reason.lower() or "ignored" in child_reason.lower(), failed
    assert detail["reason"] == child_reason, (detail, failed)
    assert payload["failed"] >= 1, payload
    ledger = json.loads(L.record_path(dispatch_id).read_text(encoding="utf-8"))
    assert ledger.get("state") == "blocked_os_sandbox", ledger
    assert child_reason in str(ledger.get("reason") or ledger.get("error") or ""), ledger
    second = D._drain_queue_once(
        argparse.Namespace(
            queue_dir=str(queue),
            capacity_wait_s=0.0,
            claim_stale_s=D.QUEUE_CLAIM_STALE_S,
            limit=0,
            remote_node=None,
        )
    )
    assert second["launched"] == 0, second
    assert second["left_queued"] == 0, second
    assert not queue_path.exists()


def test_misplaced_subcommand_refuses_instead_of_exec_ing_it(capsys) -> None:
    """A subcommand after an option must refuse, not become a raw worker.

    main() routes subcommands on an exact argv[0] match. If one appears later,
    every route is missed and the launch parser's `worker` (nargs=REMAINDER)
    captures it, so the daemon execs a program with that name.

    Observed 2026-09-01: a controller ran
        goalflight_dispatch.py --controller-label X ... resume <id> --cwd ...
    and got "worker daemon spawn failed: FileNotFoundError: No such file or
    directory: 'resume'" -- a positional-order mistake surfaced as a filesystem
    error at the wrong layer, which read as "resume is broken". SKILL.md tells
    controllers to reach for `resume` FIRST on a dead worker, so this trap sits
    directly on the documented recovery path.
    """
    code = D.main(
        [
            "--controller-label",
            "probe",
            "resume",
            "some-dispatch-id",
            "--cwd",
            ".",
            "--prompt",
            "x",
        ]
    )
    err = capsys.readouterr().err
    assert code == 64, (code, err)
    assert "'resume' is a subcommand and must come FIRST" in err, err
    assert "FileNotFoundError" not in err, err


def test_subcommand_first_is_still_routed_not_refused(capsys) -> None:
    """The guard must not fire on the CORRECT ordering.

    Routing happens before the guard, so `resume` in position 0 reaches the
    resume parser -- which then refuses for its own reason (a missing required
    argument), never with the misplacement message.
    """
    with pytest.raises(SystemExit):
        D.main(["resume"])
    out = capsys.readouterr()
    assert "must come FIRST" not in (out.err + out.out), out


def _forbid_real_launch(monkeypatch: pytest.MonkeyPatch) -> dict[str, list]:
    """Seat/spawn backstop: never exec a real binary or acquire a live seat."""
    calls: dict[str, list] = {"bind": [], "spawn": []}

    def fake_bind(args):
        calls["bind"].append(getattr(args, "dispatch_id", None))
        raise D.DispatchUsageError("b361-test-must-not-bind-seat")

    def fake_spawn(argv, **kwargs):
        del kwargs
        calls["spawn"].append(list(argv))
        raise RuntimeError("b361-test-must-not-spawn")

    monkeypatch.setattr(D, "_bind_dispatch_worktree", fake_bind)
    monkeypatch.setattr(D, "_spawn_daemonized_process", fake_spawn)
    return calls


def _launch_artifacts() -> dict[str, list[Path]]:
    dispatch_dir = Path(os.environ["GOALFLIGHT_DISPATCH_DIR"])
    state_dir = Path(os.environ["GOALFLIGHT_STATE_DIR"])
    ids_dir = dispatch_dir / ".dispatch-ids"
    runs = state_dir / "runs.d"
    return {
        "id_reservations": sorted(ids_dir.glob("*.json")) if ids_dir.exists() else [],
        "status": sorted(dispatch_dir.glob("*.status.json")),
        "tails": sorted(dispatch_dir.glob("*.tail")),
        "ledger": sorted(runs.glob("*.json")) if runs.exists() else [],
    }


def _assert_unknown_word_refused(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    word: str,
) -> None:
    calls = _forbid_real_launch(monkeypatch)
    before = _launch_artifacts()
    code = D.main(argv)
    err = capsys.readouterr().err
    known = ", ".join(D._ROUTED_SUBCOMMANDS)
    assert code == 64, (code, err)
    assert f"{word!r} is not a subcommand (known: {known})" in err, err
    assert "put it after `--`" in err, err
    assert "must come FIRST" not in err, err
    assert calls["bind"] == [], calls
    assert calls["spawn"] == [], calls
    after = _launch_artifacts()
    assert after == before, (before, after)


def test_unknown_first_word_cancel_help_refuses_before_launch(
    capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unknown first word must not become a raw worker.

    OBSERVED: looking for a supported way to stop a dispatch, the controller ran
      python3 scripts/goalflight_dispatch.py cancel --help
    expecting help or an 'unknown subcommand' error. It LAUNCHED a real dispatch instead:
      worker-71923-1789132096  agent=worker  seat s-2  worker_pid 72325
    whose tail is the usage text of macOS /usr/bin/cancel (the print-job cancel utility: 'Cancel all jobs', 'Purge jobs').
    --help is not an option /usr/bin/cancel knows, so it printed usage and exited without acting; the dispatch is worker_dead,
    watcher exited, s-2 clean at dbf718b. HARMLESS THIS TIME BY LUCK: the same path would exec any program on PATH whose name
    a controller guesses as a verb, with whatever arguments follow.

    source: controller probe 2026-09-11, dispatch worker-71923-1789132096
    """
    _assert_unknown_word_refused(
        capsys, monkeypatch, ["cancel", "--help"], "cancel"
    )


def test_stray_positional_after_options_refuses_before_launch(
    capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`--agent codex cancel` is the same hole with the unknown word after options."""
    _assert_unknown_word_refused(
        capsys, monkeypatch, ["--agent", "codex", "cancel"], "cancel"
    )


def test_double_dash_raw_worker_help_still_reaches_launch(
    capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`-- <cmd> --help` is the documented escape hatch and must still launch.

    Capture argv at the pre-spawn launch validator. Never exec a real binary:
    the fake program is not on PATH, and seat/spawn seams raise if reached.
    """
    seen: dict[str, list[str]] = {}
    calls = _forbid_real_launch(monkeypatch)
    monkeypatch.setattr(D, "_prepare_attempt_controller_registration", lambda *_args: None)

    def fake_validate(args, raw_argv: list[str]) -> None:
        del args
        seen["raw"] = list(raw_argv)
        raise D.DispatchUsageError("b361-captured-raw-worker")

    monkeypatch.setattr(D, "_validate_before_side_effects", fake_validate)
    code = D.main(["--", "gf-b361-never-exec", "--help"])
    err = capsys.readouterr().err
    assert seen.get("raw") == ["gf-b361-never-exec", "--help"], (seen, err)
    assert code == 64, (code, err)
    assert "b361-captured-raw-worker" in err, err
    assert "is not a subcommand" not in err, err
    assert calls["bind"] == [], calls
    assert calls["spawn"] == [], calls


@pytest.mark.parametrize("name", D._ROUTED_SUBCOMMANDS)
def test_every_routed_subcommand_help_still_routes(
    name: str, capsys, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`<subcommand> --help` must route, not launch, and not hit the unknown-word guard."""
    calls = _forbid_real_launch(monkeypatch)
    with pytest.raises(SystemExit) as exc_info:
        D.main([name, "--help"])
    out = capsys.readouterr()
    text = out.err + out.out
    assert exc_info.value.code == 0, (name, exc_info.value.code, text)
    assert "is not a subcommand" not in text, text
    assert "must come FIRST" not in text, text
    assert "usage" in text.lower(), text
    assert calls["bind"] == [], calls
    assert calls["spawn"] == [], calls
