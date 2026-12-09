#!/usr/bin/env python3
"""Focused tests for file-backed review-job liveness monitoring."""

from __future__ import annotations

import contextlib
import io

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("review job tests use POSIX process groups and ps")

import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import goalflight_review_job
import goalflight_rate_pressure
import goalflight_capacity
import goalflight_journal
import goalflight_task


def isolate_state_env(env: dict[str, str], state_dir: Path) -> dict[str, str]:
    env["GOALFLIGHT_STATE_DIR"] = str(state_dir)
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(state_dir.parent / "task-store")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(state_dir.parent / "journal")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(state_dir.parent / "messages")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(state_dir.parent / "pidfiles")
    env["GOALFLIGHT_CAPACITY_CONF"] = "/dev/null"
    return env


def run(
    args: list[str],
    *,
    state_dir: Path,
    env: dict[str, str] | None = None,
    check: bool = True,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    isolate_state_env(merged_env, state_dir)
    if env:
        merged_env.update(env)
    proc = subprocess.run(
        args,
        cwd=ROOT,
        env=merged_env,
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise AssertionError(f"{args} exited {proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}")
    return proc


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def skipif(condition: bool, reason: str):
    def _decorator(func):
        def _wrapped(*args, **kwargs):
            if condition:
                print(f"SKIP: {func.__name__}: {reason}")
                return None
            return func(*args, **kwargs)
        return _wrapped
    return _decorator


def ps_pgid_unavailable_reason() -> str | None:
    if os.name == "nt":
        return "POSIX process-group kill test"
    try:
        result = subprocess.run(
            ["ps", "-A", "-o", "pgid="],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=2.0,
            check=False,
        )
    except PermissionError:
        return "sandbox denies exec of ps"
    except FileNotFoundError:
        return "ps is not installed on this host"
    except subprocess.TimeoutExpired as exc:
        raise AssertionError("ps process-table capability probe timed out") from exc
    except OSError as exc:
        raise AssertionError(f"ps process-table capability probe failed: {exc}") from exc
    if result.returncode == 0 and any(
        line.strip() == str(os.getpgid(os.getpid()))
        for line in result.stdout.splitlines()
    ):
        return None
    if result.returncode == 0:
        raise AssertionError(
            "ps process-table probe omitted the current process group: "
            f"stdout={result.stdout!r}, stderr={result.stderr!r}"
        )
    output = f"{result.stdout or ''}\n{result.stderr or ''}".lower()
    if "operation not permitted" in output or "permission denied" in output:
        return "sandbox denies ps process-table access"
    raise AssertionError(
        "ps process-table capability probe failed without a sandbox refusal: "
        f"exit={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
    )


PS_PGID_UNAVAILABLE_REASON = ps_pgid_unavailable_reason()


def test_ps_probe_skips_permission_refusal_and_fails_on_other_errors() -> None:
    current_pgid = str(os.getpgid(os.getpid()))
    with patch.object(os, "name", "posix"):
        with patch.object(
            subprocess,
            "run",
            return_value=subprocess.CompletedProcess(["ps"], 0, f"{current_pgid}\n", ""),
        ):
            assert ps_pgid_unavailable_reason() is None
        with patch.object(subprocess, "run", side_effect=PermissionError("denied")):
            assert ps_pgid_unavailable_reason() == "sandbox denies exec of ps"
        with patch.object(
            subprocess,
            "run",
            return_value=subprocess.CompletedProcess(["ps"], 1, "", "invalid ps option"),
        ):
            try:
                ps_pgid_unavailable_reason()
            except AssertionError as exc:
                assert "without a sandbox refusal" in str(exc)
            else:
                raise AssertionError("an unexpected ps failure was treated as unavailable")


def pgroup_has_processes(pgid: int) -> bool:
    output = subprocess.check_output(["ps", "-A", "-o", "pgid="], text=True, encoding="utf-8", errors="replace")
    return any(line.strip() == str(pgid) for line in output.splitlines())


def process_exists(pid: int) -> bool:
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "pid="],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        check=False,
    )
    return bool(result.stdout.strip())


def write_fake_codex(path: Path) -> None:
    path.write_text(
        textwrap.dedent(
            r'''
            #!/usr/bin/env python3
            import json
            import os
            from pathlib import Path
            import signal
            import subprocess
            import sys
            import time

            def final_path() -> Path:
                args = sys.argv[1:]
                if "-o" not in args:
                    raise SystemExit("missing -o")
                return Path(args[args.index("-o") + 1])

            def emit(obj: dict) -> None:
                print(json.dumps(obj), flush=True)

            mode = os.environ.get("FAKE_REVIEW_MODE", "active")
            final = final_path()
            final.parent.mkdir(parents=True, exist_ok=True)
            _ = sys.stdin.read()

            if mode == "active":
                for idx in range(7):
                    emit({"type": "tick", "idx": idx})
                    time.sleep(0.25)
                final.write_text("complete\n")
                time.sleep(0.2)
                raise SystemExit(0)

            if mode == "final_early":
                emit({"type": "start"})
                final.write_text("ready before process exit\n")
                time.sleep(1.4)
                emit({"type": "done"})
                raise SystemExit(0)

            if mode == "quiet_then_complete":
                time.sleep(0.8)
                final.write_text("complete\n")
                raise SystemExit(0)

            if mode == "partial_malformed":
                sys.stdout.write('{"type": "partial"')
                sys.stdout.flush()
                time.sleep(0.2)
                sys.stdout.write("}\n")
                sys.stdout.write("not-json\n")
                sys.stdout.write(json.dumps({"msg": {"type": "done"}}) + "\n")
                sys.stdout.flush()
                final.write_text("complete\n")
                raise SystemExit(0)

            if mode == "stderr_rate_limit_fail":
                sys.stderr.write("provider blocked: Check your settings to continue\\n")
                sys.stderr.flush()
                raise SystemExit(1)

            if mode == "stdout_usage_limit_fail":
                sys.stdout.write("ERROR: You've hit your usage limit. Please try again at Jun 21st\\n")
                sys.stdout.flush()
                raise SystemExit(1)

            if mode == "complete_with_stderr":
                sys.stderr.write("warning: harmless stderr on successful review\\n")
                sys.stderr.flush()
                final.write_text("complete\\n")
                raise SystemExit(0)

            if mode == "stall_with_child":
                child_pid_file = Path(os.environ["FAKE_CHILD_PID_FILE"])
                child_term_file = Path(os.environ["FAKE_CHILD_TERM_FILE"])
                child_code = (
                    "import os\n"
                    "from pathlib import Path\n"
                    "import signal\n"
                    "import sys\n"
                    "import time\n"
                    "pid_file = Path(sys.argv[1])\n"
                    "term_file = Path(sys.argv[2])\n"
                    "pid_file.write_text(str(os.getpid()))\n"
                    "def handle(sig, frame):\n"
                    "    term_file.write_text('term')\n"
                    "    raise SystemExit(0)\n"
                    "signal.signal(signal.SIGTERM, handle)\n"
                    "while True:\n"
                    "    time.sleep(1)\n"
                )
                subprocess.Popen([sys.executable, "-c", child_code, str(child_pid_file), str(child_term_file)])
                emit({"type": "start"})
                while True:
                    time.sleep(1)

            if mode == "leak_child":
                child_pid_file = Path(os.environ["FAKE_CHILD_PID_FILE"])
                child_term_file = Path(os.environ["FAKE_CHILD_TERM_FILE"])
                child_code = (
                    "import os\n"
                    "from pathlib import Path\n"
                    "import signal\n"
                    "import sys\n"
                    "import time\n"
                    "pid_file = Path(sys.argv[1])\n"
                    "term_file = Path(sys.argv[2])\n"
                    "pid_file.write_text(str(os.getpid()))\n"
                    "def handle(sig, frame):\n"
                    "    term_file.write_text('term')\n"
                    "    raise SystemExit(0)\n"
                    "signal.signal(signal.SIGTERM, handle)\n"
                    "while True:\n"
                    "    time.sleep(1)\n"
                )
                subprocess.Popen([sys.executable, "-c", child_code, str(child_pid_file), str(child_term_file)])
                deadline = time.time() + 5
                while not child_pid_file.exists() and time.time() < deadline:
                    time.sleep(0.01)
                emit({"type": "parent-done"})
                final.write_text("parent exited but child stayed alive\n")
                raise SystemExit(0)

            raise SystemExit(f"unknown mode: {mode}")
            '''
        ).lstrip()
    )
    path.chmod(0o755)


def review_command(tmp: Path, fake_codex: Path, name: str, *, timeout_s: float = 1, max_quiet_s: float = 5) -> list[str]:
    prompt = tmp / f"{name}.prompt.md"
    prompt.write_text("review without editing\n")
    out_dir = tmp / "out"
    out_dir.mkdir(exist_ok=True)
    return [
        sys.executable,
        "scripts/goalflight_review_job.py",
        "--agent",
        "codex",
        "--name",
        name,
        "--repo",
        str(ROOT),
        "--prompt",
        str(prompt),
        "--output-dir",
        str(out_dir),
        "--codex-bin",
        str(fake_codex),
        "--timeout-s",
        str(timeout_s),
        "--max-quiet-s",
        str(max_quiet_s),
        "--heartbeat-interval",
        "0.1",
        "--json",
    ]


def capacity_test_env(state_dir: Path, **extra: str) -> dict[str, str]:
    env = os.environ.copy()
    isolate_state_env(env, state_dir)
    env["GOALFLIGHT_CAPACITY_MAX_TOTAL"] = "1"
    env.update(extra)
    return env


def hold_capacity(state_dir: Path, *, agent: str = "codex", dispatch_id: str = "held-review-capacity") -> str:
    # Keep acquire/release in the holder process so its recorded identity
    # proves ownership, just as the review-job finalizer does.
    output = io.StringIO()
    with patch.dict(os.environ, capacity_test_env(state_dir)), contextlib.redirect_stdout(output):
        code = goalflight_capacity.main([
            "acquire",
            "--agent",
            agent,
            "--dispatch-id",
            dispatch_id,
            "--project-root",
            str(ROOT),
            "--ttl-s",
            "60",
        ])
    assert code == 0
    return json.loads(output.getvalue())["lease"]["lease_id"]


def release_capacity(state_dir: Path, lease_id: str) -> None:
    with patch.dict(os.environ, capacity_test_env(state_dir)), contextlib.redirect_stdout(io.StringIO()):
        assert goalflight_capacity.main(["release", "--lease-id", lease_id]) == 0


def test_model_policy_refusal_precedes_review_job_side_effects() -> None:
    with tempfile.TemporaryDirectory(prefix="review-model-policy-") as raw:
        tmp = Path(raw)
        state = tmp / "state"
        config = tmp / "capacity.json"
        config.write_text(
            json.dumps(
                {
                    "refused_models": {"gpt-5.6-luna": "gpt-6-luna"},
                    "agent_model_allow": {
                        "cursor": ["grok-*", "cursor-grok-*", "kimi-k3-*"],
                    },
                }
            ),
            encoding="utf-8",
        )
        prompt = tmp / "policy-review.md"
        prompt.write_text("review without editing\n", encoding="utf-8")
        fake_claude = tmp / "claude"
        claude_marker = tmp / "claude-spawned"
        fake_claude.write_text(
            "#!/usr/bin/env python3\n"
            "from pathlib import Path\n"
            f"Path({str(claude_marker)!r}).write_text('spawned')\n",
            encoding="utf-8",
        )
        fake_claude.chmod(0o755)
        fake_cursor = tmp / "cursor-agent"
        cursor_marker = tmp / "cursor-spawned"
        fake_cursor.write_text(
            "#!/usr/bin/env python3\n"
            "from pathlib import Path\n"
            f"Path({str(cursor_marker)!r}).write_text('spawned')\n",
            encoding="utf-8",
        )
        fake_cursor.chmod(0o755)

        common = [
            sys.executable,
            "scripts/goalflight_review_job.py",
            "--repo",
            str(ROOT),
            "--prompt",
            str(prompt),
            "--timeout-s",
            "2",
            "--max-quiet-s",
            "2",
        ]
        isolated = {
            "GOALFLIGHT_CAPACITY_CONF": str(config),
            "GOALFLIGHT_CAPACITY_WAIT_S": "0",
        }
        claude_out = tmp / "claude-out"
        claude_result = run(
            [
                *common,
                "--agent",
                "claude",
                "--model",
                "gpt-5.6-luna",
                "--claude-bin",
                str(fake_claude),
                "--name",
                "refused-claude",
                "--output-dir",
                str(claude_out),
            ],
            state_dir=state,
            env=isolated,
            check=False,
            timeout=10,
        )
        assert claude_result.returncode == 64, (
            claude_result.returncode,
            claude_result.stdout,
            claude_result.stderr,
        )
        assert "refused by operator policy" in claude_result.stderr
        assert not claude_out.exists()
        assert not claude_marker.exists()
        assert not (tmp / "journal").exists()

        cursor_out = tmp / "cursor-out"
        cursor_result = run(
            [
                *common,
                "--agent",
                "custom",
                "--name",
                "refused-custom-cursor",
                "--output-dir",
                str(cursor_out),
                "--command",
                str(fake_cursor),
                "-p",
                "--model",
                "composer-1",
            ],
            state_dir=state,
            env=isolated,
            check=False,
            timeout=10,
        )
        assert cursor_result.returncode == 64, (
            cursor_result.returncode,
            cursor_result.stdout,
            cursor_result.stderr,
        )
        assert "allowed patterns" in cursor_result.stderr
        assert not cursor_out.exists()
        assert not cursor_marker.exists()
        assert not (state / "capacity.json").exists()


def test_review_finalizer_only_surrenders_finished_worker() -> None:
    monitor = goalflight_review_job._monitor_process
    for worker_alive, group_drained, expected_releases in (
        (True, False, 0), (False, False, 0), (False, True, 1),
    ):
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            fake = tmp / "fake-codex"
            write_fake_codex(fake)
            command = review_command(tmp, fake, "release-owner", timeout_s=5)

            def measured_cleanup(**kwargs):
                payload = monitor(**kwargs)
                payload.update(worker_alive=worker_alive, process_group_drained=group_drained)
                return payload

            with (
                patch.dict(os.environ, capacity_test_env(
                    tmp / "state", FAKE_REVIEW_MODE="complete_with_stderr",
                )),
                patch.object(goalflight_review_job, "_monitor_process", side_effect=measured_cleanup),
                patch.object(goalflight_capacity, "cmd_release", wraps=goalflight_capacity.cmd_release) as release,
                contextlib.redirect_stdout(io.StringIO()),
            ):
                assert goalflight_review_job.main(command[2:]) == 0
                assert release.call_count == expected_releases


def wait_for_status(path: Path, state: str, *, timeout_s: float = 5.0) -> dict:
    deadline = time.time() + timeout_s
    last: dict | None = None
    while time.time() < deadline:
        if path.exists():
            try:
                last = json.loads(path.read_text())
            except (json.JSONDecodeError, OSError):
                pass
            else:
                if last.get("state") == state:
                    return last
        time.sleep(0.05)
    raise AssertionError(f"status {path} did not reach {state}; last={last}")


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_review_job_capacity_wait_queues_until_slot_frees() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        lease_id = hold_capacity(state_dir)
        cmd = review_command(tmp, fake, "queued-capacity", timeout_s=5, max_quiet_s=5)
        env = capacity_test_env(
            state_dir,
            GOALFLIGHT_CAPACITY_WAIT_S="6",
            FAKE_REVIEW_MODE="complete_with_stderr",
        )
        proc = subprocess.Popen(
            cmd,
            cwd=ROOT,
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            status_path = tmp / "out" / "queued-capacity.status.json"
            waiting = wait_for_status(status_path, "waiting_capacity", timeout_s=5.0)
            assert_true("review waiting status records queue reason", waiting["reason"]["decision"] == "wait")
            release_capacity(state_dir, lease_id)
            stdout, stderr = proc.communicate(timeout=12)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5)
        status = json.loads((tmp / "out" / "queued-capacity.status.json").read_text())
        assert_true(f"queued review completed: stdout={stdout} stderr={stderr}", proc.returncode == 0)
        assert_true("queued review final complete", status["state"] == "complete")
        assert_true("review emitted capacity wait progress", "CAPACITY-WAIT " in stderr)


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_review_job_capacity_wait_deadline_blocks() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        lease_id = hold_capacity(state_dir)
        try:
            proc = run(
                review_command(tmp, fake, "deadline-capacity", timeout_s=5, max_quiet_s=5),
                state_dir=state_dir,
                env={
                    "GOALFLIGHT_CAPACITY_MAX_TOTAL": "1",
                    "GOALFLIGHT_CAPACITY_WAIT_S": "0.2",
                    "FAKE_REVIEW_MODE": "complete_with_stderr",
                },
                check=False,
                timeout=6,
            )
        finally:
            release_capacity(state_dir, lease_id)
        status = json.loads((tmp / "out" / "deadline-capacity.status.json").read_text())
        assert_true(
            "deadline review blocks",
            proc.returncode == 2
            and status["state"] == "terminal_pending"
            and status["terminal_pending_state"] == "blocked_capacity",
        )
        assert_true("deadline review enriches post-wait reason", status["reason"]["decision"] == "wait" and status["reason"]["attempts"] >= 2)
        assert_true("deadline review records waited_s", status["reason"]["waited_s"] >= 0.0)


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_review_job_capacity_wait_zero_single_shot() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        lease_id = hold_capacity(state_dir)
        try:
            proc = run(
                review_command(tmp, fake, "zero-capacity", timeout_s=5, max_quiet_s=5),
                state_dir=state_dir,
                env={
                    "GOALFLIGHT_CAPACITY_MAX_TOTAL": "1",
                    "GOALFLIGHT_CAPACITY_WAIT_S": "0",
                    "FAKE_REVIEW_MODE": "complete_with_stderr",
                },
                check=False,
                timeout=6,
            )
        finally:
            release_capacity(state_dir, lease_id)
        status = json.loads((tmp / "out" / "zero-capacity.status.json").read_text())
        assert_true(
            "zero wait review blocks immediately",
            proc.returncode == 2
            and status["state"] == "terminal_pending"
            and status["terminal_pending_state"] == "blocked_capacity",
        )
        assert_true("zero wait preserves single-shot reason payload", "attempts" not in status["reason"] and "waited_s" not in status["reason"])


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_review_job_capacity_wait_sigterm_terminalizes() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        lease_id = hold_capacity(state_dir)
        cmd = review_command(tmp, fake, "sigterm-capacity", timeout_s=5, max_quiet_s=5)
        env = capacity_test_env(
            state_dir,
            GOALFLIGHT_CAPACITY_WAIT_S="6",
            FAKE_REVIEW_MODE="complete_with_stderr",
        )
        proc = subprocess.Popen(
            cmd,
            cwd=ROOT,
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            status_path = tmp / "out" / "sigterm-capacity.status.json"
            wait_for_status(status_path, "waiting_capacity", timeout_s=5.0)
            proc.send_signal(signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=5)
            release_capacity(state_dir, lease_id)
        status = json.loads((tmp / "out" / "sigterm-capacity.status.json").read_text())
        assert_true(f"sigterm review exited 143: stdout={stdout} stderr={stderr}", proc.returncode == 143)
        assert_true(
            "sigterm review terminalized capacity block",
            status["state"] == "terminal_pending"
            and status["terminal_pending_state"] == "blocked_capacity",
        )
        assert_true("sigterm reason is interrupted", status["reason"]["reason"] == "wait_interrupted")
        assert_true("sigterm reason records attempts", status["reason"]["attempts"] == 1)
        assert_true("sigterm reason records prompt wait", status["reason"]["waited_s"] < 6.0)


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_active_worker_can_complete_after_soft_timeout() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        started = time.time()
        proc = run(
            review_command(tmp, fake, "active-past-timeout", timeout_s=1, max_quiet_s=5),
            state_dir=state_dir,
            env={"FAKE_REVIEW_MODE": "active"},
        )
        duration = time.time() - started
        status = json.loads((tmp / "out" / "active-past-timeout.status.json").read_text())
        assert_true("active review exits complete", proc.returncode == 0 and status["state"] == "complete")
        assert_true("review ran beyond soft timeout", duration >= 1.0 and status["soft_timeout_elapsed"] is True)
        assert_true("events tracked", status["events_seen"] >= 7 and status["last_event_kind"] == "tick")
        assert_true("final tracked", status["final_detected"] is True and status["final_bytes"] > 0)


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_final_file_detected_before_process_exit() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        env = os.environ.copy()
        isolate_state_env(env, state_dir)
        env["FAKE_REVIEW_MODE"] = "final_early"
        proc = subprocess.Popen(
            review_command(tmp, fake, "final-early", timeout_s=3, max_quiet_s=5),
            cwd=ROOT,
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        status_path = tmp / "out" / "final-early.status.json"
        saw_final_running = False
        deadline = time.time() + 8
        while time.time() < deadline and proc.poll() is None:
            if status_path.exists():
                status = json.loads(status_path.read_text())
                if status.get("state") == "final_detected" and status.get("final_bytes", 0) > 0:
                    saw_final_running = True
                    break
            time.sleep(0.05)
        stdout, stderr = proc.communicate(timeout=5)
        assert_true(f"runner output clean: stdout={stdout} stderr={stderr}", proc.returncode == 0)
        final_status = json.loads(status_path.read_text())
        assert_true("final detected while worker still running", saw_final_running)
        assert_true("terminal complete after process exit", final_status["state"] == "complete")


@skipif(os.name == "nt", reason="POSIX process-group kill test")
def test_no_progress_timeout_kills_process_group() -> None:
    # PAST-GRACE regime of the CPU-None grace-then-reap design: CPU is unavailable
    # AND the worker stalls forever, so once quiet exceeds the extended grace it IS
    # reaped (no_progress_timeout). Complement of the within-grace test below; the
    # two are NOT contradictory — they cover opposite sides of the grace boundary.
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        child_pid_file = tmp / "child.pid"
        child_term_file = tmp / "child.term"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "stall", timeout_s=1, max_quiet_s=0.5),
            state_dir=state_dir,
            env={
                "FAKE_REVIEW_MODE": "stall_with_child",
                "FAKE_CHILD_PID_FILE": str(child_pid_file),
                "FAKE_CHILD_TERM_FILE": str(child_term_file),
                "GOALFLIGHT_TEST_MODE": "1",
                "GOALFLIGHT_TEST_PGROUP_CPU_PCT": "unavailable",
            },
            check=False,
        )
        status = json.loads((tmp / "out" / "stall.status.json").read_text())
        assert_true("stall exits nonzero", proc.returncode != 0)
        assert_true("stall classified inconclusive timeout", status["state"] == "inconclusive_timeout")
        assert_true("stall reason recorded", status["timeout_reason"] == "no_progress_timeout")
        assert_true("child process group received terminate", child_term_file.exists())


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_cpu_sample_unavailable_does_not_timeout_live_worker() -> None:
    # WITHIN-GRACE regime of the CPU-None grace-then-reap design: CPU is unavailable
    # but the worker is only briefly quiet then completes, so it stays inside the
    # extended grace window and is NOT killed. Complement of the past-grace stall
    # reap above. (This test asserts within-grace protection, not blanket immunity.)
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "cpu-unknown", timeout_s=2, max_quiet_s=0.2),
            state_dir=state_dir,
            env={
                "FAKE_REVIEW_MODE": "quiet_then_complete",
                "GOALFLIGHT_TEST_MODE": "1",
                "GOALFLIGHT_TEST_PGROUP_CPU_PCT": "unavailable",
            },
        )
        status = json.loads((tmp / "out" / "cpu-unknown.status.json").read_text())
        assert_true("cpu-unknown review succeeds", proc.returncode == 0 and status["state"] == "complete")
        assert_true("cpu sample unavailable recorded", status.get("cpu_sample_unavailable_seen") is True)
        assert_true("unknown cpu did not no-progress timeout", status.get("timeout_reason") is None)


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_jsonl_partial_and_malformed_lines_are_tolerated() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "partial", timeout_s=2, max_quiet_s=5),
            state_dir=state_dir,
            env={"FAKE_REVIEW_MODE": "partial_malformed"},
        )
        status = json.loads((tmp / "out" / "partial.status.json").read_text())
        assert_true("partial review complete", proc.returncode == 0 and status["state"] == "complete")
        assert_true("valid events counted after partial line", status["events_seen"] >= 2)
        assert_true("malformed line recorded", status["stdout_json_parse_errors"] == 1)
        assert_true("nested event kind detected", status["last_event_kind"] == "msg.done")


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_prompt_write_cannot_block_monitor_before_timeout() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        out_dir = tmp / "out"
        out_dir.mkdir()
        prompt = tmp / "large.prompt.md"
        prompt.write_text("x" * (2 * 1024 * 1024))
        proc = run(
            [
                sys.executable,
                "scripts/goalflight_review_job.py",
                "--agent",
                "custom",
                "--name",
                "stdin-block",
                "--repo",
                str(ROOT),
                "--prompt",
                str(prompt),
                "--output-dir",
                str(out_dir),
                "--timeout-s",
                "1",
                "--max-quiet-s",
                "0.5",
                "--heartbeat-interval",
                "0.1",
                "--json",
                "--command",
                sys.executable,
                "-c",
                "import time; time.sleep(60)",
            ],
            state_dir=state_dir,
            check=False,
            timeout=8,
        )
        status = json.loads((out_dir / "stdin-block.status.json").read_text())
        assert_true("stdin-block exits nonzero", proc.returncode != 0)
        assert_true("stdin-block classified timeout", status["state"] == "inconclusive_timeout")
        assert_true("stdin-block reason recorded", status["timeout_reason"] == "no_progress_timeout")


@skipif(
    PS_PGID_UNAVAILABLE_REASON is not None,
    reason=PS_PGID_UNAVAILABLE_REASON or "POSIX process-group kill test requires ps pgid listing",
)
def test_parent_exit_with_live_child_refuses_unknown_leader_identity() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        child_pid_file = tmp / "child.pid"
        child_term_file = tmp / "child.term"
        write_fake_codex(fake)
        try:
            proc = run(
                review_command(tmp, fake, "leak-child", timeout_s=2, max_quiet_s=5),
                state_dir=state_dir,
                env={
                    "FAKE_REVIEW_MODE": "leak_child",
                    "FAKE_CHILD_PID_FILE": str(child_pid_file),
                    "FAKE_CHILD_TERM_FILE": str(child_term_file),
                },
                check=False,
            )
            status = json.loads((tmp / "out" / "leak-child.status.json").read_text())
            assert_true("leak-child exits nonzero", proc.returncode != 0)
            assert_true("leak-child classified inconclusive", status["state"] == "inconclusive_timeout")
            assert_true("leak-child reason recorded", status["timeout_reason"] == "process_group_alive_after_parent_exit")
            assert_true("unknown leader identity refuses teardown", status["process_group_drained"] is False)
            assert_true("leaked child is not signalled without identity", not child_term_file.exists())
            assert_true("leaked child pid was recorded", child_pid_file.exists())
            assert_true("leaked child remains as evidence", process_exists(int(child_pid_file.read_text())))
        finally:
            if child_pid_file.exists():
                with contextlib.suppress(OSError):
                    os.kill(int(child_pid_file.read_text()), signal.SIGKILL)


@skipif(os.name == "nt", reason="POSIX process-group identity test")
def test_process_group_reap_refuses_reused_leader_identity() -> None:
    class FakeProcess:
        pid = 101

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

    signals: list[tuple[int, int]] = []
    with patch.object(goalflight_review_job.goalflight_compat, "is_windows", return_value=False), \
        patch.object(goalflight_review_job.os, "killpg", side_effect=lambda pgid, sig: signals.append((pgid, sig))):
        drained = goalflight_review_job._terminate_process_group(
            FakeProcess(),
            101,
            grace_s=0,
            expected_identity={"pid": 101, "start_token": "old"},
            identity_probe=lambda _pid: {"pid": 101, "start_token": "new"},
        )
    assert_true("reused leader group is not drained", drained is False)
    assert_true("reused leader group is never signalled", signals == [])


@skipif(os.name == "nt", reason="POSIX process-group ps probe test")
def test_process_group_reap_uses_one_final_ps_confirmation() -> None:
    class FakeProcess:
        pid = 101

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

    ps_confirmation = lambda _pgid: True
    with patch.object(goalflight_review_job.goalflight_compat, "is_windows", return_value=False), \
        patch.object(goalflight_review_job.os, "killpg"), \
        patch.object(goalflight_review_job, "_pgroup_liveness", side_effect=[True]), \
        patch.object(goalflight_review_job, "_pgroup_has_live_processes", side_effect=ps_confirmation) as ps_probe, \
        patch.object(goalflight_review_job.time, "time", side_effect=[0.0, 1.0]), \
        patch.object(goalflight_review_job.time, "sleep"):
        goalflight_review_job._terminate_process_group(
            FakeProcess(),
            101,
            grace_s=0,
            expected_identity={"pid": 101, "start_token": "same"},
            identity_probe=lambda _pid: {"pid": 101, "start_token": "same"},
        )
    assert_true("review teardown uses one final process-table probe", ps_probe.call_count == 1)


def test_auth_classifier_ignores_negative_probe_metadata() -> None:
    state = goalflight_review_job.classify("error: server failed needs_auth=false", "", 1, False, None)
    assert_true("negative auth metadata is not auth block", state == "failed")
    state = goalflight_review_job.classify("authentication failed: please log in", "", 1, False, None)
    assert_true("explicit auth failure still blocked", state == "blocked_auth")
    state = goalflight_review_job.classify("", "ERROR: You've hit your usage limit", 1, False, None)
    assert_true("shared rate-limit pattern blocks session", state == "blocked_session_limit")


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_failed_stderr_excerpt_reaches_pressure_scanner() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "stderr-rate-limit", timeout_s=2, max_quiet_s=5),
            state_dir=state_dir,
            env={"FAKE_REVIEW_MODE": "stderr_rate_limit_fail"},
            check=False,
        )
        status = json.loads((tmp / "out" / "stderr-rate-limit.status.json").read_text())
        record = json.loads((state_dir / "runs.d" / f"{status['dispatch_id']}.json").read_text())
        scanned = json.dumps(record.get("error")) + json.dumps(status.get("error"))
        assert_true("stderr failure exits nonzero", proc.returncode != 0 and status["state"] == "blocked_session_limit")
        assert_true("ledger records blocked_session_limit", record["state"] == "blocked_session_limit")
        assert_true("status error carries bounded stderr", "Check your settings to continue" in scanned)
        assert_true("rate-limit error carries signature", status["error"]["rate_limit_signature"] == "check your settings to continue")
        assert_true(
            "stderr-only provider block reaches scanner",
            goalflight_rate_pressure.detect_pressure_scope(record, status)
            == goalflight_rate_pressure.ACCOUNT_RATE_LIMIT_SCOPE,
        )


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_failed_stdout_rate_limit_is_classified_and_recorded() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "stdout-rate-limit", timeout_s=2, max_quiet_s=5),
            state_dir=state_dir,
            env={"FAKE_REVIEW_MODE": "stdout_usage_limit_fail"},
            check=False,
        )
        status = json.loads((tmp / "out" / "stdout-rate-limit.status.json").read_text())
        record = json.loads((state_dir / "runs.d" / f"{status['dispatch_id']}.json").read_text())
        scanned = json.dumps(record.get("error")) + json.dumps(status.get("error"))
        assert_true("stdout limit exits nonzero", proc.returncode != 0 and status["state"] == "blocked_session_limit")
        assert_true("stdout limit reaches ledger error", "usage limit" in scanned.lower())
        assert_true("stdout limit signature recorded", status["error"]["rate_limit_signature"] == "usage limit")
        assert_true(
            "stdout provider block reaches scanner",
            goalflight_rate_pressure.detect_pressure_scope(record, status)
            == goalflight_rate_pressure.ACCOUNT_RATE_LIMIT_SCOPE,
        )


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_complete_review_does_not_copy_stderr_to_error_fields() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        fake = tmp / "fake-codex"
        write_fake_codex(fake)
        proc = run(
            review_command(tmp, fake, "complete-stderr", timeout_s=2, max_quiet_s=5),
            state_dir=state_dir,
            env={"FAKE_REVIEW_MODE": "complete_with_stderr"},
        )
        status = json.loads((tmp / "out" / "complete-stderr.status.json").read_text())
        record = json.loads((state_dir / "runs.d" / f"{status['dispatch_id']}.json").read_text())
        assert_true("complete stderr review succeeds", proc.returncode == 0 and status["state"] == "complete")
        assert_true("complete status has no error", "error" not in status)
        assert_true("complete ledger has no error", "error" not in record)
        assert_true("complete ledger has no stderr excerpt", "stderr_excerpt" not in json.dumps(record))


@skipif(os.name == "nt", reason="native Windows review-job dispatch is refused in Phase 1")
def test_missing_prompt_after_capacity_records_discoverable_outcome() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        state_dir = tmp / "state"
        repo = tmp / "sandbox"
        repo.mkdir()
        canonical_repo = goalflight_task.resolve_project_root_for_read(str(repo))
        assert_true("review repo root resolves", canonical_repo is not None)
        out_dir = tmp / "out"
        out_dir.mkdir()
        missing_prompt = tmp / "missing.prompt.md"
        proc = run(
            [
                sys.executable,
                "scripts/goalflight_review_job.py",
                "--agent",
                "custom",
                "--name",
                "missing-prompt-outbox",
                "--repo",
                str(repo),
                "--prompt",
                str(missing_prompt),
                "--output-dir",
                str(out_dir),
                "--json",
                "--command",
                sys.executable,
                "-c",
                "pass",
            ],
            state_dir=state_dir,
            check=False,
            timeout=20,
        )
        assert_true("missing prompt exits nonzero", proc.returncode != 0)
        status = json.loads(
            (out_dir / "missing-prompt-outbox.status.json").read_text(encoding="utf-8")
        )
        assert_true(
            "missing prompt remains failed",
            status["state"] == "terminal_pending"
            and status["terminal_pending_state"] == "failed",
        )
        journals = list((tmp / "journal").rglob("state-journal.sqlite3"))
        assert_true("one review journal", len(journals) == 1)
        with sqlite3.connect(journals[0]) as connection:
            rows = connection.execute(
                """SELECT a.lifecycle_state, o.event_type, o.event_uuid
                   FROM dispatch_attempts AS a
                   JOIN terminal_outbox AS o USING (attempt_id)
                   WHERE a.dispatch_id = ?""",
                (status["dispatch_id"],),
            ).fetchall()
        assert_true(
            "unowned review prelaunch failure does not mint an attempt",
            rows == [],
        )
        with sqlite3.connect(journals[0]) as connection:
            attention = connection.execute(
                """SELECT payload_json FROM system_attention_items
                   WHERE project_root = ? AND item_type = ?""",
                (str(canonical_repo), "terminal_owner_unavailable"),
            ).fetchall()
        attention_payloads = [json.loads(str(row[0])) for row in attention]
        assert_true(
            "review prelaunch failure is discoverable",
            len(attention_payloads) == 1
            and attention_payloads[0].get("dispatch_id") == status["dispatch_id"]
            and attention_payloads[0].get("state") == "failed"
            and attention_payloads[0].get("terminal_state") == "error"
            and attention_payloads[0].get("source") == "review_job",
        )


def test_early_terminal_routes_to_active_controller_owner() -> None:
    with tempfile.TemporaryDirectory(prefix="review-owner-route-") as raw:
        tmp = Path(raw)
        project = tmp / "project"
        project.mkdir()
        env = capacity_test_env(tmp / "state")
        env["GOALFLIGHT_CONTROLLER_LABEL"] = "controller-a"
        with patch.dict(os.environ, env, clear=False):
            authority = goalflight_journal.open_or_create_journal(project)
            owners = {}
            for label in ("controller-a", "controller-b"):
                claim = authority.claim_or_renew_lease(
                    label, principal={"principal_id": label}
                )
                assert claim.committed and claim.value is not None
                owners[label] = claim.value
            owner = owners["controller-a"]
            assert owner is not None
            os.environ["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owner.nonce
            dispatch_id = "review-early-terminal-owner-route"
            goalflight_review_job._commit_early_terminal(
                {"dispatch_id": dispatch_id, "state": "failed", "error": "early failure"},
                project_root=str(project),
            )
            authority.project_terminal_outbox(
                messages_dir=Path(os.environ["GOALFLIGHT_MESSAGES_DIR"])
            )
            recipients = authority.read_all(
                """SELECT recipient_label FROM delivery_events
                   WHERE stream_id = ? AND withdrawn_at IS NULL""",
                (dispatch_id,),
            )
            assert [str(row["recipient_label"]) for row in recipients] == ["controller-a"]


def test_early_terminal_without_active_owner_is_discoverable() -> None:
    with tempfile.TemporaryDirectory(prefix="review-owner-gap-") as raw:
        tmp = Path(raw)
        project = tmp / "project"
        project.mkdir()
        env = capacity_test_env(tmp / "state")
        with patch.dict(os.environ, env, clear=False):
            authority = goalflight_journal.open_or_create_journal(project)
            owners = {}
            for label in ("controller-a", "controller-b"):
                claim = authority.claim_or_renew_lease(
                    label, principal={"principal_id": label}
                )
                assert claim.committed and claim.value is not None
                owners[label] = claim.value
            retired = authority.release_lease(
                "controller-a",
                nonce=owners["controller-a"].nonce,
                reason="test_takeover",
            )
            assert retired.committed
            os.environ["GOALFLIGHT_CONTROLLER_LABEL"] = "controller-a"
            os.environ["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owners[
                "controller-a"
            ].nonce

            dispatch_id = "review-early-terminal-owner-gap"
            payload = {
                "dispatch_id": dispatch_id,
                "state": "blocked_windows_dispatch",
                "error": "launcher unavailable",
                "controller_label": "controller-a",
            }
            goalflight_review_job._commit_early_terminal(
                payload, project_root=str(project)
            )

            assert payload["state"] == "terminal_pending"
            assert payload["terminal_pending_state"] == "blocked_windows_dispatch"
            assert authority.read_all(
                "SELECT dispatch_id FROM dispatch_attempts WHERE dispatch_id = ?",
                (dispatch_id,),
            ) == []
            assert authority.read_all(
                "SELECT event_uuid FROM delivery_events WHERE stream_id = ?",
                (dispatch_id,),
            ) == []
            attention = [
                item
                for item in authority.attention_items()
                if item["item_type"] == "terminal_owner_unavailable"
                and json.loads(str(item["payload_json"])).get("dispatch_id")
                == dispatch_id
            ]
            assert len(attention) == 1
            attention_payload = json.loads(str(attention[0]["payload_json"]))
            assert attention_payload["terminal_state"] == "blocked"
            assert attention_payload["source"] == "review_job"
            assert "attention item" in payload["terminal_commit_error"]
            attention_deliveries = authority.read_all(
                """SELECT recipient_label FROM delivery_events
                   WHERE stream_id = 'attention' AND event_uuid = ?
                     AND withdrawn_at IS NULL""",
                (str(attention_payload["item_id"]),),
            )
            assert [str(row["recipient_label"]) for row in attention_deliveries] == [
                "controller-a"
            ]


def main() -> None:
    tests = [
        test_review_finalizer_only_surrenders_finished_worker,
        test_model_policy_refusal_precedes_review_job_side_effects,
        test_review_job_capacity_wait_queues_until_slot_frees,
        test_review_job_capacity_wait_deadline_blocks,
        test_review_job_capacity_wait_zero_single_shot,
        test_review_job_capacity_wait_sigterm_terminalizes,
        test_active_worker_can_complete_after_soft_timeout,
        test_final_file_detected_before_process_exit,
        test_no_progress_timeout_kills_process_group,
        test_cpu_sample_unavailable_does_not_timeout_live_worker,
        test_jsonl_partial_and_malformed_lines_are_tolerated,
        test_prompt_write_cannot_block_monitor_before_timeout,
        test_parent_exit_with_live_child_refuses_unknown_leader_identity,
        test_process_group_reap_refuses_reused_leader_identity,
        test_process_group_reap_uses_one_final_ps_confirmation,
        test_auth_classifier_ignores_negative_probe_metadata,
        test_failed_stderr_excerpt_reaches_pressure_scanner,
        test_failed_stdout_rate_limit_is_classified_and_recorded,
        test_complete_review_does_not_copy_stderr_to_error_fields,
        test_missing_prompt_after_capacity_records_discoverable_outcome,
        test_early_terminal_routes_to_active_controller_owner,
        test_early_terminal_without_active_owner_is_discoverable,
    ]
    for test in tests:
        test()
    print(f"ok - {len(tests)} review-job tests")


if __name__ == "__main__":
    main()
