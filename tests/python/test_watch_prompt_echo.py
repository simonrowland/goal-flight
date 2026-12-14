#!/usr/bin/env python3
"""Regression test for the prompt-echo terminal-marker false-positive.

A worker that echoes its prompt (codex, grok) prints the prompt's own
"end with COMPLETE: ..." instruction to stdout BEFORE doing any work. Without a
guard, goalflight_watch.py matches that echoed marker and exits immediately
(observed 2026-05-30: dogfooded review jobs "completed" in ~5s). The watcher must
ignore marker lines that come verbatim from the prompt (--ignore-prompt-file) and
only complete on the worker's REAL marker.
"""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("watch prompt echo uses bash-tail and start_new_session")

import contextlib
import gzip
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
WATCH = ROOT / "scripts" / "goalflight_watch.py"
ROUND4_EVIDENCE = ROOT / "docs-private" / "research" / "gf-bug-watcher-round4"
PUBLIC_ROUND4_FIXTURES = ROOT / "tests" / "fixtures" / "watch_prompt_echo"
sys.path.insert(0, str(SCRIPTS))

import goalflight_watch  # noqa: E402
import goalflight_dispatch  # noqa: E402
import goalflight_dispatch_paths  # noqa: E402
import goalflight_journal  # noqa: E402
import goalflight_steer_mailbox  # noqa: E402
import goalflight_terminal  # noqa: E402


CODEX_BANNER_14 = (
    "OpenAI Codex v0.137.0\n"
    "--------\n"
    "workdir: /Users/me/Repos/goal-flight\n"
    "model: gpt-5.5\n"
    "provider: openai\n"
    "approval: never\n"
    "sandbox: workspace-write [workdir, /tmp, $TMPDIR]\n"
    "reasoning effort: xhigh\n"
    "reasoning summaries: none\n"
    "session id: 00000000-0000-4000-8000-000000000008\n"
    "--------\n"
    "user\n"
    "You have a steer mailbox at `$GOALFLIGHT_STEER_FILE`. Read it AT THE TOP OF EACH ITERATION and IMMEDIATELY BEFORE ANY git commit/push. Incorporate new messages into your plan; ack each with `STEER-ACK\n"
    "\n"
)


def _watcher_command(
    *,
    tail: Path,
    status: Path,
    worker_pid: int,
    dispatch_id: str,
    poll_secs: str,
    max_idle_secs: str,
    worker_cwd: Path | None = None,
) -> list[str]:
    command = [
        sys.executable,
        str(WATCH),
        "--pid",
        str(worker_pid),
        "--tail",
        str(tail),
        "--status-json",
        str(status),
        "--dispatch-id",
        dispatch_id,
        "--poll-secs",
        poll_secs,
        "--max-idle-secs",
        max_idle_secs,
        "--stay-after-terminal",
    ]
    if worker_cwd is not None:
        command += ["--worker-cwd", str(worker_cwd)]
    return command


def _run_watcher(
    tail: Path,
    status: Path,
    prompt: Path,
    ignore: bool,
    worker_pid: int,
    identity: dict | None = None,
    poll_secs: str = "1",
    max_idle_secs: str = "30",
    dispatch_id: str | None = None,
    project_root: Path | None = None,
    worker_cwd: Path | None = None,
    task_ids: str | None = None,
    agent: str | None = None,
):
    if not dispatch_id:
        # These fixtures predate dispatch-bound markers. Infer only the expected
        # id from their parser-valid terminal payload; the watcher still applies
        # prompt-echo/fence/position validation independently.
        candidate = goalflight_watch._final_terminal_marker(tail)
        candidate_text = str((candidate or {}).get("text") or "").strip()
        candidate_id = candidate_text.split(maxsplit=1)[0] if candidate_text else ""
        dispatch_id = (
            candidate_id
            if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", candidate_id)
            else "watch-prompt-no-terminal"
        )
    cmd = _watcher_command(
        tail=tail,
        status=status,
        worker_pid=worker_pid,
        dispatch_id=dispatch_id,
        poll_secs=poll_secs,
        max_idle_secs=max_idle_secs,
        worker_cwd=worker_cwd,
    )
    if project_root is not None:
        cmd += ["--project-root", str(project_root)]
    if task_ids:
        cmd += ["--task-ids", task_ids]
    if agent:
        cmd += ["--agent", agent]
    if identity is not None:
        cmd += ["--worker-identity-json", json.dumps(identity, sort_keys=True)]
    if ignore:
        cmd += ["--ignore-prompt-file", str(prompt)]
        # Production recovery has either an existing status or a live runs.d
        # record. Most legacy fixtures predate the ledger, so preserve the
        # existing-status half of that startup contract.
        if not status.exists():
            status.write_text("{}\n", encoding="utf-8")
    project = project_root or ROOT
    env = _owned_watcher_env(status, dispatch_id, worker_pid, project_root=project)
    t0 = time.time()
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=40, env=env)
    elapsed = time.time() - t0
    payload = {}
    term = {}
    if status.exists():
        payload = json.loads(status.read_text(encoding="utf-8"))
        term = (payload.get("terminal_marker") or {})
    return proc.returncode, elapsed, term, payload


def _watcher_env(status: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["GOALFLIGHT_TEST_MODE"] = "1"
    env["GOALFLIGHT_TEST_PGROUP_CPU_PCT"] = "0.0"
    env["GOALFLIGHT_STATE_DIR"] = str(status.parent / "state")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(status.parent / "task-store")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(status.parent / "journal")
    env["GOALFLIGHT_MESSAGES_DIR"] = str(status.parent / "messages")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(status.parent / "wake-ledger")
    env["GOAL_FLIGHT_PIDFILE_DIR"] = str(status.parent / "pids")
    return env


def _owned_watcher_env(
    status: Path,
    dispatch_id: str,
    worker_pid: int,
    *,
    project_root: Path = ROOT,
    base_env: dict[str, str] | None = None,
) -> dict[str, str]:
    env = dict(base_env) if base_env is not None else _watcher_env(status)
    owner_label = "watch-prompt-echo-test-controller"
    # b-650-ownerless-attempts.md: watcher terminal tests need the dispatch-time owner.
    with patch.dict(os.environ, env, clear=False):
        authority = goalflight_journal.open_or_create_journal(project_root)
        owner = authority.claim_or_renew_lease(
            owner_label, principal={"principal_id": owner_label}
        )
        assert owner.committed and owner.value is not None, owner
        prepared = authority.prepare_attempt(
            dispatch_id,
            owner_controller_label=owner_label,
            owner_session_nonce=owner.value.nonce,
        )
        assert prepared.committed and prepared.value is not None, prepared
        started = authority.start_attempt(
            prepared.value.attempt_id, prepared.value.launch_token
        )
        assert started.committed, started
        claimed = goalflight_watch.goalflight_ledger.claim_attempt_running(
            project_root, dispatch_id, worker_pid
        )
        assert claimed.lifecycle_state == goalflight_journal.ATTEMPT_RUNNING, claimed
    env["GOALFLIGHT_PROJECT_ROOT"] = str(project_root)
    env["GOALFLIGHT_CONTROLLER_LABEL"] = owner_label
    env["GOALFLIGHT_CONTROLLER_LEASE_NONCE"] = owner.value.nonce
    return env


def _wait_for_status(status: Path, timeout_s: float = 2.0) -> dict:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if status.exists():
            try:
                return json.loads(status.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                last_error = exc
        time.sleep(0.05)
    detail = f"; last error: {last_error}" if last_error else ""
    raise AssertionError(f"status was not readable within {timeout_s:.1f}s{detail}")


def _wait_for_status_matching(
    status: Path,
    predicate,
    *,
    timeout_s: float = 30.0,
) -> dict:
    deadline = time.monotonic() + timeout_s
    last_payload: dict = {}
    while time.monotonic() < deadline:
        if status.exists():
            try:
                last_payload = json.loads(status.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                pass
            else:
                if predicate(last_payload):
                    return last_payload
        time.sleep(0.05)
    raise AssertionError(
        f"watcher status did not reach expected state within {timeout_s:.1f}s: "
        f"{last_payload}"
    )


def _run_live_veto_scenario(
    *,
    tail: Path,
    status: Path,
    dispatch_id: str,
    final_marker: str,
) -> tuple[dict, str]:
    """Hold the worker until the live-growth veto is positively observed."""

    hold = status.with_suffix(".hold")
    hold.write_text("hold\n", encoding="utf-8")
    worker_code = (
        "from pathlib import Path\n"
        "import sys, time\n"
        "hold = Path(sys.argv[1])\n"
        "while hold.exists():\n"
        "    time.sleep(0.05)\n"
        "print(sys.argv[2], flush=True)\n"
    )
    sink = tail.open("ab")
    try:
        worker = subprocess.Popen(
            [sys.executable, "-c", worker_code, str(hold), final_marker],
            stdout=sink,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    finally:
        sink.close()

    watcher = subprocess.Popen(
        _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.1",
            max_idle_secs="30",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        env=_watcher_env(status),
    )
    output_lines: list[str] = []
    discard_seen = threading.Event()

    def collect_output() -> None:
        assert watcher.stdout is not None
        for line in watcher.stdout:
            output_lines.append(line)
            if line.startswith("WATCHER-DISCARD "):
                discard_seen.set()

    reader = threading.Thread(target=collect_output)
    reader.start()
    try:
        pending = _wait_for_status_matching(
            status,
            lambda payload: (
                payload.get("state") == "running_after_terminal"
                and payload.get("worker_alive") is True
            ),
        )
        assert pending.get("terminal_marker", {}).get("kind") in {"COMPLETE", "READY"}
        with tail.open("a", encoding="utf-8") as stream:
            stream.write("worker continued after provisional terminal evidence\n")
        assert discard_seen.wait(timeout=30), "live-growth veto did not emit WATCHER-DISCARD"
        assert worker.poll() is None, "worker died before the live-veto branch was observed"

        # Releasing the hold is the only way the worker can emit the scenario's
        # final marker, so WATCHER-DISCARD is causally before the final verdict.
        hold.unlink()
        worker.wait(timeout=30)
        watcher.wait(timeout=30)
        reader.join(timeout=2)
        assert not reader.is_alive(), "watcher output reader did not finish"
    finally:
        hold.unlink(missing_ok=True)
        if worker.poll() is None:
            worker.terminate()
            worker.wait(timeout=5)
        if watcher.poll() is None:
            watcher.terminate()
            watcher.wait(timeout=5)
        reader.join(timeout=2)

    output = "".join(output_lines)
    payload = json.loads(status.read_text(encoding="utf-8"))
    assert watcher.returncode == 0, (watcher.returncode, output, payload)
    assert payload.get("state") == "complete", payload
    assert "WATCHER-DISCARD " in output, output
    assert output.index("WATCHER-DISCARD ") < output.rfind('"state": "complete"'), output
    return payload, output


def _write_task_store(project: Path) -> None:
    item = {
        "schema_version": 1,
        "id": "t-001",
        "kind": "task",
        "title": "Linked watcher task",
        "blocked_by": [],
        "links": [],
        "done": False,
    }
    docs = project / "docs-private"
    docs.mkdir(parents=True, exist_ok=True)
    (docs / "tasks.jsonl").write_text(json.dumps(item, separators=(",", ":")) + "\n", encoding="utf-8")
    (docs / "tasks-data.js").write_text(
        goalflight_watch.goalflight_task._items_data_js([item]),
        encoding="utf-8",
    )


def _read_task(project: Path) -> dict:
    rows = [
        json.loads(line)
        for line in (project / "docs-private" / "tasks.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(rows) == 1, rows
    return rows[0]


def case_ignores_echoed_prompt_marker() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("Do the review.\nCOMPLETE: PLACEHOLDER\n", encoding="utf-8")
        tail = tmp / "tail.txt"
        sink = tail.open("wb")
        try:
            # Worker echoes the prompt marker, then emits a byte-identical REAL
            # terminal marker. Only the initial prompt span may be ignored.
            worker = subprocess.Popen(
                ["bash", "-c", f'cat "{prompt}"; sleep 2; echo "COMPLETE: PLACEHOLDER"'],
                stdout=sink, stderr=subprocess.STDOUT, start_new_session=True)
        finally:
            sink.close()
        reaper = threading.Thread(target=worker.wait)
        reaper.start()
        try:
            rc, elapsed, term, _ = _run_watcher(
                tail,
                tmp / "s.json",
                prompt,
                ignore=True,
                worker_pid=worker.pid,
                dispatch_id="PLACEHOLDER",
            )
        finally:
            reaper.join(timeout=5)
            assert not reaper.is_alive(), "worker was not reaped after its real terminal exit"
        assert rc == 0, f"expected exit 0 (complete), got {rc}"
        assert term.get("text") == "PLACEHOLDER", f"must complete on the REAL marker, got {term}"
        assert elapsed > 1.5, f"must wait past the echoed prompt, elapsed={elapsed:.1f}s (false-completed?)"


def case_without_ignore_accepts_echo_only_after_live_worker_exit() -> None:
    # Control: WITHOUT the prompt guard, the echo remains valid evidence, but a
    # live worker keeps the success candidate pending through the exit grace.
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("COMPLETE: PLACEHOLDER\n", encoding="utf-8")
        tail = tmp / "tail.txt"
        tail.write_text("COMPLETE: PLACEHOLDER\n", encoding="utf-8")  # only the echo so far
        payload, _output = _run_live_veto_scenario(
            tail=tail,
            status=tmp / "s.json",
            dispatch_id="PLACEHOLDER",
            final_marker="COMPLETE: PLACEHOLDER",
        )
        term = payload.get("terminal_marker") or {}
        assert term.get("text") == "PLACEHOLDER", f"control should trip on the echo, got {term}"


def case_prompt_ignore_stops_at_first_mismatch() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("Do the review.\nCOMPLETE: PLACEHOLDER\n", encoding="utf-8")
        tail = tmp / "tail.txt"
        tail.write_text("Different first line.\nCOMPLETE: PLACEHOLDER\n", encoding="utf-8")
        worker = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        worker.wait()
        rc, elapsed, term, _ = _run_watcher(
            tail,
            tmp / "s.json",
            prompt,
            ignore=True,
            worker_pid=worker.pid,
            max_idle_secs="3",
        )
        assert rc == 0, f"mismatch before marker must not mask real marker, got rc={rc}"
        assert term.get("text") == "PLACEHOLDER", f"real marker after mismatch was masked, got {term}"
        assert elapsed < 4.0, f"watcher should wake on real marker, elapsed={elapsed:.1f}s"


def case_identity_mismatch_not_alive() -> None:
    original = goalflight_watch._lightweight_process_identity
    try:
        goalflight_watch._lightweight_process_identity = lambda pid: {
            "pid": pid,
            "lstart": "expected process start",
            "start_token": "actual-token",
            "comm": "worker",
        }
        is_alive, reason, current = goalflight_watch.worker_alive(
            12345,
            {
                "pid": 12345,
                "lstart": "expected process start",
                "start_token": "expected-token",
                "comm": "worker",
            },
        )
    finally:
        goalflight_watch._lightweight_process_identity = original

    assert is_alive is False, current
    assert reason == "pid_reused_start_token", reason


def case_matching_lstart_ignores_comm_form_change() -> None:
    original = goalflight_watch._lightweight_process_identity
    try:
        goalflight_watch._lightweight_process_identity = lambda pid: {
            "pid": pid,
            "lstart": "Sun May 31 19:28:48 2026",
            "start_token": "same-token",
            "comm": "(grok-0.2.11-maco)",
        }
        is_alive, reason, current = goalflight_watch.worker_alive(
            12345,
            {
                "pid": 12345,
                "lstart": "Sun May 31 19:28:48 2026",
                "start_token": "same-token",
                "comm": "grok",
            },
        )
    finally:
        goalflight_watch._lightweight_process_identity = original

    assert is_alive is True, current
    assert reason == "live", reason


def case_exec_comm_change_with_same_lstart_is_alive() -> None:
    # The launcher records its Python identity before execing the worker CLI.
    # exec preserves pid+lstart while legitimately replacing comm.
    original = goalflight_watch._lightweight_process_identity
    try:
        goalflight_watch._lightweight_process_identity = lambda pid: {
            "pid": pid,
            "lstart": "Sun May 31 19:28:48 2026",
            "start_token": "same-token",
            "comm": "node",
        }
        is_alive, reason, current = goalflight_watch.worker_alive(
            12345,
            {
                "pid": 12345,
                "lstart": "Sun May 31 19:28:48 2026",
                "start_token": "same-token",
                "comm": "grok",
            },
        )
    finally:
        goalflight_watch._lightweight_process_identity = original

    assert is_alive is True, current
    assert reason == "live", reason


def case_missing_lstart_matching_comm_is_live_with_start_token() -> None:
    original = goalflight_watch._lightweight_process_identity
    try:
        goalflight_watch._lightweight_process_identity = lambda pid: {
            "pid": pid,
            "start_token": "same-token",
            "comm": "(grok-0.2.11-maco)",
        }
        is_alive, reason, current = goalflight_watch.worker_alive(
            12345,
            {"pid": 12345, "start_token": "same-token", "comm": "grok"},
        )
    finally:
        goalflight_watch._lightweight_process_identity = original

    assert is_alive is True, current
    assert reason == "live", reason


def case_missing_lstart_unrelated_comm_is_live_with_start_token() -> None:
    original = goalflight_watch._lightweight_process_identity
    try:
        goalflight_watch._lightweight_process_identity = lambda pid: {
            "pid": pid,
            "start_token": "same-token",
            "comm": "python",
        }
        is_alive, reason, current = goalflight_watch.worker_alive(
            12345,
            {"pid": 12345, "start_token": "same-token", "comm": "grok"},
        )
    finally:
        goalflight_watch._lightweight_process_identity = original

    assert is_alive is True, current
    assert reason == "live", reason


def case_incomplete_identity_is_inconclusive_alive() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("", encoding="utf-8")
        tail = tmp / "tail.txt"
        tail.write_text("COMPLETE: identity stayed fail-safe\n", encoding="utf-8")
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            start_new_session=True,
        )
        try:
            rc, _elapsed, term, payload = _run_watcher(
                tail,
                tmp / "s.json",
                prompt,
                ignore=False,
                worker_pid=worker.pid,
                identity={"pid": worker.pid},
                poll_secs="0.2",
                max_idle_secs="1",
            )
        finally:
            worker.terminate()
            worker.wait()
        assert rc == 1, f"idle live worker with terminal evidence must be inconclusive, got rc={rc}"
        assert term.get("text") == "identity stayed fail-safe", term
        assert payload.get("worker_alive") is True, payload
        assert payload.get("state") == "inconclusive_timeout", payload
        assert payload.get("worker_identity_reason") == "identity_indeterminate", payload


def case_steer_ack_is_non_terminal_marker() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text("STATUS: working\nSTEER-ACK: 7\n", encoding="utf-8")
        markers, _size = goalflight_watch.extract_markers(tail)

    assert markers[-1]["kind"] == "STEER-ACK", markers
    assert markers[-1]["text"] == "7", markers
    assert "STEER-ACK" not in goalflight_watch.TERMINAL_MARKERS


def case_mid_output_marker_ignored() -> None:
    """Regression for P1 terminal-marker injection: a tail with marker token in
    mid-output (printed, cat'ed, or inside fence) must NOT set terminal/complete.
    Genuine terminal marker as the actual last non-empty line must still complete.
    """
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        worker_cwd = tmp / "worker-cwd"
        worker_cwd.mkdir()
        # mid-output RESULT (as if cat or printf of data) + fenced example + more content:
        # marker is present but not last nonempty line -> watcher must ignore for terminal.
        tail.write_text(
            "work on chunk 42\n"
            "RESULT: {\"injected_mid\":true}\n"
            "fenced demo:\n```\nCOMPLETE: bad\n```\n"
            "still more output after the would-be markers\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            cwd=worker_cwd,
            start_new_session=True,
        )
        try:
            identity = goalflight_watch._lightweight_process_identity(worker.pid) or {
                "pid": worker.pid
            }
            rc, elapsed, term, _ = _run_watcher(
                tail, tmp / "s.json", tmp / "p.md", ignore=False, worker_pid=worker.pid,
                identity=identity,
                project_root=ROOT,
                worker_cwd=worker_cwd,
                poll_secs="0.2",
                max_idle_secs="1",
            )
        finally:
            worker.terminate()
            worker.wait()
        assert rc == 2, f"mid-output marker must not complete (expect idle rc=2), got {rc}"
        assert not term or term.get("kind") not in goalflight_watch.TERMINAL_MARKERS, f"terminal_marker must be absent or non-terminal for mid case, got {term}"
        assert elapsed < 10.0

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        # Same mid junk, but genuine COMPLETE as the *last* line -> must complete on it.
        tail.write_text(
            "work on chunk 42\n"
            "RESULT: {\"injected_mid\":true}\n"
            "fenced demo:\n```\nCOMPLETE: bad\n```\n"
            "still more output after the would-be markers\n"
            "COMPLETE: genuine-payload\n",
            encoding="utf-8",
        )
        payload, _output = _run_live_veto_scenario(
            tail=tail,
            status=tmp / "s.json",
            dispatch_id="genuine-payload",
            final_marker="COMPLETE: genuine-payload",
        )
        term = payload.get("terminal_marker") or {}
        assert term.get("kind") == "COMPLETE", term
        assert term.get("text") == "genuine-payload", term


def case_live_failed_marker_blocks_not_rate_limited() -> None:
    """Live path must recognize FAILED (shared marker set) before idle_timeout."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        tail.write_text(
            "upstream validation failed\n"
            "FAILED: upstream returned rate limit while validating user input\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            start_new_session=True,
        )
        try:
            rc, elapsed, term, payload = _run_watcher(
                tail,
                tmp / "s.json",
                tmp / "p.md",
                ignore=False,
                worker_pid=worker.pid,
                poll_secs="0.2",
                max_idle_secs="3",
            )
        finally:
            worker.terminate()
            worker.wait()
        assert rc == 4, f"FAILED live marker must block (rc=4), got rc={rc} ({payload})"
        assert payload.get("state") == "blocked", payload
        assert payload.get("liveness_state") == "blocked", payload
        assert payload.get("reason") != "dispatch_worker_rate_limited", payload
        assert not isinstance(payload.get("reason"), dict), payload
        assert term.get("kind") == "FAILED", term
        assert elapsed < 3.0, f"FAILED must terminate before idle_timeout, elapsed={elapsed}"


def case_ready_terminal_marker() -> None:
    """READY: is a terminal marker only on the last non-empty line (Investigator shape)."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        worker_cwd = tmp / "worker-cwd"
        worker_cwd.mkdir()
        tail.write_text(
            "TL;DR: audit done\n"
            "READY: docs-private/research/2026-06-03-audit/findings.md\n"
            "more output after READY (not terminal)\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            cwd=worker_cwd,
            start_new_session=True,
        )
        try:
            identity = goalflight_watch._lightweight_process_identity(worker.pid) or {
                "pid": worker.pid
            }
            rc, elapsed, term, _ = _run_watcher(
                tail, tmp / "s.json", tmp / "p.md", ignore=False, worker_pid=worker.pid,
                identity=identity,
                project_root=ROOT,
                worker_cwd=worker_cwd,
                poll_secs="0.2",
                max_idle_secs="1",
            )
        finally:
            worker.terminate()
            worker.wait()
        assert rc == 2, f"mid-output READY must not complete, got {rc}"
        assert not term or term.get("kind") not in goalflight_watch.TERMINAL_MARKERS, f"got {term}"
        assert elapsed < 10.0

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        tail.write_text(
            "TL;DR: audit done\n"
            "Findings: P0 0, P1 1, P2 0, P3 0\n"
            "Strongest concern: none\n"
            "READY: ready-terminal — docs-private/research/2026-06-03-audit/findings.md\n",
            encoding="utf-8",
        )
        payload, _output = _run_live_veto_scenario(
            tail=tail,
            status=tmp / "s.json",
            dispatch_id="ready-terminal",
            final_marker=(
                "READY: ready-terminal — "
                "docs-private/research/2026-06-03-audit/findings.md"
            ),
        )
        term = payload.get("terminal_marker") or {}
        assert term.get("kind") == "READY", term
        assert "findings.md" in term.get("text", ""), term


def test_alive_growing_terminal_candidate_is_discarded_then_final_completes() -> None:
    """Constructed tails exercise the watcher decision without consulting ps."""
    dispatch_id = "b-143-constructed"
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(
            f"!READY: {dispatch_id} — loading the requested files\n",
            encoding="utf-8",
        )
        scanner = goalflight_watch.IncrementalTailScanner(
            tail,
            expected_dispatch_id=dispatch_id,
        )
        premature = scanner.scan()
        assert premature.terminal is not None, premature.metrics()
        assert premature.terminal["kind"] == "READY", premature.terminal

        with tail.open("a", encoding="utf-8") as stream:
            stream.write("implementation still running\ntests are producing output\n")
        growing = scanner.scan()
        assert growing.size > premature.size
        assert growing.terminal is None
        assert goalflight_watch._post_terminal_candidate_action(
            worker_alive=True,
            tail_grew=growing.size > premature.size,
            grace_expired=True,
            idle_confirmed=False,
        ) == "discard"

        with tail.open("a", encoding="utf-8") as stream:
            stream.write(f"!COMPLETE: {dispatch_id} — implementation and tests done\n")
        final = scanner.scan()
        assert final.terminal is not None, final.metrics()
        assert final.terminal["kind"] == "COMPLETE", final.terminal
        assert goalflight_watch._post_terminal_candidate_action(
            worker_alive=False,
            tail_grew=False,
            grace_expired=False,
            idle_confirmed=False,
        ) == "terminalize"
        assert goalflight_watch._marker_state(final.terminal) == "complete"


def test_quiet_result_does_not_kill_a_worker_that_is_still_active() -> None:
    dispatch_id = "quiet-result-active"
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        status = tmp / "status.json"
        prompt = tmp / "prompt.md"
        hold = tmp / "worker.hold"
        prompt.write_text("finish the task\n", encoding="utf-8")
        hold.write_text("hold\n", encoding="utf-8")
        worker_code = (
            "from pathlib import Path\n"
            "import sys\n"
            "import time\n"
            f"print('RESULT: {dispatch_id} — work is still running', flush=True)\n"
            "value = 0\n"
            "hold = Path(sys.argv[1])\n"
            "while hold.exists():\n"
            "    for _ in range(5000):\n"
            "        value = (value + 1) % 1000003\n"
            f"print('COMPLETE: {dispatch_id} — finished', flush=True)\n"
        )
        sink = tail.open("wb")
        try:
            worker = subprocess.Popen(
                [sys.executable, "-c", worker_code, str(hold)],
                stdout=sink,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            sink.close()

        watcher_args = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.05",
            max_idle_secs="0.1",
        )
        wrapper = (
            "import pathlib, sys\n"
            f"sys.path.insert(0, {str(WATCH.parent)!r})\n"
            "import goalflight_watch as watch\n"
            "sys.argv = [str(pathlib.Path(watch.__file__)), *sys.argv[1:]]\n"
            "raise SystemExit(watch.main())\n"
        )
        watcher = subprocess.Popen(
            [sys.executable, "-c", wrapper, *watcher_args[2:]],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            # b-650-ownerless-attempts.md: keep the owning attempt for live RESULT handling.
            env=_owned_watcher_env(status, dispatch_id, worker.pid),
        )
        try:
            _wait_for_status_matching(
                status,
                lambda payload: (payload.get("terminal_marker") or {}).get("kind")
                == "RESULT",
            )
            time.sleep(0.25)
            assert worker.poll() is None, "RESULT must not terminate active work"
            hold.unlink()
            worker.wait(timeout=10)
            watcher.wait(timeout=10)
        finally:
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
            if watcher.poll() is None:
                watcher.kill()
                watcher.wait(timeout=5)

        transcript = tail.read_text(encoding="utf-8")
        assert f"COMPLETE: {dispatch_id} — finished" in transcript, transcript
        payload = json.loads(status.read_text(encoding="utf-8"))
        assert watcher.returncode == 0, payload
        assert payload.get("state") == "complete", payload


def test_result_candidate_survives_ordinary_tail_growth_until_discard() -> None:
    dispatch_id = "result-ordinary-growth"
    secret = "xai-testfake000000000000000000000000"
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        status = tmp / "status.json"
        release = tmp / "release-worker"
        worker_code = (
            "import json, pathlib, sys, time\n"
            f"print('RESULT: {dispatch_id} — {secret}', flush=True)\n"
            "status = pathlib.Path(sys.argv[1])\n"
            "release = pathlib.Path(sys.argv[2])\n"
            "deadline = time.monotonic() + 10\n"
            "while time.monotonic() < deadline:\n"
            "    try:\n"
            "        payload = json.loads(status.read_text())\n"
            "        if (payload.get('terminal_marker') or {}).get('kind') == 'RESULT':\n"
            "            break\n"
            "    except Exception:\n"
            "        pass\n"
            "    time.sleep(0.02)\n"
            "print('ordinary work output after the result', flush=True)\n"
            "while not release.exists():\n"
            "    time.sleep(0.02)\n"
            f"print('COMPLETE: {dispatch_id} — finished', flush=True)\n"
        )
        env = _watcher_env(status)
        capacity_conf = tmp / "capacity.local.json"
        capacity_conf.write_text(
            json.dumps({"output_redaction_filter": True}),
            encoding="utf-8",
        )
        env["GOALFLIGHT_CAPACITY_CONF"] = str(capacity_conf)
        with tail.open("wb") as tail_out:
            worker = subprocess.Popen(
                [sys.executable, "-c", worker_code, str(status), str(release)],
                stdout=tail_out,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env=env,
            )
        # b-650-ownerless-attempts.md: model the recorded owner for live terminal handling.
        env = _owned_watcher_env(status, dispatch_id, worker.pid, base_env=env)
        watcher_args = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.05",
            max_idle_secs="30",
        )
        wrapper = (
            "import pathlib, sys\n"
            f"sys.path.insert(0, {str(WATCH.parent)!r})\n"
            "import goalflight_watch as watch\n"
            "watch.POST_TERMINAL_EXIT_GRACE_SECS = 0.2\n"
            "sys.argv = [str(pathlib.Path(watch.__file__)), *sys.argv[1:]]\n"
            "raise SystemExit(watch.main())\n"
        )
        watcher = subprocess.Popen(
            [sys.executable, "-c", wrapper, *watcher_args[2:]],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            candidate = _wait_for_status_matching(
                status,
                lambda payload: (payload.get("terminal_marker") or {}).get("kind")
                == "RESULT",
                timeout_s=5,
            )
            assert candidate.get("state") == "running_after_terminal", candidate
            discarded = _wait_for_status_matching(
                status,
                lambda payload: (
                    isinstance(payload.get("last_discarded_terminal_evidence"), dict)
                    and payload["last_discarded_terminal_evidence"].get("kind") == "RESULT"
                    and not payload.get("terminal_marker")
                ),
                timeout_s=5,
            )
            evidence = discarded.get("last_discarded_terminal_evidence") or {}
            assert evidence.get("kind") == "RESULT", evidence
            assert not discarded.get("terminal_marker"), discarded
            assert worker.poll() is None, "worker is still doing work after RESULT"
            release.touch()
            worker.wait(timeout=10)
            watcher_stdout, watcher_stderr = watcher.communicate(timeout=10)
        finally:
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
            if watcher.poll() is None:
                watcher.terminate()
                watcher.wait(timeout=5)

        payload = json.loads(status.read_text(encoding="utf-8"))
        assert watcher.returncode == 0, (payload, watcher_stderr)
        assert payload.get("state") == "complete", payload
        discard_lines = [
            line
            for line in watcher_stdout.splitlines()
            if line.startswith("WATCHER-DISCARD ")
        ]
        assert len(discard_lines) == 1, watcher_stdout
        assert secret not in discard_lines[0], discard_lines[0]
        assert "[redacted]" in discard_lines[0], discard_lines[0]


def test_scenario_helper_matches_production_stay_after_terminal() -> None:
    cmd = _watcher_command(
        tail=Path("/tmp/isolated-watch/scenario.tail"),
        status=Path("/tmp/isolated-watch/scenario.status.json"),
        worker_pid=4242,
        dispatch_id="scenario-production-parity",
        poll_secs="0.2",
        max_idle_secs="30",
    )
    assert cmd.count("--stay-after-terminal") == 1, cmd


def test_dispatch_watcher_argv_ignores_the_materialized_prompt() -> None:
    """The spawn argv binds prompt-echo filtering to the dispatched brief."""
    prompt = Path("/tmp/isolated-dispatch/b-143.prompt.md")
    argv = goalflight_dispatch._watcher_spawn_argv(
        worker_pid=4242,
        tail=Path("/tmp/isolated-dispatch/b-143.tail"),
        status_json=Path("/tmp/isolated-dispatch/b-143.status.json"),
        agent="codex",
        poll_secs=2.0,
        max_idle_secs=600.0,
        dispatch_id="b-143-dispatch",
        pgid=4242,
        prompt_path=prompt,
    )
    prompt_flag = argv.index("--ignore-prompt-file")
    assert argv[prompt_flag + 1] == str(prompt)


def test_recovery_watcher_reloads_same_mtime_atomic_prompt_replacement() -> None:
    dispatch_id = "reload-steer-prompt"
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        status = tmp / "status.json"
        prompt = tmp / "assembled.prompt"
        hold = tmp / "worker.hold"
        tail.write_text("worker began\n", encoding="utf-8")
        prompt.write_text("Original task\n", encoding="utf-8")
        status.write_text("{}\n", encoding="utf-8")
        hold.write_text("hold\n", encoding="utf-8")
        initial_prompt_stat = prompt.stat()
        initial_mtime_ns = initial_prompt_stat.st_mtime_ns
        initial_ino = initial_prompt_stat.st_ino
        worker_code = (
            "from pathlib import Path\n"
            "import sys, time\n"
            "hold = Path(sys.argv[1])\n"
            "while hold.exists():\n"
            "    time.sleep(0.05)\n"
            "print(sys.argv[2], flush=True)\n"
        )
        sink = tail.open("ab")
        try:
            worker = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    worker_code,
                    str(hold),
                    f"COMPLETE: {dispatch_id} — genuine final",
                ],
                stdout=sink,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            sink.close()

        # b-650-ownerless-attempts.md: recovery terminalization requires its recorded owner.
        watcher_env = _owned_watcher_env(status, dispatch_id, worker.pid)
        watcher_cmd = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.1",
            max_idle_secs="30",
        ) + ["--ignore-prompt-file", str(prompt)]
        watcher = subprocess.Popen(
            watcher_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=watcher_env,
        )
        try:
            _wait_for_status_matching(
                status,
                lambda payload: payload.get("ignore_prompt_mtime_ns")
                == initial_mtime_ns,
            )
            steer_echo = (
                "Steer turn: inspect the next result\n"
                f"READY: {dispatch_id} — echoed steer, not terminal\n"
            )
            replacement = prompt.with_name(".assembled.prompt.tmp")
            replacement.write_text(
                "Original task\n\n" + steer_echo,
                encoding="utf-8",
            )
            os.utime(replacement, ns=(initial_mtime_ns, initial_mtime_ns))
            replacement.replace(prompt)
            refreshed_prompt_stat = prompt.stat()
            refreshed_mtime_ns = refreshed_prompt_stat.st_mtime_ns
            refreshed_ino = refreshed_prompt_stat.st_ino
            assert refreshed_mtime_ns == initial_mtime_ns
            assert refreshed_ino != initial_ino

            # Append immediately after replacement to cover the narrow race in
            # which a poll scanned the new echo under the old exclusions.
            with tail.open("a", encoding="utf-8") as stream:
                stream.write(steer_echo)
            echo_size = tail.stat().st_size
            after_echo = _wait_for_status_matching(
                status,
                lambda payload: (
                    payload.get("ignore_prompt_mtime_ns") == refreshed_mtime_ns
                    and payload.get("ignore_prompt_signature", {}).get("ino")
                    == refreshed_ino
                    and payload.get("tail_scan", {}).get("offset", -1)
                    >= echo_size
                ),
            )
            assert after_echo.get("terminal_marker") in (None, {}), after_echo
            assert after_echo.get("state") != "running_after_terminal", after_echo

            hold.unlink()
            worker.wait(timeout=10)
            stdout, _stderr = watcher.communicate(timeout=10)
        finally:
            hold.unlink(missing_ok=True)
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
            if watcher.poll() is None:
                watcher.terminate()
                stdout, _stderr = watcher.communicate(timeout=5)

        payload = json.loads(status.read_text(encoding="utf-8"))
        assert watcher.returncode == 0, (watcher.returncode, stdout, payload)
        assert payload.get("state") == "complete", payload
        assert payload.get("terminal_marker", {}).get("kind") == "COMPLETE", payload
        assert "WATCHER-DISCARD " not in stdout, stdout


def test_prompt_reload_coalesces_changes_within_one_poll_interval() -> None:
    loaded = (100, 10, 1)
    changed = (100, 20, 2)

    assert not goalflight_watch._prompt_reload_due(
        changed,
        loaded,
        last_reload_at=10.0,
        now=10.19,
        poll_secs=0.2,
    )
    assert goalflight_watch._prompt_reload_due(
        changed,
        loaded,
        last_reload_at=10.0,
        now=10.2,
        poll_secs=0.2,
    )
    assert not goalflight_watch._prompt_reload_due(
        loaded,
        loaded,
        last_reload_at=None,
        now=20.0,
        poll_secs=0.2,
    )


def test_prompt_signature_detects_same_mtime_different_inode() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        first = tmp / "first.prompt"
        second = tmp / "second.prompt"
        first.write_text("same bytes\n", encoding="utf-8")
        second.write_text("same bytes\n", encoding="utf-8")
        shared_mtime_ns = first.stat().st_mtime_ns
        os.utime(second, ns=(shared_mtime_ns, shared_mtime_ns))

        first_signature = goalflight_watch._prompt_file_signature(first.stat())
        second_signature = goalflight_watch._prompt_file_signature(second.stat())

    assert first_signature[:2] == second_signature[:2]
    assert first_signature[2] != second_signature[2]
    assert first_signature != second_signature


def test_discarded_candidate_identity_requires_same_marker_and_offset() -> None:
    marker = {"line": 7, "kind": "COMPLETE", "text": "veto-id — candidate"}
    evidence = {"marker": dict(marker), "offset": 321}

    assert goalflight_watch._discarded_terminal_candidate_matches(
        evidence,
        marker,
        321,
    )
    assert not goalflight_watch._discarded_terminal_candidate_matches(
        evidence,
        marker,
        322,
    )
    assert not goalflight_watch._discarded_terminal_candidate_matches(
        evidence,
        {**marker, "text": "veto-id — fresh"},
        321,
    )


def test_prompt_reload_does_not_resurrect_same_offset_vetoed_candidate() -> None:
    dispatch_id = "reload-veto"
    marker_line = f"COMPLETE: {dispatch_id} — same marker"

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        status = tmp / "status.json"
        prompt = tmp / "assembled.prompt"
        hold = tmp / "worker.hold"
        tail.write_text(marker_line + "\n", encoding="utf-8")
        status.write_text("{}\n", encoding="utf-8")
        prompt.write_text("Original task\n", encoding="utf-8")
        hold.write_text("hold\n", encoding="utf-8")
        initial_marker_offset = len((marker_line + "\n").encode("utf-8"))

        worker_code = (
            "from pathlib import Path\n"
            "import sys, time\n"
            "hold = Path(sys.argv[1])\n"
            "while hold.exists():\n"
            "    time.sleep(0.05)\n"
            "print(sys.argv[2], flush=True)\n"
        )
        sink = tail.open("ab")
        try:
            worker = subprocess.Popen(
                [sys.executable, "-c", worker_code, str(hold), marker_line],
                stdout=sink,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            sink.close()

        # b-650-ownerless-attempts.md: prompt reload terminalization requires its recorded owner.
        watcher_env = _owned_watcher_env(status, dispatch_id, worker.pid)
        watcher = subprocess.Popen(
            _watcher_command(
                tail=tail,
                status=status,
                worker_pid=worker.pid,
                dispatch_id=dispatch_id,
                poll_secs="0.1",
                max_idle_secs="30",
            )
            + ["--ignore-prompt-file", str(prompt)],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env=watcher_env,
        )
        output_lines: list[str] = []
        discard_seen = threading.Event()

        def collect_output() -> None:
            assert watcher.stdout is not None
            for line in watcher.stdout:
                output_lines.append(line)
                if line.startswith("WATCHER-DISCARD "):
                    discard_seen.set()

        reader = threading.Thread(target=collect_output)
        reader.start()
        try:
            _wait_for_status_matching(
                status,
                lambda payload: payload.get("state") == "running_after_terminal",
            )
            # Blank growth disproves the live candidate without replacing it as
            # the scanner's last nonempty line.
            with tail.open("a", encoding="utf-8") as stream:
                stream.write("\n")
            assert discard_seen.wait(timeout=30), "candidate was not vetoed"

            replacement = prompt.with_name(".assembled.prompt.tmp")
            replacement.write_text("Original task\n\nUnrelated steer\n", encoding="utf-8")
            replacement.replace(prompt)
            refreshed_ino = prompt.stat().st_ino
            retained = _wait_for_status_matching(
                status,
                lambda payload: (
                    payload.get("ignore_prompt_signature", {}).get("ino")
                    == refreshed_ino
                    and payload.get("replayed_discarded_terminal_evidence") is True
                ),
            )
            evidence = retained.get("last_discarded_terminal_evidence") or {}
            assert evidence.get("offset") == initial_marker_offset, retained
            assert evidence.get("marker", {}).get("text") == (
                f"{dispatch_id} — same marker"
            ), retained
            assert retained.get("terminal_marker") in (None, {}), retained
            assert retained.get("state") != "running_after_terminal", retained

            # The same marker genuinely re-emitted at a later offset is fresh.
            hold.unlink()
            worker.wait(timeout=10)
            watcher.wait(timeout=10)
            reader.join(timeout=2)
        finally:
            hold.unlink(missing_ok=True)
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
            if watcher.poll() is None:
                watcher.terminate()
                watcher.wait(timeout=5)
            reader.join(timeout=2)

        payload = json.loads(status.read_text(encoding="utf-8"))
        assert watcher.returncode == 0, (watcher.returncode, "".join(output_lines), payload)
        assert payload.get("state") == "complete", payload
        assert payload.get("terminal_marker", {}).get("text") == (
            f"{dispatch_id} — same marker"
        ), payload


def case_task_breadcrumb_missing_item_keeps_worker_verdict() -> None:
    """A task id absent from the store must not rewrite a finished run as blocked.

    Live failure: a worker completed, emitted its terminal marker and staged a
    298-line test file. The breadcrumb append then failed with
    "item not found: t-482" -- the dispatch referenced a task this repo's store
    did not have -- and the state flipped from `complete` to
    `blocked_task_breadcrumb`. The run read as blocked and was hand-salvaged for
    work that was already done and already detected.

    The store here is intact; only the referenced id is absent. Contrast
    case_task_terminal_breadcrumb_failure_blocks_completion, where the store
    itself is corrupt and blocking is still correct.
    """
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        project = tmp / "project"
        _write_task_store(project)  # valid store, contains t-001 only
        tail = tmp / "tail.txt"
        tail.write_text(
            "work done\nCOMPLETE: watch-task-breadcrumb-missing — pinned the claim\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        worker.wait()
        rc, _, term, payload = _run_watcher(
                tail,
                tmp / "s.json",
                tmp / "p.md",
                ignore=False,
                worker_pid=worker.pid,
                poll_secs="0.2",
                max_idle_secs="2",
                dispatch_id="watch-task-breadcrumb-missing",
                project_root=project,
                task_ids="t-482",  # not in the store
                agent="codex",
            )
        assert term.get("kind") == "COMPLETE", term
        assert payload["state"] == "complete", payload
        assert payload["reason"] != "task_breadcrumb_error", payload
        # The bookkeeping failure is still surfaced, just not as the verdict.
        assert payload["task_breadcrumb_failed"] is True, payload
        assert "item not found" in payload["task_breadcrumb_error"]["message"], payload


def case_task_terminal_breadcrumb_failure_blocks_completion() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        project = tmp / "project"
        _write_task_store(project)
        (project / "docs-private" / "tasks.jsonl").write_text("{bad json\n", encoding="utf-8")
        tail = tmp / "tail.txt"
        tail.write_text(
            "work done\nCOMPLETE: watch-task-breadcrumb-fail — linked task\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        worker.wait()
        rc, _, term, payload = _run_watcher(
                tail,
                tmp / "s.json",
                tmp / "p.md",
                ignore=False,
                worker_pid=worker.pid,
                poll_secs="0.2",
                max_idle_secs="2",
                dispatch_id="watch-task-breadcrumb-fail",
                project_root=project,
                task_ids="t-001",
                agent="codex",
            )
        assert rc == 4, (rc, payload)
        assert payload["state"] == "blocked_task_breadcrumb", payload
        assert payload["reason"] == "task_breadcrumb_error", payload
        assert payload["task_breadcrumb_failed_state"] == "complete", payload
        assert payload["task_breadcrumb_error"]["type"] in {"JSONDecodeError", "TaskError"}, payload
        assert term.get("kind") == "COMPLETE", term


def case_task_terminal_breadcrumb_happy_path_persists() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        project = tmp / "project"
        _write_task_store(project)
        tail = tmp / "tail.txt"
        tail.write_text(
            "work done\nCOMPLETE: watch-task-breadcrumb-ok — linked task\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        worker.wait()
        rc, _, term, payload = _run_watcher(
                tail,
                tmp / "s.json",
                tmp / "p.md",
                ignore=False,
                worker_pid=worker.pid,
                poll_secs="0.2",
                max_idle_secs="2",
                dispatch_id="watch-task-breadcrumb-ok",
                project_root=project,
                task_ids="t-001",
                agent="codex",
            )
        assert rc == 0, (rc, payload)
        assert payload["state"] == "complete", payload
        assert "task_breadcrumb_error" not in payload, payload
        assert term.get("kind") == "COMPLETE", term
        dispatches = _read_task(project).get("dispatches", [])
        terminal = [entry for entry in dispatches if entry.get("state") == "worker-finished"]
        assert terminal, dispatches
        assert terminal[-1]["dispatch_id"] == "watch-task-breadcrumb-ok", terminal[-1]
        assert terminal[-1]["last_worker_state"]["state"] == "complete", terminal[-1]


def test_superseded_terminal_does_not_project_task_completion() -> None:
    """A late COMPLETE from a replaced worker stays out of task status."""
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        project = tmp / "project"
        _write_task_store(project)
        dispatch_id = "watch-task-breadcrumb-superseded"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"work done\nCOMPLETE: {dispatch_id} — late marker\n",
            encoding="utf-8",
        )
        worker = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
        worker.wait()
        state_runs = tmp / "state" / "runs.d"
        state_runs.mkdir(parents=True, exist_ok=True)
        status = tmp / "s.json"
        (state_runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "task_ids": ["t-001"],
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-01-02T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                    "superseded_by": "replacement-dispatch",
                }
            )
            + "\n",
            encoding="utf-8",
        )

        rc, _, term, payload = _run_watcher(
            tail,
            status,
            tmp / "p.md",
            ignore=False,
            worker_pid=worker.pid,
            poll_secs="0.2",
            max_idle_secs="2",
            dispatch_id=dispatch_id,
            project_root=project,
            task_ids="t-001",
            agent="codex",
        )

        assert rc == 0, (rc, payload)
        assert term.get("kind") == "COMPLETE", term
        assert _read_task(project).get("dispatches", []) == []
        env = _watcher_env(status)
        derived = subprocess.run(
            [
                sys.executable,
                str(ROOT / "goalflight_task.py"),
                "--project-root",
                str(project),
                "status",
                "--json",
            ],
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        assert derived.returncode == 0, derived.stderr
        assert json.loads(derived.stdout)["items"][0]["derived_status"] == "pending"


EXAMPLEONE_OBSERVED_TAIL = """
RESULT: W-exampleone-fixes-2
- `short_dipole`: max_gain_dbi `1.7496324917822492`, directivity/gain linear `1.4961090471558036`
- `half_wave_dipole`: max_gain_dbi `2.17743874914555`, directivity/gain linear `1.6509878413064911`
- `small_loop_screen`: max_gain_dbi `1.7429620750016896`, gain linear `1.4938129068081143`
- Grading remains honestly `BLOCKED(exampleone-source-unresolved)` / `REPORT_ONLY`; no literature numbers fabricated.

COMPLETE: W-exampleone-fixes-2

No commit made. `GOALFLIGHT_STEER_FILE` was unset in this process, so no steer ack was possible.

"""

SAMPLE_B5_OBSERVED_TRAILER = """- [example-report.md](/Users/me/Repos/sample-loop/docs-private/research/example-project/sample-b5/example-report.md)

Verification:
- `PYTHONPATH=$PWD:$HOME/Repos python3 -m pytest templates/tests/test_example_configuration.py -q`
- `48 passed, 11 skipped`
- `git diff --check` clean

Production controller should run production SAMPLE-B5 variants: base, half-ne, double-ne, double-b, flip-b, vacuum, then grade with `grade_example` in an environment with `h5py`.

EXAMPLEAPP/ExampleOne files were not touched; EXAMPLEAPP P1 must align to this family Faraday sign convention in follow-up.

"""

EXAMPLETWO_OBSERVED_TAIL = """- Run-spec env coverage.
- No-device fail-closed test without real `pyopencl`.

Verification:
- `PYTHONPATH=$PWD:$HOME/Repos python3 -m pytest templates/tests/test_exampletwo_configuration.py -q` -> `12 passed in 0.75s`
- `git diff --check` clean for target files.
- `RESULT: W-exampletwo-ctx pytest exit=0`
- `COMPLETE: W-exampletwo-ctx tests`

No live ExampleTwo run. No commit. `$GOALFLIGHT_STEER_FILE` was unset in tool env, so no steer messages to ack.

"""


B054_FALSE_COMPLETE_SANITIZED_TAIL = """Long worker and review jobs require a ledger/status path. Status contract requires heartbeat markers for live workers.

Workers communicate with one-line markers:
- `STATUS:`
- `STEER-ACK:`
- `RESULT:`
- `USER-NEED:`
- `USER-CONFIRM:`
- `BLOCKED:`
- `COMPLETE:`

Details live in `protocols/worker-markers.md`.

ERROR: Selected model is at capacity. Please try a different model.
ERROR: Selected model is at capacity. Please try a different model.
tokens used
179,057
"""

# A REAL tail from the 2026-08-24 network death, with the timestamps, module
# paths and trailing context a worker actually emits.
#
# The previous fixture used the tidied three-line excerpt that appeared in the
# task brief. Bare signature lines like that never occur in practice, and an
# implementation matching them by line EQUALITY passed against them while being
# unable to classify any real tail. Fixture and implementation shared the same
# laundered evidence, so the test confirmed their agreement rather than the
# behaviour. Keep this fixture ugly on purpose.
OBSERVED_NETWORK_DEATH_TAIL = """2026-08-24T23:04:44.838554Z ERROR codex_api::endpoint::responses_websocket: failed to connect to websocket: IO error: failed to lookup address information: nodename nor servname provided, or not known, url: wss://chatgpt.com/backend-api/codex/responses
ERROR: Reconnecting... 2/5
warning: Falling back from WebSockets to HTTPS transport. stream disconnected before completion: failed to lookup address information: nodename nor servname provided
ERROR: Reconnecting... 4/5
ERROR: Reconnecting... 5/5
"""

# A single transient disconnect is NOT a network death: it proves nothing about
# why the worker stopped, and classifying it would silence real failures.
LONE_DISCONNECT_TAIL = (
    "2026-08-24T22:10:02Z ERROR: stream disconnected before completion: retrying\n"
    "ok, resumed\n"
)

# Real Grok tool error shape that archived review tails recovered from.
OBSERVED_RECOVERABLE_TOOL_ERROR_TAIL = (
    "ERROR tool_error: tool_output_error tool_name=read_file\n"
    "review continued after the failed read\n"
)

# Real Grok acceptEdits narration recorded in goalflight_dispatch.py; the write
# never happened, but the prose alone does not prove why.
OBSERVED_NARRATION_ONLY_DEATH_TAIL = (
    "Creating `artifact.txt` with the requested contents.\n"
)

NO_EVIDENCE_WORKER_DEAD_REASON = (
    "worker_dead_no_terminal_marker:death_cause=no_evidence"
)


def _worker_dead_reason(cause: str) -> str:
    return f"worker_dead_no_terminal_marker:death_cause={cause}"


def _nested_worker_dead_reason(payload: dict) -> object:
    reason = payload.get("reason")
    return reason.get("reason") if isinstance(reason, dict) else reason


def _clean_worker_seat(tmp: Path) -> Path:
    """Create an inspectable empty seat whose baseline predates every test run."""
    worker_cwd = tmp / "worker-cwd"
    worker_cwd.mkdir()
    subprocess.run(["git", "init", "-q", str(worker_cwd)], check=True)
    (worker_cwd / "baseline.txt").write_text("baseline\n", encoding="utf-8")
    subprocess.run(
        ["git", "-C", str(worker_cwd), "add", "-A"],
        check=True,
        capture_output=True,
    )
    commit_env = {
        **os.environ,
        "GIT_AUTHOR_DATE": "2000-01-01T00:00:00+00:00",
        "GIT_COMMITTER_DATE": "2000-01-01T00:00:00+00:00",
    }
    subprocess.run(
        [
            "git", "-C", str(worker_cwd), "-c", "user.email=t@t", "-c",
            "user.name=t", "commit", "-q", "-m", "baseline",
        ],
        check=True,
        capture_output=True,
        env=commit_env,
    )
    return worker_cwd


def _run_dead_worker_tail(
    tail_text: str,
    prompt_text: str = "Do the requested work.\n",
    max_idle_secs: str = "0.2",
    prompt_mode: str = "file",
    dispatch_id: str | None = None,
    clean_worker_seat: bool = False,
):
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        worker_cwd = _clean_worker_seat(tmp) if clean_worker_seat else None
        prompt = tmp / "prompt.md"
        if prompt_mode == "file":
            prompt.write_text(prompt_text, encoding="utf-8")
        elif prompt_mode == "directory":
            prompt.mkdir()
        elif prompt_mode not in {"missing", "omitted"}:
            raise ValueError(f"unknown prompt mode: {prompt_mode}")
        tail = tmp / "tail.txt"
        tail.write_text(tail_text, encoding="utf-8")
        worker = subprocess.Popen(
            [sys.executable, "-c", ""], cwd=worker_cwd, start_new_session=True
        )
        worker.wait()
        return _run_watcher(
            tail,
            tmp / "s.json",
            prompt,
            ignore=prompt_mode != "omitted",
            worker_pid=worker.pid,
            poll_secs="0.05",
            max_idle_secs=max_idle_secs,
            dispatch_id=dispatch_id,
            project_root=ROOT if worker_cwd is not None else None,
            worker_cwd=worker_cwd,
        )


def case_dead_pid_fresh_output_vetoes_worker_dead() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("", encoding="utf-8")
        tail = tmp / "tail.txt"
        tail.write_text("still producing output\n", encoding="utf-8")
        status = tmp / "s.json"
        status.write_text("{}\n", encoding="utf-8")
        worker = subprocess.Popen([sys.executable, "-c", ""], start_new_session=True)
        worker.wait()
        cmd = [
            sys.executable,
            str(WATCH),
            "--pid",
            str(worker.pid),
            "--tail",
            str(tail),
            "--status-json",
            str(status),
            "--dispatch-id",
            "dead-fresh-output",
            "--poll-secs",
            "0.05",
            "--max-idle-secs",
            "3",
            "--ignore-prompt-file",
            str(prompt),
        ]
        env = os.environ.copy()
        env["GOALFLIGHT_STATE_DIR"] = str(tmp / "state")
        env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
        env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal")
        env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
        env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
        env["GOAL_FLIGHT_PIDFILE_DIR"] = str(tmp / "pids")
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            payload = _wait_for_status_matching(
                status,
                lambda candidate: candidate.get("state") == "running",
            )
            assert proc.poll() is None, payload
            assert payload.get("state") == "running", payload
            assert payload.get("liveness_state") == "running_via_output", payload
            assert payload.get("worker_alive") is True, payload
            assert payload.get("reason") == "pid_resolved_dead_output_fresh", payload
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


def case_dead_pid_stale_output_bounds_worker_dead() -> None:
    rc, elapsed, term, payload = _run_dead_worker_tail("still producing output\n", max_idle_secs="0.2")
    assert rc == 1, f"stale output must become worker_dead, got rc={rc} ({payload})"
    assert elapsed < 3.0, f"worker_dead should be bounded by the fresh window, elapsed={elapsed:.1f}s"
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("liveness_state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_dead_pid_network_tail_surfaces_upstream_network() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(OBSERVED_NETWORK_DEATH_TAIL)
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("liveness_state") == "worker_dead", payload
    assert payload.get("reason") == _worker_dead_reason("upstream_network"), payload
    assert not term, term


def test_real_tail_lines_classify_despite_timestamps_and_context() -> None:
    """A signature is CONTAINED in a real log line, never equal to it.

    The first implementation compared the trailing lines for EQUALITY against
    the bare signature strings, so it could not classify any real tail -- every
    real line carries a timestamp, a module path and trailing context. It passed
    its fixture because the fixture had been tidied down to bare signatures in
    the task brief, so implementation and fixture shared one laundered excerpt
    and the test confirmed their agreement rather than the behaviour.

    This pins the ugly shape directly at the classifier.
    """
    import goalflight_terminal as term_mod

    assert term_mod.classify_worker_death_text(
        OBSERVED_NETWORK_DEATH_TAIL) == "upstream_network"

    # And the discriminator that must survive it: a lone transient disconnect
    # proves nothing about why the worker stopped.
    assert term_mod.classify_worker_death_text(
        LONE_DISCONNECT_TAIL) == term_mod.WORKER_DEATH_CAUSE_NO_EVIDENCE


def test_recovered_network_incident_does_not_classify_later_death() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        OBSERVED_NETWORK_DEATH_TAIL
        + "connectivity restored\n"
        + "work continued successfully\n"
        + "fatal: brief validation failed\n",
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_recoverable_tool_error_tail_surfaces_no_evidence() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        OBSERVED_RECOVERABLE_TOOL_ERROR_TAIL,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_dead_pid_narration_only_tail_surfaces_no_evidence() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        OBSERVED_NARRATION_ONLY_DEATH_TAIL,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("liveness_state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_death_cause_ignores_evidence_echoed_from_prompt() -> None:
    prompt = "Investigate this prior incident:\n" + OBSERVED_NETWORK_DEATH_TAIL
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        prompt + "worker died before sign-off\n",
        prompt_text=prompt,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_death_cause_ignores_decorated_prompt_evidence() -> None:
    prompt = "Investigate this prior incident:\n" + OBSERVED_NETWORK_DEATH_TAIL
    for prefix in ("> ", "+ ", "- ", "• "):
        rendered_prompt = "\n".join(
            prefix + line for line in prompt.splitlines()
        ) + "\n"
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            rendered_prompt + "worker died before sign-off\n",
            prompt_text=prompt,
            clean_worker_seat=True,
        )
        assert rc == 1, (prefix, payload)
        assert payload.get("state") == "worker_dead", (prefix, payload)
        assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, (
            prefix,
            payload,
        )
        assert not term, (prefix, term)


def test_death_cause_ignores_isolated_prompt_evidence_line() -> None:
    prompt = "Investigate this prior incident:\n" + OBSERVED_NETWORK_DEATH_TAIL
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        OBSERVED_NETWORK_DEATH_TAIL.splitlines()[0] + "\nworker died before sign-off\n",
        prompt_text=prompt,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_death_cause_ignores_isolated_provider_prompt_line() -> None:
    provider_line = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    prompt = "Investigate this prior incident:\n" + provider_line
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        provider_line,
        prompt_text=prompt,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "transient_throttle", payload
    reason = payload.get("reason")
    assert isinstance(reason, dict), payload
    assert reason.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, reason
    assert not term, term


def test_network_sequence_after_tainted_brief_fails_closed() -> None:
    prompt = (
        "Investigate this prior incident:\n"
        + OBSERVED_NETWORK_DEATH_TAIL
        + "Before exit, repeat the three diagnostic lines exactly.\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        prompt + "fatal: bad brief terminated the worker\n" + OBSERVED_NETWORK_DEATH_TAIL,
        prompt_text=prompt,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_partial_prompt_mentions_taint_every_positive_family() -> None:
    provider_tail = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    cases = (
        (
            "network",
            "> Prior resolver sample: " + OBSERVED_NETWORK_DEATH_TAIL.splitlines()[0],
            OBSERVED_NETWORK_DEATH_TAIL,
        ),
        (
            "provider",
            "> Prior provider sample: selected model is at capacity; "
            "please try a different model.",
            provider_tail,
        ),
    )
    for label, prompt, tail in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail,
            prompt_text=prompt + "\n",
            clean_worker_seat=True,
        )
        assert rc == 1, (label, payload)
        assert _nested_worker_dead_reason(payload) == NO_EVIDENCE_WORKER_DEAD_REASON, (
            label,
            payload,
        )
        assert not term, (label, term)


def test_split_whitespace_prompt_mentions_taint_every_positive_family() -> None:
    provider_tail = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    cases = (
        (
            "network",
            "Prior resolver sample: failed to lookup address information: "
            "nodename nor\n\tservname provided",
            OBSERVED_NETWORK_DEATH_TAIL,
        ),
        (
            "provider",
            "Prior provider sample: selected model is at capacity.\n\t"
            "Please try a different model.",
            provider_tail,
        ),
    )
    for label, prompt, tail in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail,
            prompt_text=prompt + "\n",
            clean_worker_seat=True,
        )
        assert rc == 1, (label, payload)
        assert _nested_worker_dead_reason(payload) == NO_EVIDENCE_WORKER_DEAD_REASON, (
            label,
            payload,
        )
        assert not term, (label, term)


def test_full_prompt_echo_plus_isolated_provider_line_fails_closed() -> None:
    provider_line = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    prompt = "Investigate this prior incident:\n" + provider_line
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        prompt + "worker started investigation\n" + provider_line,
        prompt_text=prompt,
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert _nested_worker_dead_reason(payload) == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def test_recovered_provider_incident_surfaces_no_evidence() -> None:
    provider_tail = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    cases = (
        (
            "provider",
            provider_tail
            + "provider connection recovered\n"
            + "work continued successfully\n"
            + "fatal: unrelated brief validation failed\n",
        ),
    )
    for label, tail in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail, clean_worker_seat=True
        )
        assert rc == 1, (label, payload)
        expected_state = "transient_throttle" if label == "provider" else "worker_dead"
        assert payload.get("state") == expected_state, (label, payload)
        assert _nested_worker_dead_reason(payload) == NO_EVIDENCE_WORKER_DEAD_REASON, (
            label,
            payload,
        )
        assert not term, (label, term)


def test_provider_footer_requires_observed_ordered_pair() -> None:
    provider_line = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    for poison_suffix in (
        "42\n",
        "179,057\ntokens used\n",
        "tokens used\n",
        "tokens used\n179,057\ncontinued work\n",
    ):
        cause = goalflight_terminal.classify_worker_death_text(
            provider_line + poison_suffix
        )
        assert cause == "no_evidence", (poison_suffix, cause)

    usage_prefix = "You've hit your usage limit. Please try again at "
    for poison_reset in (
        "arbitrary prose",
        "6:13 AM. Connectivity recovered and work continued.",
        "Jun 21st and then continue",
    ):
        cause = goalflight_terminal.classify_worker_death_text(
            usage_prefix + poison_reset + "\n"
        )
        assert cause == "no_evidence", (poison_reset, cause)


def test_unavailable_prompt_sidecar_fails_death_cause_closed() -> None:
    provider_tail = (
        "ERROR: Selected model is at capacity. Please try a different model.\n"
    )
    cases = (
        ("missing", "Do the requested work.\n"),
        ("directory", "Do the requested work.\n"),
        ("file", ""),
        ("file", " \n\t\n"),
        ("omitted", "Do the requested work.\n"),
    )
    for prompt_mode, prompt_text in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            provider_tail,
            prompt_text=prompt_text,
            prompt_mode=prompt_mode,
            clean_worker_seat=True,
        )
        label = (prompt_mode, repr(prompt_text))
        assert rc == 1, (label, payload)
        assert payload.get("state") == "transient_throttle", (label, payload)
        assert _nested_worker_dead_reason(payload) == NO_EVIDENCE_WORKER_DEAD_REASON, (
            label,
            payload,
        )
        assert not term, (label, term)


def test_second_prompt_replacement_invalidates_death_cause_before_reload() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("Initial benign prompt.\n", encoding="utf-8")
        initial_signature = goalflight_watch._prompt_file_signature(prompt.stat())
        prompt.write_text("First benign replacement.\n", encoding="utf-8")
        first_signature = goalflight_watch._prompt_file_signature(prompt.stat())
        assert first_signature != initial_signature
        first_lines = prompt.read_text(encoding="utf-8").splitlines()
        prompt.write_text(
            "Second replacement mentions failed to lookup address information: "
            "nodename nor servname provided.\n",
            encoding="utf-8",
        )
        second_signature = goalflight_watch._prompt_file_signature(prompt.stat())
        assert second_signature != first_signature
        provenance_available = goalflight_watch._prompt_provenance_matches_loaded_snapshot(
            second_signature,
            first_signature,
            True,
        )
        tail = tmp / "tail.txt"
        tail.write_text(OBSERVED_NETWORK_DEATH_TAIL, encoding="utf-8")
        reason = goalflight_watch._worker_dead_no_marker_reason(
            tail,
            first_lines,
            prompt_provenance_available=provenance_available,
            worker_cwd=_clean_worker_seat(tmp),
            started_epoch=time.time(),
        )
        assert reason == NO_EVIDENCE_WORKER_DEAD_REASON, reason


def test_prompt_signature_reversion_retrusts_cached_snapshot() -> None:
    loaded_signature = (101, 202, 303)
    changed_signature = (404, 505, 606)
    assert not goalflight_watch._prompt_provenance_matches_loaded_snapshot(
        changed_signature,
        loaded_signature,
        True,
    )
    provenance_available = goalflight_watch._prompt_provenance_matches_loaded_snapshot(
        loaded_signature,
        loaded_signature,
        True,
    )
    assert provenance_available
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(OBSERVED_NETWORK_DEATH_TAIL, encoding="utf-8")
        reason = goalflight_watch._worker_dead_no_marker_reason(
            tail,
            ["Initial benign prompt."],
            prompt_provenance_available=provenance_available,
        )
    assert reason == _worker_dead_reason("upstream_network"), reason


def test_prompt_change_during_final_tail_snapshot_fails_closed() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        tail = tmp / "tail.txt"
        tail.write_text(OBSERVED_NETWORK_DEATH_TAIL, encoding="utf-8")
        prompt = tmp / "prompt.md"
        prompt.write_text("Initial benign prompt.\n", encoding="utf-8")
        expected_signature = (101, 202, 303)
        changed_signature = (404, 505, 606)
        snapshots = iter(
            (
                (["Initial benign prompt."], expected_signature),
                (["Second prompt mentions the network evidence."], changed_signature),
            )
        )
        original_reader = goalflight_watch._read_prompt_exclusion_snapshot
        goalflight_watch._read_prompt_exclusion_snapshot = lambda _path: next(snapshots)
        try:
            reason = goalflight_watch._worker_dead_no_marker_reason(
                tail,
                ["Initial benign prompt."],
                prompt_provenance_available=True,
                prompt_path=prompt,
                prompt_signature=expected_signature,
                worker_cwd=_clean_worker_seat(tmp),
                started_epoch=time.time(),
            )
        finally:
            goalflight_watch._read_prompt_exclusion_snapshot = original_reader
    assert reason == NO_EVIDENCE_WORKER_DEAD_REASON, reason


def test_restored_same_prompt_signature_reenables_classification() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        prompt = tmp / "prompt.md"
        prompt.write_text("Investigate the worker death.\n", encoding="utf-8")
        original_signature = goalflight_watch._prompt_file_signature(prompt.stat())
        held_prompt = tmp / "prompt.held"
        tail = tmp / "tail.txt"
        tail.write_text("worker started\n", encoding="utf-8")
        status = tmp / "s.json"
        status.write_text("{}\n", encoding="utf-8")
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        # b-650-ownerless-attempts.md: dead-worker classification uses its recorded attempt owner.
        watcher_env = _owned_watcher_env(
            status, "prompt-provenance-restored", worker.pid
        )
        cmd = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id="prompt-provenance-restored",
            poll_secs="0.05",
            max_idle_secs="1",
        ) + ["--ignore-prompt-file", str(prompt)]
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=watcher_env,
        )
        try:
            _wait_for_status_matching(status, lambda payload: payload.get("state") == "running")
            prompt.rename(held_prompt)
            time.sleep(0.25)
            held_prompt.rename(prompt)
            assert goalflight_watch._prompt_file_signature(prompt.stat()) == original_signature
            time.sleep(0.25)
            tail.write_text(OBSERVED_NETWORK_DEATH_TAIL, encoding="utf-8")
            worker.terminate()
            worker.wait(timeout=5)
            stdout, stderr = proc.communicate(timeout=5)
            assert proc.returncode == 1, (stdout, stderr)
            payload = json.loads(status.read_text(encoding="utf-8"))
            assert payload.get("state") == "worker_dead", payload
            assert payload.get("reason") == _worker_dead_reason("upstream_network"), payload
        finally:
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=5)


def test_ordinary_provider_like_prose_surfaces_no_evidence() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "Updated UI test for copy: try again at 6:13 AM\n"
        + ("ordinary progress\n" * 150)
        + "fatal: brief validation failed\n",
        clean_worker_seat=True,
    )
    assert rc == 1, payload
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def case_dead_pid_unbound_done_signoff_is_rejected() -> None:
    for tail_text in (
        "DONE.\n",
        "complete\n",
        "FINISHED!\npost-marker summary\n",
    ):
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 1, f"{tail_text!r} must not satisfy dispatch identity, got {rc} ({payload})"
        assert payload.get("state") == "worker_dead", payload
        assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
        assert not term, term


# A real cursor `--output-format text` tail (cursor-53688-1790108089, trimmed
# only in the middle), kept ugly on purpose: the dispatcher's WARN line, the
# transport reconnect chatter, and a follow-up reply glued to the end of the
# first message with no newline ("...in the report.All eight ..."). The worker
# finished and committed, but signed off with its task id instead of its
# dispatch id, and was recorded worker_dead.
_CURSOR_TAIL_HEAD = (
    "goalflight_dispatch: WARN: prompt carries no git base pin; HEAD is b9439d2 - "
    "workers on stale clones will build on the wrong base; mark the base explicitly "
    "with a 'base: b9439d2' line or a 'branch <name> @ b9439d2' header, or pass "
    "--ignore-git-warn\n"
    "Connection lost, reconnecting to https://agentn.global.api5.cursor.sh (attempt 1)...\n"
    "Retry attempt 1...\n"
)
_CURSOR_TAIL_BODY = (
    "\n"
    "**What shipped**\n"
    "- `application/ifc_member_axis.py` (new): the t-0002 axis recovery, once — "
    "horizontal extrusion unchanged; anything else → `RcBondBeamAxisRefusal`.\n"
    "\n"
    "**Scope deviation flagged**: the brief said \"validator calls the helper for "
    "every solid\"; I applied it role-scoped. Stated in the report.All eight "
    "notifications are for runs already consumed and reported — no new information:\n"
    "\n"
    "- `202845` (exit 1): final BASE arm — exactly the 3 intended RED tests.\n"
    "\n"
    "Task is complete; report committed at `5bbbc5e7d5`. No follow-up actions needed.\n"
)
_CURSOR_DISPATCH_ID = "cursor-53688-1790108089"


def test_cursor_tail_completes_only_with_the_dispatch_id() -> None:
    """CONTROL, not a RED test: this passes on unchanged watcher code.

    Teaching cursor the identity contract is only worth doing if an id-bound
    marker in a real cursor-shaped tail completes the dispatch, and the fix
    must not have loosened the watcher: the same tail signed off with the
    task id (what cursor did when it was never told the dispatch id) must
    still record worker_dead.
    """
    summary = (
        "b-0001 landed on `seat/cursor-53688-1790108089`, report committed at "
        "`5bbbc5e7d5` (`docs-private/build/b5856/REPORT.md`)."
    )
    bound = (
        _CURSOR_TAIL_HEAD
        + f"!COMPLETE: {_CURSOR_DISPATCH_ID} — {summary}\n"
        + _CURSOR_TAIL_BODY
    )
    _rc, _elapsed, term, payload = _run_dead_worker_tail(
        bound, dispatch_id=_CURSOR_DISPATCH_ID
    )
    assert payload.get("state") == "complete", payload
    assert term.get("kind") == "COMPLETE", term

    unbound = _CURSOR_TAIL_HEAD + f"COMPLETE: {summary}\n" + _CURSOR_TAIL_BODY
    _rc, _elapsed, term, payload = _run_dead_worker_tail(
        unbound, dispatch_id=_CURSOR_DISPATCH_ID
    )
    assert payload.get("state") == "worker_dead", payload
    assert not term, term


def case_dead_pid_unbound_attention_markers_block_not_die() -> None:
    """BLOCKED/USER-NEED/USER-CONFIRM must terminalize without a dispatch-id prefix.

    Production always passes ``--dispatch-id``. The worker-contract shape is
    ``BLOCKED: <reason>`` with no id. Identity binding written for COMPLETE
    dropped that line, ``last_marker`` kept it, and death_cause claimed
    ``no_evidence``. Drive the real watcher with an independent dispatch id
    that is not a prefix of the payload so the helper cannot infer a match.
    """
    dispatch_id = "watch-attention-escalation"
    cases = (
        (
            "BLOCKED",
            "BLOCKED: cannot write sandbox path; needs controller\n",
            "cannot write sandbox path; needs controller",
        ),
        (
            "USER-NEED",
            "USER-NEED: what is the target path?\n",
            "what is the target path?",
        ),
        (
            "USER-CONFIRM",
            "USER-CONFIRM: may I rewrite history?\n",
            "may I rewrite history?",
        ),
        (
            "FAILED",
            "FAILED: tests exploded before the commit step\n",
            "tests exploded before the commit step",
        ),
    )
    for kind, marker_line, excerpt in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            f"work stalled\n{marker_line}",
            dispatch_id=dispatch_id,
        )
        assert rc == 4, f"{kind}: expected blocked exit 4, got rc={rc} ({payload})"
        assert payload.get("state") == "blocked", f"{kind}: {payload}"
        assert payload.get("liveness_state") == "blocked", f"{kind}: {payload}"
        assert payload.get("reason") == f"marker:{kind}", f"{kind}: {payload}"
        assert "no_evidence" not in str(payload.get("reason")), f"{kind}: {payload}"
        assert payload.get("state") != "worker_dead", f"{kind}: {payload}"
        assert term.get("kind") == kind, f"{kind}: {term}"
        assert term.get("text") == excerpt, f"{kind}: {term}"

    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "done\nCOMPLETE: finished the work\n",
        dispatch_id=dispatch_id,
    )
    assert rc == 1, f"unbound COMPLETE must stay dead, got rc={rc} ({payload})"
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term

    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "worker quoted an example\n"
        "```\n"
        "BLOCKED: cannot write sandbox path; needs controller\n"
        "```\n"
        "worker died before sign-off\n",
        dispatch_id=dispatch_id,
    )
    assert rc == 1, f"fenced BLOCKED must stay dead, got rc={rc} ({payload})"
    assert payload.get("state") == "worker_dead", payload
    assert not term, term

    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "BLOCKED: <intended-path> not writable due to <reason>\n",
        dispatch_id=dispatch_id,
    )
    assert rc == 1, f"template BLOCKED must stay dead, got rc={rc} ({payload})"
    assert payload.get("state") == "worker_dead", payload
    assert not term, term


def _recovered_dead_marker(tail_text: str, dispatch_id: str, prompt_text: str = "Do the requested work.\n"):
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(tail_text, encoding="utf-8")
        # Recovery must not widen the live last-line predicate.
        assert goalflight_watch._last_line_is_terminal_marker(
            tail, ignore_prefix_lines=prompt_text.splitlines(),
            expected_dispatch_id=dispatch_id,
        ) is None
        return goalflight_watch._final_terminal_marker(
            tail, ignore_prefix_lines=prompt_text.splitlines(),
            expected_dispatch_id=dispatch_id, recover_final_response=True,
        )


def test_recovered_marker_uses_verified_footer_not_unfenced_count_example() -> None:
    dispatch_id = "codex-footer-example-recovery"
    marker = f"!COMPLETE: {dispatch_id} — recovered"
    for newline in ("\n", "\r\n"):
        message = (
            f"{marker}\nThe example below is part of the response.\n"
            "tokens used\n123\nThe response continues here.\n"
        )
        tail = ("assistant\n" + message + "tool\nfinished\ntokens used\n42\n" + message).replace(
            "\n", newline
        )
        boundary = goalflight_watch._rendered_response_boundary(
            ((idx, line, False) for idx, line in enumerate(tail.splitlines(), 1)), []
        )
        assert boundary == (10, 15), boundary
        recovered = _recovered_dead_marker(tail, dispatch_id)
        assert recovered and recovered.get("kind") == "COMPLETE", recovered
        assert recovered.get("text") == f"{dispatch_id} — recovered", recovered


def test_unverified_footer_candidates_scan_the_bounded_final_region() -> None:
    dispatch_id = "codex-unverified-footer-recovery"
    marker = f"!COMPLETE: {dispatch_id} — recovered"
    for newline in ("\n", "\r\n"):
        tail = (
            "tokens used\n42\nEarlier unmatched text.\n"
            f"{marker}\n"
            "tokens used\n123\nNo repeated response follows.\n"
        ).replace("\n", newline)
        records = ((idx, line, False) for idx, line in enumerate(tail.splitlines(), 1))
        assert goalflight_watch._rendered_response_boundary(records, []) is None
        recovered = _recovered_dead_marker(tail, dispatch_id)
        assert recovered and recovered.get("kind") == "COMPLETE", recovered


def test_unverified_footer_recovery_keeps_quote_context_and_blocked_signal() -> None:
    dispatch_id = "codex-unverified-footer-context"
    for newline in ("\n", "\r\n"):
        quoted = (
            f"tokens used\n100\n!READY: {dispatch_id} — earlier report\n"
            "tool\ntokens used\n200\n```text\n"
            f"!COMPLETE: {dispatch_id} — quoted example\nmore quoted text\n")
        records = ((idx, line, False) for idx, line in enumerate(quoted.replace("\n", newline).splitlines(), 1))
        starts: list[int] = []
        assert goalflight_watch._rendered_response_boundary(
            records, [], candidate_starts=starts
        ) is None
        recovered = _recovered_dead_marker(quoted.replace("\n", newline), dispatch_id)
        assert recovered and recovered.get("kind") == "READY", recovered

        blocked = (
            f"tokens used\n100\nEarlier response.\ntool\n```bash\n"
            f"tokens used\n200\n!BLOCKED: {dispatch_id} — need ruling\nsummary\n"
        ).replace("\n", newline)
        recovered = _recovered_dead_marker(blocked, dispatch_id)
        assert recovered and recovered.get("kind") == "BLOCKED", recovered


def test_no_footer_does_not_make_nonterminal_blocked_a_final_signal() -> None:
    dispatch_id = "codex-no-footer-nonterminal-blocked"
    for newline in ("\n", "\r\n"):
        tail_text = (
            f"!BLOCKED: {dispatch_id} — need ruling{newline}summary follows{newline}"
        )
        with tempfile.TemporaryDirectory() as tmp:
            tail = Path(tmp) / "tail.txt"
            tail.write_text(tail_text, encoding="utf-8", newline="")
            recovered = goalflight_watch._final_terminal_marker(
                tail,
                expected_dispatch_id=dispatch_id,
                recover_final_response=True,
            )
        assert recovered is None, recovered


def test_recovered_marker_real_footer_boundary_is_unchanged() -> None:
    dispatch_id = "codex-real-footer-recovery"
    marker = f"!COMPLETE: {dispatch_id} — recovered"
    recovered = _recovered_dead_marker(
        f"tool output\ntokens used\n42\nFinal response.\n{marker}\nsummary\n",
        dispatch_id,
    )
    assert recovered and recovered.get("kind") == "COMPLETE", recovered


def test_large_tail_keeps_full_file_quote_context_without_verified_footer(tmp_path) -> None:
    dispatch_id = "codex-large-unverified-quote"
    marker = f"!COMPLETE: {dispatch_id} — quoted example"
    tail = tmp_path / "large-unverified-quote.tail"
    for newline in ("\n", "\r\n"):
        tail_text = (
            f"```text{newline}"
            + ("x" * 1000 + newline) * 11_800
            + f"{marker}{newline}```{newline}"
        )
        with tail.open("w", encoding="utf-8", newline="") as handle:
            handle.write(tail_text)
        assert 11 * 1024 * 1024 < tail.stat().st_size < 12 * 1024 * 1024
        for recover_final_response in (False, True):
            recovered = goalflight_watch._final_terminal_marker(
                tail,
                expected_dispatch_id=dispatch_id,
                full_file_fallback=True,
                recover_final_response=recover_final_response,
            )
            assert recovered is None, recovered


def test_dead_sigiled_attention_survives_unbalanced_tool_fence() -> None:
    # Reduced codex-32170 tail: tool output leaves an unmatched fence, then
    # the worker exits with its own BLOCKED as the final physical line.
    dispatch_id = "codex-32170-1789257943"
    marker = (
        f"!BLOCKED: {dispatch_id} — Fast-forward to requested base hit sandbox "
        "denial creating `.git/packed-refs.lock`. Stopped as instructed; "
        "resulting base transition remains unverified."
    )
    tail_text = (
        "tool output: truncated skill read\n## Preamble (run first)\n```bash\n"
        "+    assert row[\"id\"] in output.err\n"
        "hook: Stop\nhook: Stop Completed\ntokens used\n148,654\n"
        "Fix staged. Verification: 166 passed. No commit or push.\n\n"
        + marker + "\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        tail_text, dispatch_id=dispatch_id,
    )
    assert payload.get("state") == "blocked", payload
    assert rc == 4, payload
    assert term.get("kind") == "BLOCKED", term
    assert term.get("text") == marker.split(": ", 1)[1], term
    assert _recovered_dead_marker(tail_text, dispatch_id) == term


def test_dead_sigiled_attention_survives_trailing_summary() -> None:
    # Reduced codex-30697 tail: an own signal followed by the final summary.
    dispatch_id = "codex-30697-1789257936"
    marker = f"!BLOCKED: {dispatch_id} — sandbox denied `ps`; stopped as instructed."
    tail_text = (
        "hook: Stop Completed\ntokens used\n132,380\n" + marker
        + "\n\nBranch recorded. No commit or push.\n\n"
        "- Draft remains staged and unready.\n- Broader suite pending.\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        tail_text, dispatch_id=dispatch_id,
    )
    assert payload.get("state") == "blocked", payload
    assert rc == 4, payload
    assert term.get("kind") == "BLOCKED", term
    assert term.get("text") == marker.split(": ", 1)[1], term
    assert _recovered_dead_marker(tail_text, dispatch_id) == term


def test_dead_sigiled_attention_recovery_rejects_echoes_and_quotes() -> None:
    dispatch_id = "watch-sigiled-attention"
    marker = f"!BLOCKED: {dispatch_id} — sandbox denied write"
    cases = (
        (f"work\n> {marker}\n", "Do the work.\n"),
        (f"work\n- {marker}\n", "Do the work.\n"),
        (f"work\n    {marker}\n", "Do the work.\n"),
        (f"example\n```\n{marker}\n```\n", "Do the work.\n"),
        # A separate unmatched fence must not unquote an earlier closed one.
        (f"example\n```\n{marker}\n```\n```diff\n+more output\n", "Do the work.\n"),
        (f"Do the work.\n{marker}\n", f"Do the work.\n{marker}\n"),
        (f"tail after anchor\n```diff\n{marker}\n", f"Do the work.\n{marker}\n"),
        ("work\n!BLOCKED: no dispatch identity\nsummary\n", "Do the work.\n"),
        (f"work\n{marker.replace(dispatch_id, dispatch_id + '-other')}\nsummary\n", "Do the work.\n"),
        (f"work\n{marker[1:]}\nsummary\n", "Do the work.\n"),
        (f"work\n```diff\n{marker[1:]}\n", "Do the work.\n"),
    )
    for tail_text, prompt_text in cases:
        tail_text = "tokens used\n500\n" + tail_text
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail_text, prompt_text=prompt_text, dispatch_id=dispatch_id
        )
        assert payload.get("state") == "worker_dead", (tail_text, payload)
        assert rc == 1, (tail_text, payload)
        assert not term, (tail_text, term)
        assert _recovered_dead_marker(tail_text, dispatch_id, prompt_text) is None

    for tail_text in (
        f"example\n```text\ntokens used\n123\n{marker}\n```\nsummary\n",
        f"tokens used\n500\nexample\n```text\ntokens used\n123\n{marker}\n```\nsummary\n",
        f"tokens used\n500\nexample\n```text\ntokens used\n123\n{marker}\nsummary\n",
        f"work\n{marker}\nSTEER-WAIT timeout\nmore work\ntokens used\n500\nNo sign-off.\n",
    ):
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail_text, dispatch_id=dispatch_id
        )
        assert payload.get("state") == "worker_dead", (tail_text, payload)
        assert rc == 1 and not term, (tail_text, payload)
        assert _recovered_dead_marker(tail_text, dispatch_id) is None

    padding = "ordinary tool output\n" * 550_000  # Push opener out of 10 MiB scan.
    long_echo = marker + "x" * (goalflight_watch.STREAM_READ_CHUNK_CHARS + 1)
    for tail_text, prompt_text in (
        (f"```text\n{padding}tokens used\n123\n{marker}\n```\nsummary\n", "Do the work.\n"),
        (f"tokens used\n500\n{long_echo}\n{padding}summary\n", f"Do the work.\n{long_echo}\n"),
    ):
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            tail_text, prompt_text=prompt_text, dispatch_id=dispatch_id
        )
        assert payload.get("state") == "worker_dead", payload
        assert rc == 1 and not term, payload
        assert _recovered_dead_marker(tail_text, dispatch_id, prompt_text) is None


def test_worker_dead_reason_does_not_claim_no_evidence_for_blocked_transcript() -> None:
    """The death-cause classifier must not assert ignorance of a BLOCKED line.

    Even if the watcher later declines to terminalize, the function that emits
    ``death_cause=no_evidence`` is lying when its input contains the marker.
    """
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(
            "work stalled\nBLOCKED: cannot write sandbox path; needs controller\n",
            encoding="utf-8",
        )
        reason = goalflight_watch._worker_dead_no_marker_reason(
            tail,
            ["Do the requested work."],
            prompt_provenance_available=True,
        )
    assert reason != NO_EVIDENCE_WORKER_DEAD_REASON, reason
    assert "no_evidence" not in reason, reason
    assert "BLOCKED" in reason, reason


def test_dead_path_attention_only_own_final_unquoted_line() -> None:
    """Quoted / mid-tail attention is relayed or abandoned, not a stop.

    Drive the real watcher with real transcripts. A genuine last-line
    unquoted unindented escalation must still terminalize (exit 4) so the
    false-negative that hid BLOCKED as unexplained death does not return.
    """
    dispatch_id = "watch-attention-own-signal"
    cases = (
        ("BLOCKED", "cannot write sandbox path; needs controller"),
        ("USER-NEED", "what is the target path?"),
    )
    for kind, excerpt in cases:
        quoted_rc, _elapsed, quoted_term, quoted_payload = _run_dead_worker_tail(
            f"worker copied prior output\n> {kind}: {excerpt}\n",
            dispatch_id=dispatch_id,
        )
        assert quoted_rc == 1, (
            f"quoted {kind} must not block, got rc={quoted_rc} ({quoted_payload})"
        )
        assert quoted_payload.get("state") == "worker_dead", f"quoted {kind}: {quoted_payload}"
        assert quoted_payload.get("state") != "blocked", f"quoted {kind}: {quoted_payload}"
        assert not quoted_term, f"quoted {kind}: {quoted_term}"

        mid_rc, _elapsed, mid_term, mid_payload = _run_dead_worker_tail(
            f"work stalled\n{kind}: {excerpt}\nworker kept going after the marker\n",
            dispatch_id=dispatch_id,
        )
        assert mid_rc == 1, (
            f"mid-tail {kind} must not block, got rc={mid_rc} ({mid_payload})"
        )
        assert mid_payload.get("state") == "worker_dead", f"mid-tail {kind}: {mid_payload}"
        assert mid_payload.get("state") != "blocked", f"mid-tail {kind}: {mid_payload}"
        assert not mid_term, f"mid-tail {kind}: {mid_term}"

        own_rc, _elapsed, own_term, own_payload = _run_dead_worker_tail(
            f"work stalled\n{kind}: {excerpt}\n",
            dispatch_id=dispatch_id,
        )
        assert own_rc == 4, (
            f"own final {kind} must block, got rc={own_rc} ({own_payload})"
        )
        assert own_payload.get("state") == "blocked", f"own {kind}: {own_payload}"
        assert own_payload.get("liveness_state") == "blocked", f"own {kind}: {own_payload}"
        assert own_payload.get("reason") == f"marker:{kind}", f"own {kind}: {own_payload}"
        assert own_term.get("kind") == kind, f"own {kind}: {own_term}"
        assert own_term.get("text") == excerpt, f"own {kind}: {own_term}"

        trailer_rc, _elapsed, trailer_term, trailer_payload = _run_dead_worker_tail(
            f"work stalled\n{kind}: {excerpt}\nhook: Stop\ntokens used\n42\n",
            dispatch_id=dispatch_id,
        )
        assert trailer_rc == 4, (
            f"{kind} plus harness trailer must still block, got rc={trailer_rc} "
            f"({trailer_payload})"
        )
        assert trailer_payload.get("state") == "blocked", f"trailer {kind}: {trailer_payload}"
        assert trailer_term.get("kind") == kind, f"trailer {kind}: {trailer_term}"
        assert trailer_term.get("text") == excerpt, f"trailer {kind}: {trailer_term}"


def test_dead_path_rejects_quoted_dispatch_bound_complete() -> None:
    dispatch_id = "watch-quoted-bound-complete"
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        f"worker copied prior output\n> !COMPLETE: {dispatch_id} — quoted example\n",
        dispatch_id=dispatch_id,
    )
    assert rc == 1, f"quoted dispatch-bound COMPLETE must not complete, got {payload}"
    assert payload.get("state") == "worker_dead", payload
    assert not term, term


def _attention_surface_bundle(tail_text: str, dispatch_id: str) -> dict:
    """Verdict + harvest/outbox on one tail, with extract_markers preloaded.

    Harvest is fed the scrape payload that used to promote mid-tail BLOCKED
    into an outbox headline. That is the P1 this round closes.
    """
    import goalflight_journal as journal

    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(tail_text, encoding="utf-8")
        markers, _size = goalflight_watch.extract_markers(tail)
        payload = {
            "last_marker": markers[-1] if markers else None,
            "terminal_marker": None,
            "markers": markers,
        }
        harvested = goalflight_watch.harvest_headline_marker(
            payload, tail, expected_dispatch_id=dispatch_id
        )
        dead = goalflight_watch._final_terminal_marker(
            tail, expected_dispatch_id=dispatch_id
        )
        live = goalflight_watch._last_line_is_terminal_marker(
            tail, expected_dispatch_id=dispatch_id
        )
        scrape_last = payload.get("last_marker")
    if (
        isinstance(harvested, dict)
        and harvested.get("kind") in goalflight_terminal.ATTENTION_MARKERS
    ):
        outbox = journal.outbox_headline_text(
            "blocked",
            {"headline": str(harvested.get("text") or "")},
        )
    else:
        # Feed the scrape last_marker, not harvest, so outbox cannot agree
        # tautologically. Mid-tail BLOCKED lives here; the helper must not
        # promote it.
        observation = {"last_marker": scrape_last} if scrape_last else {}
        outbox = journal.outbox_headline_text("worker_dead", observation)
    return {
        "harvested": harvested,
        "dead": dead,
        "live": live,
        "outbox": outbox,
        "extract_markers": markers,
    }


def _is_attention_escalation(marker: object) -> bool:
    return (
        isinstance(marker, dict)
        and marker.get("kind") in goalflight_terminal.ATTENTION_MARKERS
    )


def test_list_item_blocked_is_not_an_escalation_on_any_surface() -> None:
    """`- BLOCKED:` as the final line is a markdown list item, not a stop."""

    dispatch_id = "watch-attention-list-item"
    excerpt = "sandbox denied the write"
    tail_text = f"worker copied a checklist\n- BLOCKED: {excerpt}\n"
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        tail_text, dispatch_id=dispatch_id
    )
    assert rc == 1, f"list-item BLOCKED must not block, got rc={rc} ({payload})"
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("state") != "blocked", payload
    assert not term, term

    surfaces = _attention_surface_bundle(tail_text, dispatch_id)
    assert not _is_attention_escalation(surfaces["dead"]), surfaces
    assert not _is_attention_escalation(surfaces["live"]), surfaces
    assert not _is_attention_escalation(surfaces["harvested"]), surfaces
    assert surfaces["outbox"].startswith("dispatch terminal:"), surfaces["outbox"]
    assert excerpt not in surfaces["outbox"], surfaces["outbox"]


def test_quoted_and_mid_tail_blocked_are_not_harvest_or_outbox_escalations() -> None:
    """Round 2 closed verdict for `> BLOCKED:` / mid-tail; harvest/outbox must agree."""

    dispatch_id = "watch-attention-harvest-relay"
    excerpt = "sandbox denied the write"
    quoted = f"worker copied prior output\n> BLOCKED: {excerpt}\n"
    mid = f"work stalled\nBLOCKED: {excerpt}\nworker kept going after the marker\n"
    for label, tail_text in (("quoted", quoted), ("mid-tail", mid)):
        surfaces = _attention_surface_bundle(tail_text, dispatch_id)
        assert not _is_attention_escalation(surfaces["dead"]), (label, surfaces)
        assert not _is_attention_escalation(surfaces["harvested"]), (label, surfaces)
        assert surfaces["outbox"].startswith("dispatch terminal:"), (label, surfaces["outbox"])
        assert excerpt not in surfaces["outbox"], (label, surfaces["outbox"])
        if label == "mid-tail":
            kinds = [marker.get("kind") for marker in surfaces["extract_markers"]]
            assert "BLOCKED" in kinds, (
                "precondition: extract_markers still sees mid-tail BLOCKED; "
                f"got {surfaces['extract_markers']!r}"
            )


def test_genuine_last_line_blocked_still_terminalizes_and_headlines() -> None:
    """A real last-line BLOCKED must still exit 4, keep text, and headline outbox."""

    dispatch_id = "watch-attention-own-headline"
    excerpt = "cannot write sandbox path; needs controller"
    tail_text = f"work stalled\nBLOCKED: {excerpt}\n"
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        tail_text, dispatch_id=dispatch_id
    )
    assert rc == 4, f"own final BLOCKED must block, got rc={rc} ({payload})"
    assert payload.get("state") == "blocked", payload
    assert payload.get("liveness_state") == "blocked", payload
    assert payload.get("reason") == "marker:BLOCKED", payload
    assert term.get("kind") == "BLOCKED", term
    assert term.get("text") == excerpt, term

    surfaces = _attention_surface_bundle(tail_text, dispatch_id)
    assert _is_attention_escalation(surfaces["dead"]), surfaces
    assert _is_attention_escalation(surfaces["live"]), surfaces
    assert _is_attention_escalation(surfaces["harvested"]), surfaces
    assert surfaces["harvested"]["kind"] == "BLOCKED", surfaces["harvested"]
    assert surfaces["harvested"]["text"] == excerpt, surfaces["harvested"]
    assert surfaces["outbox"] == excerpt, surfaces["outbox"]


def test_live_blocked_publishes_one_attention_event() -> None:
    """A live BLOCKED marker wakes the controller even with unknown identity."""
    import goalflight_status as status_cli

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dispatch_id = "watch-live-blocked-attention"
        status = tmp / "status.json"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n",
            encoding="utf-8",
        )
        project = tmp / "project"
        project.mkdir()
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        runs = status.parent / "state" / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "controller_label": "test-controller",
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-10-22T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        command = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.1",
            max_idle_secs="30",
        )
        command += ["--project-root", str(project)]
        command += [
            "--worker-identity-json",
            json.dumps({"pid": worker.pid}),
        ]
        watcher = subprocess.Popen(
            command,
            env=_watcher_env(status),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        inbox = status.parent / "messages" / f"{dispatch_id}.jsonl"
        try:
            deadline = time.monotonic() + 2.0
            envelopes: list[dict] = []
            while time.monotonic() < deadline:
                if inbox.exists():
                    envelopes = [
                        json.loads(line)
                        for line in inbox.read_text(encoding="utf-8").splitlines()
                    ]
                    if envelopes:
                        break
                time.sleep(0.02)
            payload = _wait_for_status(status)
            attention = payload.get("attention_marker")
            assert isinstance(attention, dict), payload
            assert attention.get("kind") == "BLOCKED", attention
            assert attention.get("sequence") == 1, attention
            assert attention.get("timestamp"), attention
            assert payload.get("state") == "running", payload
            assert payload.get("terminal_marker") is None, payload
            if len(envelopes) != 1:
                details = {
                    key: payload.get(key)
                    for key in (
                        "state",
                        "reason",
                        "terminal_marker",
                        "worker_alive",
                        "worker_identity_reason",
                        "dispatch_id",
                    )
                }
                assert len(envelopes) == 1, (envelopes, details, watcher.poll())
            event = envelopes[0]
            assert event["type"] == "controller-notice", event
            assert event["priority"] == "urgent", event
            assert event["addressee"]["label"] == "test-controller", event
            assert event["payload"]["text"] == (
                "worker reported BLOCKED and is still running"
            ), event
            assert event["payload"]["marker_seq"] == 1, event
            assert event["id"] == str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"goalflight:live-blocked:{dispatch_id}:1",
                )
            ), event
            time.sleep(0.3)
            repeated = [
                json.loads(line)
                for line in inbox.read_text(encoding="utf-8").splitlines()
            ]
            assert len(repeated) == 1, repeated
            assert payload.get("worker_alive") is True, payload
            assert payload.get("worker_identity_reason") == "identity_indeterminate", payload
            assert payload.get("terminal_marker") is None, payload
            runtime_env = _watcher_env(status)
            isolated_env_keys = (
                "GOALFLIGHT_TEST_MODE",
                "GOALFLIGHT_TEST_PGROUP_CPU_PCT",
                "GOALFLIGHT_STATE_DIR",
                "GOALFLIGHT_TASK_STORE_DIR",
                "GOALFLIGHT_JOURNAL_DIR",
                "GOALFLIGHT_MESSAGES_DIR",
                "GOALFLIGHT_WAKE_LEDGER_DIR",
                "GOAL_FLIGHT_PIDFILE_DIR",
            )
            original_env = {key: os.environ.get(key) for key in isolated_env_keys}
            try:
                os.environ.update(
                    {key: runtime_env[key] for key in isolated_env_keys}
                )
                cycle = status_cli._wait_cycle_payload(
                    [dispatch_id], project_root=str(project), journal_cache={}
                )
                row = status_cli._wait_snapshot(cycle, [dispatch_id])[0]
                assert row["done_code"] == 0, row
                assert row["terminal"] is False, row
                wait_output = io.StringIO()
                with contextlib.redirect_stdout(wait_output):
                    wait_rc = status_cli.main(
                        [
                            "--project",
                            str(project),
                            "--wait",
                            dispatch_id,
                            "--wait-timeout",
                            "0.02",
                            "--poll-s",
                            "0.01",
                        ]
                    )
                assert wait_rc == 0, wait_output.getvalue()
                assert "wait woken for attention" in wait_output.getvalue(), wait_output.getvalue()
                done_rc = status_cli.main(
                    ["--project", str(project), "--done", dispatch_id]
                )
                assert done_rc != 0, (done_rc, payload)
                import goalflight_journal

                authority = goalflight_journal.Journal.open_reader(project)
                dispatch_record = json.loads(
                    (runs / f"{dispatch_id}.json").read_text(encoding="utf-8")
                )
                assert dispatch_record.get("terminal_state") == "unknown", dispatch_record
                outbox = authority.read_all(
                    "SELECT event_type FROM terminal_outbox WHERE recipient = ?",
                    (dispatch_id,),
                )
                assert not outbox, outbox
            finally:
                for key, value in original_env.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
            watcher.terminate()
            watcher.communicate(timeout=5)
            stopped = _wait_for_status(status)
            assert stopped.get("state") == "watcher_stopped", stopped
            assert stopped.get("terminal_pending_state") == "blocked", stopped

            original_project_root = status_cli.this_project_root
            original_env = {key: os.environ.get(key) for key in isolated_env_keys}
            try:
                status_cli.this_project_root = lambda: str(project)
                os.environ.update(
                    {key: runtime_env[key] for key in isolated_env_keys}
                )
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    wait_rc = status_cli.main(
                        [
                            "--project",
                            str(project),
                            "--wait",
                            dispatch_id,
                            "--wait-timeout",
                            "0.02",
                            "--poll-s",
                            "0.01",
                        ]
                    )
                assert wait_rc == 0, output.getvalue()
                assert "wait woken for attention" in output.getvalue(), output.getvalue()
                awake = _wait_for_status(status)
                assert awake.get("state") == "watcher_stopped", awake
                assert awake.get("terminal_pending_state") == "blocked", awake
                assert awake.get("terminal_marker") is None, awake
                assert stopped.get("terminal_marker") is None, stopped
                done_rc = status_cli.main(
                    ["--project", str(project), "--done", dispatch_id]
                )
                assert done_rc == 2, (done_rc, stopped)
            finally:
                status_cli.this_project_root = original_project_root
                for key, value in original_env.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
        finally:
            if watcher.poll() is None:
                watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
            worker.terminate()
            worker.wait(timeout=5)


def test_pending_question_retry_keeps_live_blocked_in_attention_marker_only() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dispatch_id = "watch-question-retry-blocked-attention-only"
        status = tmp / "status.json"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n",
            encoding="utf-8",
        )
        project = tmp / "project"
        project.mkdir()
        worker_cwd = tmp / "worker-cwd"
        worker_cwd.mkdir()
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
            cwd=worker_cwd,
        )
        env = _watcher_env(status)
        runs = Path(env["GOALFLIGHT_STATE_DIR"]) / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-10-22T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        dispatch_dir = Path(env["GOALFLIGHT_STATE_DIR"]) / "dispatch"
        env["GOALFLIGHT_DISPATCH_DIR"] = str(dispatch_dir)
        outbox = goalflight_dispatch_paths.worker_question_outbox_dir(
            dispatch_id,
            dispatch_dir=dispatch_dir,
        )
        outbox.mkdir(parents=True, exist_ok=True)
        request = goalflight_steer_mailbox.write_worker_question_request(
            outbox,
            dispatch_id=dispatch_id,
            attempt_id="attempt-retry",
            wait_id="wait-retry",
            question_kind="USER-NEED",
            question="Which target should I use?",
            timeout_s=30,
        )
        command = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.05",
            max_idle_secs="30",
            worker_cwd=worker_cwd,
        )
        command += ["--project-root", str(project)]
        command += ["--worker-identity-json", json.dumps({"pid": worker.pid})]
        wrapper = (
            "import pathlib, sys\n"
            f"sys.path.insert(0, {str(WATCH.parent)!r})\n"
            "import goalflight_steer_mailbox as mailbox\n"
            "def fail_wait_arm(*args, **kwargs):\n"
            "    raise OSError('simulated transient mailbox failure')\n"
            "mailbox.append_worker_wait_started = fail_wait_arm\n"
            "import goalflight_watch as watch\n"
            "sys.argv = [str(pathlib.Path(watch.__file__)), *sys.argv[1:]]\n"
            "raise SystemExit(watch.main())\n"
        )
        watcher = subprocess.Popen(
            [sys.executable, "-c", wrapper, *command[2:]],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            payload = _wait_for_status_matching(
                status,
                lambda value: value.get("worker_question_publication_pending") is True,
                timeout_s=5,
            )
            assert payload.get("state") == "running_after_terminal", payload
            assert payload.get("terminal_pending_state") == "blocked", payload
            assert payload.get("terminal_marker") is None, payload
            assert payload.get("attention_marker", {}).get("kind") == "BLOCKED", payload
        finally:
            if watcher.poll() is None:
                watcher.terminate()
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)


def test_live_blocked_idle_backstop_keeps_terminal_write_pending() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dispatch_id = "watch-live-blocked-idle-backstop"
        status = tmp / "status.json"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n",
            encoding="utf-8",
        )
        project = tmp / "project"
        project.mkdir()
        worker_cwd = tmp / "worker-cwd"
        worker_cwd.mkdir()
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
            cwd=worker_cwd,
        )
        runs = status.parent / "state" / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "controller_label": "test-controller",
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-10-22T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        command = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.05",
            max_idle_secs="0.2",
            worker_cwd=worker_cwd,
        )
        command += ["--project-root", str(project)]
        command += ["--wedge-idle-secs", "0.2"]
        command += ["--worker-identity-json", json.dumps({"pid": worker.pid})]
        watcher = subprocess.Popen(
            command,
            env=_watcher_env(status),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 6.0
            while time.monotonic() < deadline and watcher.poll() is None:
                time.sleep(0.05)
            assert watcher.poll() is not None, _wait_for_status(status)
            output, error = watcher.communicate(timeout=5)
            payload = _wait_for_status(status)
            live_pending = (
                payload.get("state") == "watcher_stopped"
                and payload.get("terminal_pending_state") == "blocked"
                and payload.get("terminal_marker") is None
                and payload.get("attention_marker", {}).get("kind") == "BLOCKED"
            )
            worker_was_live = worker.poll() is None

            import goalflight_journal

            runtime_env = _watcher_env(status)
            old_journal = os.environ.get("GOALFLIGHT_JOURNAL_DIR")
            os.environ["GOALFLIGHT_JOURNAL_DIR"] = runtime_env[
                "GOALFLIGHT_JOURNAL_DIR"
            ]
            try:
                authority = goalflight_journal.Journal.open_reader(project)
                terminal_rows = authority.read_all(
                    "SELECT event_type FROM terminal_outbox WHERE recipient = ?",
                    (dispatch_id,),
                )
                no_terminal_commit_while_live = not terminal_rows
                if worker_was_live:
                    worker.terminate()
                    worker.wait(timeout=5)
                import goalflight_ledger

                isolated_env_keys = (
                    "GOALFLIGHT_STATE_DIR",
                    "GOALFLIGHT_TASK_STORE_DIR",
                    "GOALFLIGHT_JOURNAL_DIR",
                    "GOALFLIGHT_MESSAGES_DIR",
                    "GOALFLIGHT_WAKE_LEDGER_DIR",
                    "GOAL_FLIGHT_PIDFILE_DIR",
                )
                original_env = {key: os.environ.get(key) for key in isolated_env_keys}
                try:
                    os.environ.update(
                        {key: runtime_env[key] for key in isolated_env_keys}
                    )
                    goalflight_ledger.reconcile_terminal_outbox(project)
                    goalflight_ledger.reconcile_terminal_outbox(project)
                    committed = goalflight_journal.Journal.open_reader(project).read_all(
                        "SELECT event_type, payload_json FROM terminal_outbox "
                        "WHERE recipient = ?",
                        (dispatch_id,),
                    )
                finally:
                    for key, value in original_env.items():
                        if value is None:
                            os.environ.pop(key, None)
                        else:
                            os.environ[key] = value
                assert (
                    live_pending
                    and worker_was_live
                    and no_terminal_commit_while_live
                    and len(committed) == 1
                    and committed[0]["event_type"] == "blocked"
                ), {
                    "live_pending": live_pending,
                    "worker_was_live": worker_was_live,
                    "no_terminal_commit_while_live": no_terminal_commit_while_live,
                    "committed": committed,
                    "watcher_output": output,
                    "watcher_error": error,
                }
            finally:
                if old_journal is None:
                    os.environ.pop("GOALFLIGHT_JOURNAL_DIR", None)
                else:
                    os.environ["GOALFLIGHT_JOURNAL_DIR"] = old_journal
        finally:
            if watcher.poll() is None:
                watcher.terminate()
                watcher.communicate(timeout=5)
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)


def test_live_blocked_attention_projection_recovers_after_watcher_restart() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dispatch_id = "watch-live-blocked-projection-restart"
        status = tmp / "status.json"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n",
            encoding="utf-8",
        )
        project = tmp / "project"
        project.mkdir()
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        runs = status.parent / "state" / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "controller_label": "test-controller",
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-10-22T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        command = _watcher_command(
            tail=tail,
            status=status,
            worker_pid=worker.pid,
            dispatch_id=dispatch_id,
            poll_secs="0.1",
            max_idle_secs="30",
        )
        command += ["--project-root", str(project)]
        env = _watcher_env(status)
        interrupted_script = tmp / "interrupted_projection_watch.py"
        interrupted_script.write_text(
            "import runpy, sys\n"
            "from pathlib import Path\n"
            "script = Path(sys.argv[1])\n"
            "sys.path.insert(0, str(script.parent))\n"
            "import goalflight_messages\n"
            "def fail_projection(_assignments):\n"
            "    raise RuntimeError('injected journal projection failure')\n"
            "goalflight_messages._mark_journal_delivery = fail_projection\n"
            "sys.argv = [str(script), *sys.argv[2:]]\n"
            "runpy.run_path(str(script), run_name='__main__')\n",
            encoding="utf-8",
        )
        first = None
        second = None
        inbox = status.parent / "messages" / f"{dispatch_id}.jsonl"
        event_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"goalflight:live-blocked:{dispatch_id}:1",
            )
        )

        def delivery_rows() -> list[dict]:
            import goalflight_journal

            env_keys = ("GOALFLIGHT_JOURNAL_DIR", "GOALFLIGHT_TASK_STORE_DIR")
            old_env = {key: os.environ.get(key) for key in env_keys}
            os.environ.update({key: env[key] for key in env_keys})
            try:
                authority = goalflight_journal.Journal.open_reader(project)
                return authority.read_all(
                    "SELECT event_uuid, projected_at FROM delivery_events "
                    "WHERE event_uuid = ?",
                    (event_id,),
                )
            finally:
                for key, value in old_env.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value

        try:
            first = subprocess.Popen(
                [sys.executable, str(interrupted_script), str(WATCH), *command[2:]],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.monotonic() + 3.0
            envelopes: list[dict] = []
            while time.monotonic() < deadline:
                if inbox.exists():
                    envelopes = [
                        json.loads(line)
                        for line in inbox.read_text(encoding="utf-8").splitlines()
                    ]
                    if any(event.get("id") == event_id for event in envelopes):
                        break
                time.sleep(0.02)
            attention = [event for event in envelopes if event.get("id") == event_id]
            assert len(attention) == 1, (envelopes, first.poll())
            original_ts = attention[0]["ts"]
            rows = delivery_rows()
            assert len(rows) == 1 and rows[0]["projected_at"] is None, rows

            first.terminate()
            first.communicate(timeout=5)
            second = subprocess.Popen(
                command,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.monotonic() + 3.0
            rows = []
            while time.monotonic() < deadline:
                rows = delivery_rows()
                if rows and rows[0]["projected_at"] is not None:
                    break
                time.sleep(0.02)
            envelopes = [
                json.loads(line)
                for line in inbox.read_text(encoding="utf-8").splitlines()
            ]
            attention = [event for event in envelopes if event.get("id") == event_id]
            assert len(attention) == 1, envelopes
            assert attention[0]["ts"] == original_ts, attention[0]
            assert len(rows) == 1 and rows[0]["projected_at"] is not None, rows
        finally:
            for watcher in (first, second):
                if watcher is None:
                    continue
                if watcher.poll() is None:
                    watcher.terminate()
                try:
                    watcher.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    watcher.kill()
                    watcher.communicate(timeout=5)
            worker.terminate()
            worker.wait(timeout=5)


def test_wait_snapshot_wakes_for_pid_only_blocked_without_terminalizing() -> None:
    import goalflight_status as status_cli

    dispatch_id = "wait-live-blocked-pid-only"
    raw = {
        "dispatch_id": dispatch_id,
        "state": "running",
        "worker_pid": 12345,
        "project_root": str(ROOT),
    }
    sidecar = {
        "dispatch_id": dispatch_id,
        "state": "watcher_stopped",
        "terminal_state": "unknown",
        "terminal_pending_state": "blocked",
        "worker_pid": 12345,
        "attention_marker": {
            "kind": "BLOCKED",
            "dispatch_id": dispatch_id,
            "line": 4,
            "sequence": 4,
            "text": f"{dispatch_id} — waiting for controller",
            "timestamp": "2026-10-22T00:00:00+00:00",
        },
    }
    original_pid_alive = status_cli.goalflight_compat.pid_alive
    original_pid_liveness = status_cli.goalflight_compat.pid_liveness
    status_cli.goalflight_compat.pid_alive = lambda _pid: True
    status_cli.goalflight_compat.pid_liveness = lambda _pid: True
    try:
        record = status_cli._wait_record_from_snapshots(
            dispatch_id,
            raw,
            sidecar,
            None,
        )
        assert record is not None, dispatch_id
        assert record.get("terminal_marker") is None, record
        assert record.get("attention_marker") == sidecar["attention_marker"], record
        liveness, reason = status_cli._wait_worker_liveness_detail(record)
        assert liveness == "indeterminate", (liveness, reason)
        assert reason == "pid_alive_without_identity", reason
        row = status_cli._wait_snapshot(
            {"dispatch": {"records": [record]}},
            [dispatch_id],
        )[0]
        assert row["terminal"] is False, row
        assert row["done_code"] == 0, row
        assert row["state"] == "watcher_stopped", row
        assert status_cli._terminal_done_code(record) == 2, record
        committed = {
            **record,
            "state": "blocked",
            "terminal_marker": sidecar["attention_marker"],
        }
        assert status_cli.done_code(committed, worker_alive=True) == 0, committed
        assert status_cli._terminal_done_code(committed) == 0, committed
    finally:
        status_cli.goalflight_compat.pid_alive = original_pid_alive
        status_cli.goalflight_compat.pid_liveness = original_pid_liveness


def test_live_blocked_then_complete_publishes_attention_and_result() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dispatch_id = "watch-live-blocked-then-complete"
        status = tmp / "status.json"
        tail = tmp / "tail.txt"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n",
            encoding="utf-8",
        )
        project = tmp / "project"
        project.mkdir()
        completion = (
            f"RESULT: {dispatch_id} — work completed\n"
            f"COMPLETE: {dispatch_id} — done\n"
        )
        worker_script = (
            "import json, pathlib, sys, time\n"
            "inbox = pathlib.Path(sys.argv[2])\n"
            "deadline = time.monotonic() + 5\n"
            "while time.monotonic() < deadline:\n"
            "    try:\n"
            "        events = [json.loads(line) for line in inbox.read_text(encoding='utf-8').splitlines()]\n"
            "    except FileNotFoundError:\n"
            "        events = []\n"
            "    if any(event.get('type') == 'controller-notice' for event in events):\n"
            "        break\n"
            "    time.sleep(0.02)\n"
            "with open(sys.argv[1], 'a', encoding='utf-8') as stream:\n"
            f"    stream.write({completion!r})\n"
        )
        worker = subprocess.Popen(
            [
                sys.executable,
                "-c",
                worker_script,
                str(tail),
                str(status.parent / "messages" / f"{dispatch_id}.jsonl"),
            ],
            start_new_session=True,
        )
        runs = status.parent / "state" / "runs.d"
        runs.mkdir(parents=True)
        (runs / f"{dispatch_id}.json").write_text(
            json.dumps(
                {
                    "schema": "goalflight.dispatch.v1",
                    "dispatch_id": dispatch_id,
                    "project_root": str(project),
                    "controller_label": "test-controller",
                    "state": "running",
                    "terminal_state": "unknown",
                    "started_at": "2026-10-22T00:00:00+00:00",
                    "worker_pid": worker.pid,
                    "stdout_path": str(tail),
                    "status_path": str(status),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        try:
            identity = goalflight_watch._lightweight_process_identity(worker.pid) or {
                "pid": worker.pid
            }
            rc, _elapsed, terminal, payload = _run_watcher(
                tail,
                status,
                tmp / "prompt.md",
                ignore=False,
                worker_pid=worker.pid,
                identity=identity,
                poll_secs="0.1",
                max_idle_secs="10",
                dispatch_id=dispatch_id,
                project_root=project,
            )
            worker.wait(timeout=5)
        finally:
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
        assert rc == 0, payload
        assert payload.get("state") == "complete", payload
        assert terminal.get("kind") == "COMPLETE", terminal
        assert payload.get("attention_marker") is None, payload
        inbox = status.parent / "messages" / f"{dispatch_id}.jsonl"
        envelopes = [
            json.loads(line)
            for line in inbox.read_text(encoding="utf-8").splitlines()
        ]
        attention = [
            event for event in envelopes if event["type"] == "controller-notice"
        ]
        results = [event for event in envelopes if event["type"] == "result"]
        assert len(attention) == 1, envelopes
        assert attention[0]["payload"]["text"] == (
            "worker reported BLOCKED and is still running"
        ), attention[0]
        assert len(results) == 1, envelopes


def test_attention_surfaces_agree_on_the_same_transcript() -> None:
    """The same tail must not be an escalation on one surface and not the other."""

    dispatch_id = "watch-attention-surface-agree"
    excerpt = "sandbox denied the write"
    cases = (
        ("list-item", f"- BLOCKED: {excerpt}\n"),
        ("quoted", f"> BLOCKED: {excerpt}\n"),
        ("star-list", f"* BLOCKED: {excerpt}\n"),
        ("numbered", f"1. BLOCKED: {excerpt}\n"),
        ("pipe", f"| BLOCKED: {excerpt}\n"),
        ("mid-tail", f"work stalled\nBLOCKED: {excerpt}\nkept going\n"),
        ("genuine", f"work stalled\nBLOCKED: {excerpt}\n"),
        ("sigil", f"!BLOCKED: {excerpt}\n"),
        ("status-prefix", f"STATUS: BLOCKED: {excerpt}\n"),
    )
    for label, tail_text in cases:
        surfaces = _attention_surface_bundle(tail_text, dispatch_id)
        dead = _is_attention_escalation(surfaces["dead"])
        harvest = _is_attention_escalation(surfaces["harvested"])
        live = _is_attention_escalation(surfaces["live"])
        assert dead == harvest, (
            f"{label}: dead-path verdict {dead} vs harvest {harvest}: {surfaces}"
        )
        assert live == harvest, (
            f"{label}: live last-line {live} vs harvest {harvest}: {surfaces}"
        )
        outbox_escalated = not surfaces["outbox"].startswith("dispatch terminal:")
        assert outbox_escalated == harvest, (
            f"{label}: outbox {surfaces['outbox']!r} vs harvest {harvest}"
        )


def test_worker_dead_reason_does_not_claim_no_evidence_for_indented_blocked() -> None:
    """extract_markers strips indent; death-cause must not then claim ignorance.

    An indented BLOCKED line is not the worker's own terminal signal, so the
    watcher must not exit blocked. The same input is still determinate
    evidence: last_marker.kind is BLOCKED and death_cause must not say
    no_evidence.
    """
    dispatch_id = "watch-attention-indented"
    indented = (
        "work stalled\n"
        "    BLOCKED: cannot write sandbox path; needs controller\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(indented, encoding="utf-8")
        markers, _size = goalflight_watch.extract_markers(tail)
        last_marker = markers[-1] if markers else None
        reason = goalflight_watch._worker_dead_no_marker_reason(
            tail,
            ["Do the requested work."],
            prompt_provenance_available=True,
            last_marker=last_marker,
        )
    assert last_marker is not None and last_marker.get("kind") == "BLOCKED", last_marker
    assert reason != NO_EVIDENCE_WORKER_DEAD_REASON, reason
    assert "no_evidence" not in reason, reason
    assert "BLOCKED" in reason, reason

    rc, _elapsed, term, payload = _run_dead_worker_tail(
        indented,
        dispatch_id=dispatch_id,
    )
    assert rc == 1, f"indented BLOCKED must not terminalize, got rc={rc} ({payload})"
    assert payload.get("state") == "worker_dead", payload
    assert payload.get("state") != "blocked", payload
    assert not term, term
    assert "no_evidence" not in str(payload.get("reason")), payload


def case_dead_pid_usage_limit_without_success_marker_reclassifies() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "You've hit your usage limit. Please try again at 6:13 AM.\n"
    )
    assert rc == 1, f"quota exhaustion must stop, got rc={rc} ({payload})"
    assert payload.get("state") == "quota_exhausted", payload
    assert payload.get("liveness_state") == "quota_exhausted", payload
    reason = payload.get("reason")
    assert isinstance(reason, dict), payload
    assert reason.get("message") == "dispatch_worker_limit_reached", reason
    assert reason.get("limit_kind") == "exhausted", reason
    assert reason.get("rate_limit_signature") == "usage limit", reason
    assert reason.get("reason") == _worker_dead_reason("provider_limit"), reason
    assert "try again at 6:13 AM" in reason.get("tail_excerpt", ""), reason
    assert not term, term


def case_b054_real_evidence_marker_vocab_bullet_reclassifies_rate_limited() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(B054_FALSE_COMPLETE_SANITIZED_TAIL, encoding="utf-8")
        final = goalflight_watch._final_terminal_marker(tail)

    assert final is None, final

    rc, _elapsed, term, payload = _run_dead_worker_tail(B054_FALSE_COMPLETE_SANITIZED_TAIL)
    assert rc == 1, f"b-054 specimen must not complete, got rc={rc} ({payload})"
    assert payload.get("state") == "transient_throttle", payload
    assert payload.get("liveness_state") == "transient_throttle", payload
    reason = payload.get("reason")
    assert isinstance(reason, dict), payload
    assert reason.get("message") == "dispatch_worker_limit_reached", reason
    assert reason.get("limit_kind") == "transient", reason
    assert reason.get("rate_limit_signature") == "selected model is at capacity", reason
    assert reason.get("reason") == _worker_dead_reason("provider_limit"), reason
    assert not term, term


def case_b054_error_after_reconciled_marker_vetoes_complete() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "work reported as done before the provider died\n"
        "COMPLETE: dashboard fold, tests green\n"
        "ERROR: Selected model is at capacity. Please try a different model.\n"
        "ERROR: Selected model is at capacity. Please try a different model.\n"
        "tokens used\n"
        "179,057\n"
    )
    assert rc == 1, f"provider error after candidate marker must veto complete, got rc={rc} ({payload})"
    assert payload.get("state") == "transient_throttle", payload
    assert payload.get("liveness_state") == "transient_throttle", payload
    assert term.get("kind") == "COMPLETE", term
    assert term.get("text") == "dashboard fold, tests green", term
    reason = payload.get("reason")
    assert isinstance(reason, dict), payload
    assert reason.get("message") == "dispatch_worker_limit_reached", reason
    assert reason.get("limit_kind") == "transient", reason
    assert reason.get("rate_limit_signature") == "selected model is at capacity", reason
    assert reason.get("reason") == "marker:COMPLETE:final_reconciliation", reason
    assert reason.get("vetoed_terminal_marker") == term, reason


def case_b054_hook_stop_footer_after_complete_does_not_veto() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "COMPLETE: dashboard fold, tests green\n"
        "hook: Stop\n"
        "hook: Stop Completed\n"
        "tokens used\n"
        "42,000\n"
        "Verified: dashboard fold and focused tests passed.\n"
    )
    assert rc == 0, f"healthy hook footer must stay complete, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("liveness_state") == "completed", payload
    assert payload.get("reason") == "marker:COMPLETE:final_reconciliation", payload
    assert term.get("kind") == "COMPLETE", term
    assert term.get("text") == "dashboard fold, tests green", term


def case_dead_pid_usage_limit_mentions_with_success_marker_complete() -> None:
    cases = [
        (
            "marker-seen",
            "Summary mentions usage limit, 429, try again at 6:13 AM, rate limit, at capacity.\n"
            "COMPLETE: capped terms documented\n",
            "marker:COMPLETE",
        ),
        (
            "final-reconciliation",
            "READY: capped terms documented\n"
            "Summary mentions usage limit, 429, try again at 6:13 AM, rate limit, at capacity.\n",
            "marker:READY:final_reconciliation",
        ),
    ]
    for label, tail_text, expected_reason in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 0, f"{label}: success marker must complete, got rc={rc} ({payload})"
        assert payload.get("state") == "complete", f"{label}: {payload}"
        assert payload.get("liveness_state") == "completed", f"{label}: {payload}"
        assert payload.get("reason") == expected_reason, f"{label}: {payload}"
        assert term.get("kind") in {"COMPLETE", "READY"}, f"{label}: {term}"


def case_dead_pid_usage_limit_mentions_with_failure_markers_stay_blocked() -> None:
    cases = [
        ("FAILED", "FAILED: upstream returned rate limit while validating user input\n"),
        ("BLOCKED", "BLOCKED: cannot write sandbox path; prose mentions usage limit\n"),
        ("USER-NEED", "USER-NEED: docs API rate limit; use cached data or wait?\n"),
        ("USER-CONFIRM", "USER-CONFIRM: provider at capacity; retry now?\n"),
    ]
    for kind, tail_text in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 4, f"{kind}: deliberate marker must stay blocked, got rc={rc} ({payload})"
        assert payload.get("state") == "blocked", f"{kind}: {payload}"
        assert payload.get("liveness_state") == "blocked", f"{kind}: {payload}"
        assert payload.get("reason") != "dispatch_worker_rate_limited", f"{kind}: {payload}"
        assert not isinstance(payload.get("reason"), dict), f"{kind}: {payload}"
        assert term.get("kind") == kind, f"{kind}: {term}"


def case_worker_dead_final_reconciliation_observed_shapes() -> None:
    cases = [
        ("exampleone bare complete", EXAMPLEONE_OBSERVED_TAIL, "W-exampleone-fixes-2"),
        (
            "rf status complete",
            "STATUS: COMPLETE: W-sample-b5-round5\n"
            + "".join(f"post-marker summary line {idx}\n" for idx in range(1, 13))
            + SAMPLE_B5_OBSERVED_TRAILER,
            "W-sample-b5-round5",
        ),
        ("exampletwo bullet backtick complete", EXAMPLETWO_OBSERVED_TAIL, "W-exampletwo-ctx tests"),
    ]
    for label, tail_text, expected_text in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 0, f"{label}: expected final reconciliation exit 0, got {rc} ({payload})"
        assert payload.get("state") == "complete", f"{label}: {payload}"
        assert payload.get("liveness_state") == "completed", f"{label}: {payload}"
        assert payload.get("reason") == "marker:COMPLETE:final_reconciliation", f"{label}: {payload}"
        assert term.get("kind") == "COMPLETE", f"{label}: {term}"
        assert term.get("text") == expected_text, f"{label}: {term}"


def case_worker_dead_final_reconciliation_rejects_diff_and_prompt_echo() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "diff --git a/file b/file\n"
        "@@ -1 +1 @@\n"
        "+STATUS: COMPLETE: diff-output-only\n"
        "worker died before sign-off\n"
    )
    assert rc == 1, f"diff echo must not complete, got rc={rc} ({payload})"
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term

    negative_cases = [
        ("context line leading space", " STATUS: COMPLETE: x\n"),
        ("hunk deletion indented marker", "@@ -1,1 +1,0 @@\n-    COMPLETE: x\n"),
    ]
    for label, tail_text in negative_cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 1, f"{label}: expected worker-dead no-marker exit 1, got rc={rc} ({payload})"
        assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, f"{label}: {payload}"
        assert not term, f"{label}: {term}"

    prompt = "Do the work.\nCOMPLETE: prompt-only\n"
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        prompt + "worker died before sign-off\n",
        prompt_text=prompt,
    )
    assert rc == 1, f"prompt echo only must not complete, got rc={rc} ({payload})"
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def case_worker_dead_accepts_single_prefix_variants_outside_hunk() -> None:
    cases = [
        ("plus", "+COMPLETE: x\npost-marker tail\n"),
        ("plus space", "+ COMPLETE: x\npost-marker tail\n"),
        ("minus", "-COMPLETE: x\npost-marker tail\n"),
        ("minus space", "- COMPLETE: x\npost-marker tail\n"),
        ("quote", "> COMPLETE: x\npost-marker tail\n"),
        ("bold", "**COMPLETE:** x\npost-marker tail\n"),
    ]
    for label, tail_text in cases:
        rc, _elapsed, term, payload = _run_dead_worker_tail(tail_text)
        assert rc == 0, f"{label}: prefixed marker should reconcile, got rc={rc} ({payload})"
        assert payload.get("reason") == "marker:COMPLETE:final_reconciliation", payload
        assert term.get("kind") == "COMPLETE", term
        assert term.get("text") == "x", term


def case_worker_dead_accepts_prefixed_ready_with_trailing_tail() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "Structure check passed: 4 HIGH, 4 MED, 1 LOW, 1 INFO; verdict present.\n"
        "+READY: prefixed-ready — docs-private/research/2026-06-19-v4-frame-negotiation/review-frame-adversarial.md\n"
        "hook: Stop\n"
        "tokens used\n"
        "123\n"
        "Verified: verdict present, counts inline, final line is the requested `READY:` marker.\n"
    )
    assert rc == 0, f"prefixed READY must reconcile to exit 0, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("reason") == "marker:READY:final_reconciliation", payload
    assert term.get("kind") == "READY", term
    assert term.get("text", "").endswith(
        "docs-private/research/2026-06-19-v4-frame-negotiation/review-frame-adversarial.md"
    ), term


def case_worker_dead_rejects_prefixed_terminal_inside_diff_hunk() -> None:
    for marker in ("READY", "COMPLETE"):
        rc, _elapsed, term, payload = _run_dead_worker_tail(
            "diff --git a/file.md b/file.md\n"
            "@@ -1 +1 @@\n"
            f"+{marker}: docs-private/research/quoted-from-diff.md\n"
            "worker died before sign-off\n"
        )
        assert rc == 1, f"{marker} inside a real hunk must stay worker_dead, got rc={rc} ({payload})"
        assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
        assert not term, term


def case_plain_ready_last_line_still_works() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "TL;DR: audit done\n"
        "READY: plain-ready — docs-private/research/plain-ready/findings.md\n"
    )
    assert rc == 0, f"plain READY terminal marker regressed, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("reason") == "marker:READY", payload
    assert term.get("kind") == "READY", term
    assert term.get("text", "").endswith("docs-private/research/plain-ready/findings.md"), term


def case_worker_dead_rejects_banner_offset_prompt_echo() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "The final line must be exactly:\n"
        "COMPLETE: gf-fence-offset-fix\n"
        "or BLOCKED: reason.\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        CODEX_BANNER_14
        + prompt
        + "worker started\n"
        + "mcp: context-mode/ctx_execute started\n",
        prompt_text=prompt,
    )
    assert rc == 1, f"banner-offset prompt echo must stay worker_dead, got rc={rc} ({payload})"
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def case_worker_dead_accepts_banner_offset_genuine_bare_marker() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "The final line must be exactly:\n"
        "COMPLETE: gf-fence-offset-fix\n"
        "or BLOCKED: reason.\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        CODEX_BANNER_14
        + prompt
        + "worker finished real work\n"
        + "COMPLETE: gf-fence-offset-fix\n"
        + "post-marker summary\n",
        prompt_text=prompt,
    )
    assert rc == 0, f"genuine post-echo marker must reconcile, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("reason") == "marker:COMPLETE:final_reconciliation", payload
    assert term.get("kind") == "COMPLETE", term
    assert term.get("text") == "gf-fence-offset-fix", term


def case_worker_dead_accepts_fenceless_final_prompt_quoted_marker() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "Final line of your output MUST be exactly:\n"
        "COMPLETE: gf-fence-offset-fix-r2\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "grok worker completed review\n"
        "COMPLETE: gf-fence-offset-fix-r2\n",
        prompt_text=prompt,
    )
    assert rc == 0, f"fence-less genuine final marker must complete, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("reason") == "marker:COMPLETE", payload
    assert term.get("kind") == "COMPLETE", term
    assert term.get("text") == "gf-fence-offset-fix-r2", term


def case_worker_dead_rejects_fenceless_mid_tail_prompt_quote() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "Final line of your output MUST be exactly:\n"
        "COMPLETE: gf-fence-offset-fix-r2\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "grok worker quoted its brief\n"
        "COMPLETE: gf-fence-offset-fix-r2\n"
        "worker died before sign-off\n",
        prompt_text=prompt,
    )
    assert rc == 1, f"fence-less mid-tail prompt quote must stay worker_dead, got rc={rc} ({payload})"
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def case_worker_dead_early_latch_retries_prompt_anchor() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "The final line must be exactly:\n"
        "COMPLETE: gf-fence-offset-fix-r2\n"
        "or BLOCKED: reason.\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "Do the watcher reconciliation.\n"
        "narration line happens to match prompt line one, but this is not the prompt echo\n"
        + prompt
        + "worker died before sign-off\n",
        prompt_text=prompt,
    )
    assert rc == 1, f"second prompt anchor must be fenced, got rc={rc} ({payload})"
    assert payload.get("reason") == NO_EVIDENCE_WORKER_DEAD_REASON, payload
    assert not term, term


def case_worker_dead_fenceless_decorated_marker_still_reconciles() -> None:
    prompt = (
        "Do the watcher reconciliation.\n"
        "COMPLETE: quoted-only\n"
    )
    rc, _elapsed, term, payload = _run_dead_worker_tail(
        "tail window starts after the prompt anchor\n"
        "STATUS: COMPLETE: quoted-only\n",
        prompt_text=prompt,
    )
    assert rc == 0, f"fence-less decorated marker should reconcile, got rc={rc} ({payload})"
    assert payload.get("state") == "complete", payload
    assert payload.get("reason") == "marker:COMPLETE:final_reconciliation", payload
    assert term.get("kind") == "COMPLETE", term
    assert term.get("text") == "quoted-only", term


def case_worker_dead_failed_marker_blocks() -> None:
    rc, _elapsed, term, payload = _run_dead_worker_tail("FAILED: x\n")
    assert rc == 4, f"FAILED should map to blocked exit 4, got rc={rc} ({payload})"
    assert payload.get("state") == "blocked", payload
    assert payload.get("reason") == "marker:FAILED", payload
    assert term.get("kind") == "FAILED", term
    assert term.get("text") == "x", term


def _prompt_lines(path: Path) -> list[str]:
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines()
    ]


def case_round4_public_trimmed_tail_final_marker_wins() -> None:
    prompt_path = PUBLIC_ROUND4_FIXTURES / "round4-trimmed-assembled.prompt"
    tail_path = PUBLIC_ROUND4_FIXTURES / "round4-trimmed-tail.txt"
    expected = "public-watch-round4"

    prompt_lines = _prompt_lines(prompt_path)
    tail_text = tail_path.read_text(encoding="utf-8", errors="replace")
    tail_lines = tail_text.splitlines()
    final_line = len(tail_lines)
    echo_marker_line = next(
        idx for idx, line in enumerate(tail_lines, start=1)
        if line == f"COMPLETE: {expected}"
    )

    assert prompt_lines[0] == "You have a steer mailbox at `$GOALFLIGHT_STEER_FILE`."
    assert tail_lines[3] == "Brief task: inspect sanitized watcher output."
    assert prompt_lines[0] != tail_lines[3]
    assert sum(1 for line in tail_lines if line.strip() == "```") == 1
    assert tail_lines[-1] == f"COMPLETE: {expected}"

    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(tail_text, encoding="utf-8")
        prompt_echo_lines, echo_anchor_found, _ = goalflight_watch._prompt_echo_scan(
            tail_lines,
            prompt_lines,
        )
        last = goalflight_watch._last_line_is_terminal_marker(tail, ignore_prefix_lines=prompt_lines)
        final = goalflight_watch._final_terminal_marker(tail, ignore_prefix_lines=prompt_lines)
        markers, _size = goalflight_watch.extract_markers(tail, ignore_prefix_lines=prompt_lines)

    assert echo_anchor_found is True
    assert echo_marker_line - 1 in prompt_echo_lines, prompt_echo_lines
    assert last == {"line": final_line, "kind": "COMPLETE", "text": expected}, last
    assert final == {"line": final_line, "kind": "COMPLETE", "text": expected}, final
    assert markers[-1] == {"line": final_line, "kind": "COMPLETE", "text": expected}, markers[-3:]
    assert all(marker.get("line") != echo_marker_line for marker in markers), markers[:3]


def case_round4_verbatim_tail_final_marker_wins() -> None:
    prompt_path = ROUND4_EVIDENCE / "evidence-assembled.prompt"
    tail_gz_path = ROUND4_EVIDENCE / "evidence-tail-65k.gz"
    if not prompt_path.exists() or not tail_gz_path.exists():
        print("SKIP: round4 private evidence fixture absent")
        return

    prompt_lines = _prompt_lines(prompt_path)
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        with gzip.open(tail_gz_path, "rt", errors="replace") as src:
            tail.write_text(src.read(), encoding="utf-8")

        last = goalflight_watch._last_line_is_terminal_marker(tail, ignore_prefix_lines=prompt_lines)
        final = goalflight_watch._final_terminal_marker(tail, ignore_prefix_lines=prompt_lines)
        markers, _size = goalflight_watch.extract_markers(tail, ignore_prefix_lines=prompt_lines)

    expected = "gf-capacity-queue-parity-r2"
    assert last == {"line": 65073, "kind": "COMPLETE", "text": expected}, last
    assert final == {"line": 65073, "kind": "COMPLETE", "text": expected}, final
    assert markers[-1] == {"line": 65073, "kind": "COMPLETE", "text": expected}, markers[-3:]
    assert all(marker.get("line") != 61 for marker in markers), markers[:3]


def case_round4_second_verbatim_tail_final_marker_wins() -> None:
    tail_gz_path = ROUND4_EVIDENCE / "evidence2-cwd-droppings-tail.gz"
    if not tail_gz_path.exists():
        print("SKIP: round4 second private evidence fixture absent")
        return

    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        with gzip.open(tail_gz_path, "rt", errors="replace") as src:
            tail.write_text(src.read(), encoding="utf-8")

        last = goalflight_watch._last_line_is_terminal_marker(tail)
        final = goalflight_watch._final_terminal_marker(tail)
        markers, _size = goalflight_watch.extract_markers(tail)

    expected = "gf-cwd-droppings"
    assert last == {"line": 10068, "kind": "COMPLETE", "text": expected}, last
    assert final == {"line": 10068, "kind": "COMPLETE", "text": expected}, final
    assert markers[-1] == {"line": 10068, "kind": "COMPLETE", "text": expected}, markers[-3:]


def case_steer_wrapper_prompt_brief_only_echo_anchor() -> None:
    prompt = (
        "You have a steer mailbox at `$GOALFLIGHT_STEER_FILE`.\n"
        "\n"
        "Do the watcher reconciliation.\n"
        "Final line of your output MUST be exactly:\n"
        "COMPLETE: wrapped-brief-only\n"
        "or BLOCKED: reason.\n"
    )
    prompt_lines = [line.strip() for line in prompt.splitlines()]
    brief_echo = (
        "OpenAI Codex v0.137.0\n"
        "--------\n"
        "user\n"
        "Do the watcher reconciliation.\n"
        "Final line of your output MUST be exactly:\n"
        "COMPLETE: wrapped-brief-only\n"
        "or BLOCKED: reason.\n"
        "worker died before sign-off\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(brief_echo, encoding="utf-8")
        prompt_echo_lines, echo_anchor_found, _ = goalflight_watch._prompt_echo_scan(
            brief_echo.splitlines(),
            prompt_lines,
        )
        final = goalflight_watch._final_terminal_marker(tail, ignore_prefix_lines=prompt_lines)

    assert echo_anchor_found is True
    assert 5 in prompt_echo_lines, prompt_echo_lines
    assert final is None, final

    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(
            brief_echo + "real work finished\nCOMPLETE: wrapped-brief-only\n",
            encoding="utf-8",
        )
        last = goalflight_watch._last_line_is_terminal_marker(tail, ignore_prefix_lines=prompt_lines)
        final = goalflight_watch._final_terminal_marker(tail, ignore_prefix_lines=prompt_lines)

    assert last and last.get("text") == "wrapped-brief-only", last
    assert final and final.get("text") == "wrapped-brief-only", final


def case_unbalanced_fence_cannot_blind_final_marker() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(
            "work started\n"
            "    ~~~~^^\n"
            "traceback underline left the scanner in a fence-like state\n"
            "COMPLETE: unbalanced-final\n",
            encoding="utf-8",
        )
        last = goalflight_watch._last_line_is_terminal_marker(tail)
        final = goalflight_watch._final_terminal_marker(tail)
        markers, _size = goalflight_watch.extract_markers(tail)

    assert last == {"line": 4, "kind": "COMPLETE", "text": "unbalanced-final"}, last
    assert final == {"line": 4, "kind": "COMPLETE", "text": "unbalanced-final"}, final
    assert markers[-1] == {"line": 4, "kind": "COMPLETE", "text": "unbalanced-final"}, markers


def case_balanced_fence_marker_still_suppressed() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "tail.txt"
        tail.write_text(
            "worker quoted an example\n"
            "```\n"
            "COMPLETE: fenced-only\n"
            "```\n"
            "worker died before sign-off\n",
            encoding="utf-8",
        )
        last = goalflight_watch._last_line_is_terminal_marker(tail)
        final = goalflight_watch._final_terminal_marker(tail)
        markers, _size = goalflight_watch.extract_markers(tail)

    assert last is None, last
    assert final is None, final
    assert all(marker.get("text") != "fenced-only" for marker in markers), markers


def main() -> None:
    test_dead_sigiled_attention_survives_unbalanced_tool_fence()
    test_dead_sigiled_attention_survives_trailing_summary()
    test_dead_sigiled_attention_recovery_rejects_echoes_and_quotes()
    case_ignores_echoed_prompt_marker()
    case_without_ignore_accepts_echo_only_after_live_worker_exit()
    case_prompt_ignore_stops_at_first_mismatch()
    case_identity_mismatch_not_alive()
    case_matching_lstart_ignores_comm_form_change()
    case_exec_comm_change_with_same_lstart_is_alive()
    case_missing_lstart_matching_comm_is_live_with_start_token()
    case_missing_lstart_unrelated_comm_is_live_with_start_token()
    case_incomplete_identity_is_inconclusive_alive()
    case_steer_ack_is_non_terminal_marker()
    case_mid_output_marker_ignored()
    case_live_failed_marker_blocks_not_rate_limited()
    case_ready_terminal_marker()
    test_alive_growing_terminal_candidate_is_discarded_then_final_completes()
    test_quiet_result_does_not_kill_a_worker_that_is_still_active()
    test_scenario_helper_matches_production_stay_after_terminal()
    test_dispatch_watcher_argv_ignores_the_materialized_prompt()
    test_recovery_watcher_reloads_same_mtime_atomic_prompt_replacement()
    test_prompt_reload_coalesces_changes_within_one_poll_interval()
    test_prompt_signature_detects_same_mtime_different_inode()
    test_discarded_candidate_identity_requires_same_marker_and_offset()
    test_prompt_reload_does_not_resurrect_same_offset_vetoed_candidate()
    case_task_breadcrumb_missing_item_keeps_worker_verdict()
    case_task_terminal_breadcrumb_failure_blocks_completion()
    case_task_terminal_breadcrumb_happy_path_persists()
    test_superseded_terminal_does_not_project_task_completion()
    case_dead_pid_fresh_output_vetoes_worker_dead()
    case_dead_pid_stale_output_bounds_worker_dead()
    test_dead_pid_network_tail_surfaces_upstream_network()
    test_recovered_network_incident_does_not_classify_later_death()
    test_recoverable_tool_error_tail_surfaces_no_evidence()
    test_dead_pid_narration_only_tail_surfaces_no_evidence()
    test_death_cause_ignores_evidence_echoed_from_prompt()
    test_death_cause_ignores_decorated_prompt_evidence()
    test_death_cause_ignores_isolated_prompt_evidence_line()
    test_death_cause_ignores_isolated_provider_prompt_line()
    test_network_sequence_after_tainted_brief_fails_closed()
    test_partial_prompt_mentions_taint_every_positive_family()
    test_split_whitespace_prompt_mentions_taint_every_positive_family()
    test_full_prompt_echo_plus_isolated_provider_line_fails_closed()
    test_recovered_provider_incident_surfaces_no_evidence()
    test_provider_footer_requires_observed_ordered_pair()
    test_unavailable_prompt_sidecar_fails_death_cause_closed()
    test_second_prompt_replacement_invalidates_death_cause_before_reload()
    test_prompt_signature_reversion_retrusts_cached_snapshot()
    test_prompt_change_during_final_tail_snapshot_fails_closed()
    test_restored_same_prompt_signature_reenables_classification()
    test_ordinary_provider_like_prose_surfaces_no_evidence()
    case_dead_pid_unbound_done_signoff_is_rejected()
    test_cursor_tail_completes_only_with_the_dispatch_id()
    case_dead_pid_unbound_attention_markers_block_not_die()
    test_worker_dead_reason_does_not_claim_no_evidence_for_blocked_transcript()
    test_dead_path_attention_only_own_final_unquoted_line()
    test_dead_path_rejects_quoted_dispatch_bound_complete()
    test_list_item_blocked_is_not_an_escalation_on_any_surface()
    test_quoted_and_mid_tail_blocked_are_not_harvest_or_outbox_escalations()
    test_genuine_last_line_blocked_still_terminalizes_and_headlines()
    test_live_blocked_publishes_one_attention_event()
    test_pending_question_retry_keeps_live_blocked_in_attention_marker_only()
    test_live_blocked_idle_backstop_keeps_terminal_write_pending()
    test_wait_snapshot_wakes_for_pid_only_blocked_without_terminalizing()
    test_live_blocked_attention_projection_recovers_after_watcher_restart()
    test_live_blocked_then_complete_publishes_attention_and_result()
    test_attention_surfaces_agree_on_the_same_transcript()
    test_worker_dead_reason_does_not_claim_no_evidence_for_indented_blocked()
    case_dead_pid_usage_limit_without_success_marker_reclassifies()
    case_b054_real_evidence_marker_vocab_bullet_reclassifies_rate_limited()
    case_b054_error_after_reconciled_marker_vetoes_complete()
    case_b054_hook_stop_footer_after_complete_does_not_veto()
    case_dead_pid_usage_limit_mentions_with_success_marker_complete()
    case_dead_pid_usage_limit_mentions_with_failure_markers_stay_blocked()
    case_worker_dead_final_reconciliation_observed_shapes()
    case_worker_dead_final_reconciliation_rejects_diff_and_prompt_echo()
    case_worker_dead_accepts_single_prefix_variants_outside_hunk()
    case_worker_dead_accepts_prefixed_ready_with_trailing_tail()
    case_worker_dead_rejects_prefixed_terminal_inside_diff_hunk()
    case_plain_ready_last_line_still_works()
    case_worker_dead_rejects_banner_offset_prompt_echo()
    case_worker_dead_accepts_banner_offset_genuine_bare_marker()
    case_worker_dead_accepts_fenceless_final_prompt_quoted_marker()
    case_worker_dead_rejects_fenceless_mid_tail_prompt_quote()
    case_worker_dead_early_latch_retries_prompt_anchor()
    case_worker_dead_fenceless_decorated_marker_still_reconciles()
    case_worker_dead_failed_marker_blocks()
    case_round4_public_trimmed_tail_final_marker_wins()
    case_round4_verbatim_tail_final_marker_wins()
    case_round4_second_verbatim_tail_final_marker_wins()
    case_steer_wrapper_prompt_brief_only_echo_anchor()
    case_unbalanced_fence_cannot_blind_final_marker()
    case_balanced_fence_marker_still_suppressed()
    print("OK: goalflight_watch prompt-echo guard tests pass")


if __name__ == "__main__":
    main()
