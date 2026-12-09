#!/usr/bin/env python3
"""Private detached spawn handoff; avoid loading the dispatcher on each spawn."""

from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback path
    fcntl = None

import goalflight_dispatch_paths
import goalflight_output_redact

SCRIPT_DIR = Path(__file__).resolve().parent


def _cmd_spawn_daemon() -> int:
    """Private helper: spawn one long-lived child, print its pid, then exit.

    The parent invokes this helper with the final worker/watcher environment.
    The helper starts the child in a new session and exits immediately, so the
    child is reparented away from the dispatch launcher. The launcher reaps only
    this short helper, avoiding direct-child worker zombies.
    """
    try:
        spec = json.loads(sys.stdin.read() or "{}")
        argv = spec["argv"]
        stdin_path = spec.get("stdin_path")
        stdout_path = spec.get("stdout_path")
        serialize_stdout = bool(spec.get("serialize_stdout"))
        stdout_mode = spec.get("stdout_mode") or "wb"
        stderr_mode = spec.get("stderr") or "stdout"
        with contextlib.ExitStack() as stack:
            if stdin_path:
                stdin_f = stack.enter_context(open(stdin_path, "rb"))
            else:
                stdin_f = subprocess.DEVNULL
            filter_proc = None
            worker_stdout = subprocess.DEVNULL
            if stdout_path:
                stdout_file = Path(stdout_path)
                stdout_file.parent.mkdir(parents=True, exist_ok=True)
                if spec.get("redact_stdout"):
                    # The eligible worker stream keeps write-time redaction
                    # and the ready handshake. Keying on a resolved seat
                    # would skip capture when lookup failed.
                    filter_argv = [
                        sys.executable,
                        "-u",
                        str(SCRIPT_DIR / "goalflight_output_redact.py"),
                    ]
                    if serialize_stdout:
                        filter_argv.append("--lock")
                    if "a" in str(stdout_mode):
                        filter_argv.append("--append")
                    filter_argv.append(str(stdout_file))
                    ready_r, ready_w = os.pipe()
                    filter_env = os.environ.copy()
                    filter_env.pop(goalflight_dispatch_paths.WORKTREE_LOCK_FD_ENV, None)
                    filter_env.pop(goalflight_dispatch_paths.OCCUPANCY_LOCK_FD_ENV, None)
                    filter_env[goalflight_output_redact.READY_FD_ENV] = str(ready_w)
                    filter_proc = subprocess.Popen(
                        filter_argv,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        env=filter_env,
                        start_new_session=True,
                        close_fds=True,
                        pass_fds=(ready_w,),
                    )
                    os.close(ready_w)
                    try:
                        ready, _wp, _xp = select.select([ready_r], [], [], 5.0)
                        if not ready or not os.read(ready_r, 1):
                            raise RuntimeError(
                                "output redact filter did not become ready"
                            )
                    except Exception:
                        if filter_proc.poll() is None:
                            filter_proc.kill()
                        raise
                    finally:
                        os.close(ready_r)
                    if filter_proc.poll() is not None:
                        raise RuntimeError("output redact filter exited before worker start")
                    worker_stdout = filter_proc.stdin
                else:
                    # Direct file output removes the intermediary pipe
                    # buffer. For serialized worker tails, pass the flock
                    # through fd 1 so reconciliation waits for writer close.
                    worker_stdout = stack.enter_context(stdout_file.open(stdout_mode))
                    if serialize_stdout and fcntl is not None:
                        fcntl.flock(worker_stdout.fileno(), fcntl.LOCK_EX)
            stderr_f = (
                subprocess.STDOUT if stderr_mode == "stdout" else subprocess.DEVNULL
            )
            child_cwd = spec.get("cwd")
            if not isinstance(child_cwd, str) or not child_cwd.strip():
                child_cwd = None
            try:
                child = subprocess.Popen(
                    argv,
                    stdin=stdin_f,
                    stdout=worker_stdout,
                    stderr=stderr_f,
                    start_new_session=True,
                    close_fds=True,
                    cwd=child_cwd,
                    pass_fds=goalflight_dispatch_paths.pass_worktree_lock_fds(),
                )
            except Exception:
                if filter_proc is not None and filter_proc.stdin is not None:
                    filter_proc.stdin.close()
                raise
            if filter_proc is not None and filter_proc.stdin is not None:
                filter_proc.stdin.close()
        print(json.dumps({"pid": child.pid}, sort_keys=True), flush=True)
        return 0
    except Exception as e:
        print(json.dumps({"error": f"{type(e).__name__}: {e}"}, sort_keys=True), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(_cmd_spawn_daemon())
