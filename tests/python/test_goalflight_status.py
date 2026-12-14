#!/usr/bin/env python3
"""Tests for goalflight_status.py terse + this-repo-scoped surfaces."""
from __future__ import annotations

import io
import itertools
import json
import os
import sys
import time
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_status as S

_FAILS: list[str] = []


def check(name: str, cond: bool) -> None:
    print(f"{'PASS' if cond else 'FAIL'}  {name}")
    if not cond:
        _FAILS.append(name)


# check() deliberately records every failed condition instead of raising on the
# first, so one run reports all of them; main() turns that into exit 1 and the
# canonical suite (tests/run.sh routes this module as a direct script) goes red.
# pytest, however, calls the test functions directly and never reaches main(),
# so `pytest <file>::<test>` reported a guaranteed-false check as "1 passed".
# That is the invocation a worker uses to show a new test passing. This
# teardown reports failures recorded during each test to pytest while keeping
# the collect-them-all behaviour intact.
_REPORTED_FAILS = 0


def teardown_function(function) -> None:
    del function
    global _REPORTED_FAILS
    if len(_FAILS) > _REPORTED_FAILS:
        new = _FAILS[_REPORTED_FAILS:]
        _REPORTED_FAILS = len(_FAILS)
        raise AssertionError(f"{len(new)} failed check(s): {new}")


def sample_payload() -> dict:
    return {
        "schema": "goalflight.status.aggregate.v1",
        "capacity": {"operating_cap": 16},
        "capacity_state": {
            "leases": {
                "l1": {"state": "active", "project_root": "/repo/A"},
                "l2": {"state": "active", "project_root": "/repo/B"},
                "l3": {"state": "expired", "project_root": "/repo/A"},
            },
            "cooldowns": {},
        },
        "dispatch": {
            "records": [
                {"dispatch_id": "live1", "project_root": "/repo/A",
                 "classification": "expected_live", "agent": "codex",
                 "worker_pid": 111, "worker_still_alive": True,
                 "status_path": "/tmp/live1.json"},
                {"dispatch_id": "done1", "project_root": "/repo/A",
                 "classification": "complete", "agent": "grok",
                 "terminal_state": "complete"},
                {"dispatch_id": "amb1", "project_root": "/repo/A",
                 "classification": "unknown_no_pid", "agent": "codex"},
                {"dispatch_id": "other1", "project_root": "/repo/B",
                 "classification": "complete", "agent": "codex"},
            ],
            "surplus_processes": [],
        },
    }


def sample_pressure_payload() -> dict:
    payload = sample_payload()
    payload["rate_pressure"] = {
        "schema": "goalflight.rate-pressure.v1",
        "threshold": 3,
        "window_seconds": 600,
        "providers_under_pressure": [
            {
                "scope": "agent",
                "provider": "openai",
                "budget_key": "agent:codex",
                "count": 3,
                "labels": ["codex"],
                "current_caps": {"codex": 10},
                "recommended_caps": {"codex": 5},
                "fallback_providers": ["cursor", "grok"],
            }
        ],
    }
    return payload


def test_scope() -> None:
    p = S.scope_payload(sample_payload(), "/repo/A")
    ids = {r["dispatch_id"] for r in p["dispatch"]["records"]}
    check("scope keeps only this-project records", ids == {"live1", "done1", "amb1"})
    check("scope keeps only this-project leases", set(p["capacity_state"]["leases"]) == {"l1", "l3"})
    check("machine_active counts ALL projects", p["scope"]["machine_active_leases"] == 2)
    allp = S.scope_payload(sample_payload(), None)
    check("all-projects keeps every record", len(allp["dispatch"]["records"]) == 4)
    check("all-projects still reports machine count", allp["scope"]["machine_active_leases"] == 2)


def worktree_payload(repo_root: str, worktree_dir: str) -> dict:
    """A worktree-style ACP dispatch: the worker runs inside a leased pool seat
    (``worker_cwd``/``worktree_path`` = worktree dir) but the ledger
    record's ``project_root`` MUST be the main repo toplevel so the record stays
    in-scope. This is the exact data shape of the e21cda2 regression: if
    goalflight_acp_run recorded ``project_root=worker_cwd`` (the worktree dir)
    the record would be scoped OUT of ``status`` for its whole lifetime."""
    return {
        "schema": "goalflight.status.aggregate.v1",
        "capacity": {"operating_cap": 16},
        "capacity_state": {
            "leases": {
                # Lease already records the main-repo project_root (acp_run
                # line ~1084 uses str(project_root), not worker_cwd).
                "wl1": {"state": "active", "project_root": repo_root},
            },
            "cooldowns": {},
        },
        "dispatch": {
            "records": [
                {"dispatch_id": "wt-live", "project_root": repo_root,
                 "worktree_path": worktree_dir, "worker_cwd": worktree_dir,
                 "classification": "expected_live", "agent": "codex",
                 "worker_pid": 222, "worker_still_alive": True,
                 "status_path": f"{worktree_dir}/.goalflight-wt-live.status.json"},
            ],
            "surplus_processes": [],
        },
    }


def test_worktree_scope() -> None:
    repo_root = "/repo/A"
    worktree_dir = "/repo/A/worktrees/wt-live"
    # In-scope check: a worktree worker whose project_root is the main repo
    # toplevel survives scope_payload and is classified LIVE (exit 1), not
    # scoped-out-and-ambiguous (exit 2). This is the regression assertion.
    p = S.scope_payload(worktree_payload(repo_root, worktree_dir), repo_root)
    ids = {r["dispatch_id"] for r in p["dispatch"]["records"]}
    check("worktree record stays in-scope under main repo root", ids == {"wt-live"})
    check("worktree lease stays in-scope", set(p["capacity_state"]["leases"]) == {"wl1"})
    rec = S.find_record(p, "wt-live")
    check("worktree record is findable in-scope", rec is not None)
    check("worktree --done classifies LIVE (1), not ambiguous (2)",
          S.done_code(rec) == 1)

    # Regression guard: if acp_run had recorded the WORKTREE dir as project_root
    # (the e21cda2 bug), scoping to the main repo root would DROP the record and
    # --done would fall through to ambiguous (exit 2). Encode that the buggy
    # shape is exactly the failure mode the fix prevents.
    buggy = worktree_payload(repo_root, worktree_dir)
    for r in buggy["dispatch"]["records"]:
        r["project_root"] = worktree_dir  # the regression: project_root=worker_cwd
    bp = S.scope_payload(buggy, repo_root)
    check("buggy worktree-as-project_root WOULD be scoped out",
          S.find_record(bp, "wt-live") is None)

    # --done exit-code path end-to-end (mirrors test_cli wiring): a correctly
    # recorded worktree worker returns 1 (live), a buggy one returns 2 (ambig).
    orig_payload, orig_root = S.status_payload, S.this_project_root
    S.this_project_root = lambda: repo_root
    try:
        S.status_payload = lambda: worktree_payload(repo_root, worktree_dir)
        check("--done wt-live -> 1 (live, in-scope)", S.main(["--done", "wt-live"]) == 1)
        S.status_payload = lambda: buggy
        check("--done wt-live (buggy shape) -> 2 (scoped out, ambiguous)",
              S.main(["--done", "wt-live"]) == 2)
    finally:
        S.status_payload, S.this_project_root = orig_payload, orig_root


def test_worktree_scope_symlinked_root() -> None:
    """Symlink edge: when the repo path is reached via a symlink, both sides
    resolve consistently. this_project_root() and --project both call
    Path(...).resolve(); acp_run records str(Path(cfg.cwd).resolve()). So a
    record whose project_root is the RESOLVED real path stays in-scope even when
    the caller scopes via --project <symlink-path>, because --project resolves
    too. Assert the resolved real path is what scoping matches on."""
    with tempfile.TemporaryDirectory() as tmp:
        real = Path(tmp) / "real-repo"
        real.mkdir()
        link = Path(tmp) / "link-repo"
        try:
            link.symlink_to(real, target_is_directory=True)
        except (OSError, NotImplementedError):
            check("symlink edge skipped (unsupported platform)", True)
            return
        real_root = str(real.resolve())
        worktree_dir = str(real / "worktrees" / "wt-sym")
        payload = worktree_payload(real_root, worktree_dir)

        # Scope using the resolved real path: in-scope.
        p = S.scope_payload(payload, real_root)
        check("symlinked-repo worktree record in-scope via resolved root",
              S.find_record(p, "wt-live") is not None)

        # Caller passes the SYMLINK path via --project; main() resolves it to the
        # same real path, so the record still matches.
        orig_payload = S.status_payload
        S.status_payload = lambda: worktree_payload(real_root, worktree_dir)
        try:
            check("--project <symlink> --done wt-live -> 1 (resolves to real root)",
                  S.main(["--project", str(link), "--done", "wt-live"]) == 1)
        finally:
            S.status_payload = orig_payload


def test_done_code() -> None:
    recs = {r["dispatch_id"]: r for r in sample_payload()["dispatch"]["records"]}
    check("live -> 1", S.done_code(recs["live1"]) == 1)
    check("terminal complete -> 0", S.done_code(recs["done1"]) == 0)
    check("terminal marker + worker dead -> 0", S.done_code({
        "classification": "complete",
        "terminal_state": "complete",
        "worker_pid": 333,
        "worker_still_alive": False,
    }) == 0)
    check("unknown_no_pid -> 2", S.done_code(recs["amb1"]) == 2)
    check("controller_dead no pid -> 0",
          S.done_code({"state": "controller_dead", "classification": "controller_dead"}) == 0)
    check("controller_dead live pid still terminal -> 0",
          S.done_code({
              "state": "controller_dead",
              "classification": "controller_dead",
              "worker_pid": 333,
              "worker_still_alive": True,
          }) == 0)
    detached_controller_dead = {
        "dispatch_id": "detached-live-controller-dead",
        "state": "orphaned",
        "reason": "controller_dead",
        "detached": True,
        "agent": "codex",
        "worker_pid": 444,
        "worker_identity": {"start_token": "test:444:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
        "project_root": "/repo/A",
        "started_at": S.goalflight_ledger.utc_now(),
    }
    orig_read_records = S.goalflight_ledger.read_records
    orig_identity_matches = S.goalflight_ledger.identity_matches
    read_record_kwargs = []
    try:
        S.goalflight_ledger.read_records = lambda **kwargs: read_record_kwargs.append(kwargs) or [detached_controller_dead]
        S.goalflight_ledger.identity_matches = lambda _record: (True, "live")
        rows = S.goalflight_ledger.status_payload()["records"]
        check("detached controller_dead live classified expected_live",
              rows[0].get("classification") == "expected_live")
        check("detached controller_dead live terminal unknown",
              rows[0].get("terminal_state") == "unknown")
        check("detached controller_dead live --done -> 1",
              S.done_code(rows[0]) == 1)

        S.goalflight_ledger.identity_matches = lambda _record: (False, "dead")
        dead_rows = S.goalflight_ledger.status_payload()["records"]
        check("detached controller_dead dead worker classified worker_dead",
              dead_rows[0].get("classification") == "worker_dead")
        check("detached controller_dead dead worker terminal worker_dead",
              dead_rows[0].get("terminal_state") == "worker_dead")
        check(
            "ledger status requests recent window",
            read_record_kwargs == [
                {"recent_window_days": S.goalflight_ledger.STATUS_RECENT_WINDOW_DAYS, "vanished": "absent"},
                {"recent_window_days": S.goalflight_ledger.STATUS_RECENT_WINDOW_DAYS, "vanished": "absent"},
            ],
        )
    finally:
        S.goalflight_ledger.read_records = orig_read_records
        S.goalflight_ledger.identity_matches = orig_identity_matches
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "detached-success.tail"
        started = S.goalflight_ledger.utc_now()
        tail.write_text(
            "work finished\nCOMPLETE: detached-success-controller-dead\n",
            encoding="utf-8",
        )
        success_record = {
            **detached_controller_dead,
            "dispatch_id": "detached-success-controller-dead",
            "stdout_path": str(tail),
            "started_at": started,
        }
        orig_identity_matches = S.goalflight_ledger.identity_matches
        try:
            S.goalflight_ledger.identity_matches = lambda _record: (False, "dead")
            success_row = {
                **success_record,
                "classification": S.goalflight_ledger.classify(success_record),
                "terminal_state": "worker_dead",
            }
            reconciled = S._reconcile_output_tail_record(success_row)
            check("detached controller_dead dead worker + COMPLETE tail -> complete",
                  reconciled.get("classification") == "complete")
            check("detached controller_dead reconciled --done -> 0",
                  S.done_code(reconciled) == 0)
        finally:
            S.goalflight_ledger.identity_matches = orig_identity_matches
    timeout_summary = {
        "dispatch_id": "timeout-live",
        "classification": "idle_timeout",
        "agent": "codex",
        "worker_pid": 333,
        "worker_still_alive": True,
    }
    timeout_raw = {
        **timeout_summary,
        "worker_identity": {"start_token": "test:333:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
    }
    orig_read_records = S.goalflight_ledger.read_records
    orig_read_record = S.goalflight_ledger.read_record
    orig_identity_matches = S.goalflight_ledger.identity_matches
    orig_pid_alive = S.goalflight_compat.pid_alive
    try:
        captured: list[dict] = []

        def identity_live(record: dict) -> tuple[bool, str]:
            captured.append(record)
            return True, "live"

        S.goalflight_ledger.read_record = lambda _dispatch_id: timeout_raw
        S.goalflight_ledger.identity_matches = identity_live
        check("idle_timeout refreshes raw identity before live", S.done_code(timeout_summary) == 1)
        check("idle_timeout liveness used raw identity", captured and captured[-1] is timeout_raw)

        S.goalflight_ledger.identity_matches = lambda record: (False, "dead")
        check("idle_timeout stale cached worker -> 0", S.done_code(timeout_summary) == 0)

        S.goalflight_ledger.read_record = lambda _dispatch_id: None
        S.goalflight_compat.pid_alive = lambda _pid: False
        check("idle_timeout cached flag without identity -> 0", S.done_code(timeout_summary) == 0)
    finally:
        S.goalflight_ledger.read_records = orig_read_records
        S.goalflight_ledger.read_record = orig_read_record
        S.goalflight_ledger.identity_matches = orig_identity_matches
        S.goalflight_compat.pid_alive = orig_pid_alive
    watcher_summary = {
        "dispatch_id": "watcher-live",
        "state": "watcher_stopped",
        "classification": "watcher_stopped",
        "agent": "codex",
        "worker_pid": 444,
        "worker_still_alive": True,
    }
    watcher_raw = {
        **watcher_summary,
        "worker_identity": {"start_token": "test:444:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
    }
    orig_read_records = S.goalflight_ledger.read_records
    orig_read_record = S.goalflight_ledger.read_record
    orig_identity_matches = S.goalflight_ledger.identity_matches
    orig_pid_alive = S.goalflight_compat.pid_alive
    try:
        captured = []

        def identity_live(record: dict) -> tuple[bool, str]:
            captured.append(record)
            return True, "live"

        S.goalflight_ledger.read_record = lambda _dispatch_id: watcher_raw
        S.goalflight_ledger.identity_matches = identity_live
        check("watcher_stopped live marker -> 1", S.done_code(watcher_summary) == 1)
        check("watcher_stopped liveness used raw identity", captured and captured[-1] is watcher_raw)
        check(
            "ledger watcher_stopped live classified expected_live",
            S.goalflight_ledger.classify(watcher_raw) == "expected_live",
        )

        S.goalflight_ledger.identity_matches = lambda record: (False, "dead")
        check("watcher_stopped dead marker -> 0", S.done_code(watcher_summary) == 0)
        check(
            "watcher_stopped expected_live stale rechecks to 0",
            S.done_code({**watcher_summary, "classification": "expected_live"}) == 0,
        )
        check(
            "ledger watcher_stopped dead classified terminal",
            S.goalflight_ledger.classify(watcher_raw) == "watcher_stopped",
        )
    finally:
        S.goalflight_ledger.read_records = orig_read_records
        S.goalflight_ledger.read_record = orig_read_record
        S.goalflight_ledger.identity_matches = orig_identity_matches
        S.goalflight_compat.pid_alive = orig_pid_alive
    check("stale_dead -> 0", S.done_code({"classification": "stale_dead"}) == 0)
    check("stale_* -> 2", S.done_code({"classification": "stale_pid_reuse"}) == 2)
    check("missing classification -> 2 (do not claim done)", S.done_code({}) == 2)
    check(
        "running no terminal marker -> 2",
        S.done_code(
            {
                "dispatch_id": "between-turn",
                "state": "running",
                "classification": "running",
                "worker_pid": 333,
                "worker_still_alive": True,
            }
        )
        == 2,
    )


def test_archived_id_status_and_wait_use_read_record_fallback() -> None:
    archived = {
        "dispatch_id": "archived-status",
        "state": "complete",
        "terminal_state": "complete",
    }
    original_read_record = S.goalflight_ledger.read_record
    original_read_records = S.goalflight_ledger.read_records
    try:
        S.goalflight_ledger.read_record = lambda dispatch_id: (
            archived if dispatch_id == "archived-status" else None
        )
        S.goalflight_ledger.read_records = lambda **_kwargs: []
        check(
            "status by archived id uses read_record",
            S._raw_ledger_record_for_dispatch("archived-status") == archived,
        )
        check(
            "wait by archived id uses read_record",
            S._wait_raw_record("archived-status") == archived,
        )
        check(
            "status by archived id renders read_record row",
            S.find_record_or_read({"dispatch": {"records": []}}, "archived-status", None)[
                "classification"
            ] == "complete",
        )
    finally:
        S.goalflight_ledger.read_record = original_read_record
        S.goalflight_ledger.read_records = original_read_records


def test_dispatch_read_falls_back_when_archival_moves_canonical_row() -> None:
    import goalflight_messages

    with tempfile.TemporaryDirectory() as temp_dir:
        state_dir = Path(temp_dir) / "state"
        dispatch_id = "move-during-read"
        record = {
            "dispatch_id": dispatch_id, "state": "complete",
            "terminal_state": "complete", "project_root": "/repo",
        }
        with mock.patch.dict(os.environ, {"GOALFLIGHT_STATE_DIR": str(state_dir)}):
            source = S.goalflight_ledger.write_record(record)
            archived = S.goalflight_ledger.runs_archive_dir() / "2026-11" / source.name
            archived.parent.mkdir(parents=True)
            read = Path.read_text

            def move_before_read(path, *args, **kwargs):
                if path == source:
                    source.replace(archived)
                return read(path, *args, **kwargs)

            with (
                mock.patch.object(Path, "read_text", move_before_read),
                mock.patch.object(S, "reconcile_fast_plane_record", side_effect=lambda row: row),
                mock.patch.object(goalflight_messages, "emit_wake_entry_notice", return_value=None),
            ):
                assert S.goalflight_ledger.read_record(dispatch_id) == record
                source.write_text(json.dumps(record))
                output = io.StringIO()
                with redirect_stdout(output):
                    rc = S.main(["--all-projects", "--dispatch", dispatch_id])
                assert rc == 0
                assert dispatch_id in output.getvalue()


def test_dispatch_lookup_reads_only_named_ledger_row() -> None:
    import goalflight_messages

    with tempfile.TemporaryDirectory() as temp_dir:
        state_dir = Path(temp_dir) / "state"
        runs_dir = state_dir / "runs.d"
        runs_dir.mkdir(parents=True)
        for index in range(2048):
            (runs_dir / f"noise-{index:04d}.json").write_text(
                json.dumps({"dispatch_id": f"noise-{index:04d}", "state": "complete"}),
                encoding="utf-8",
            )
        dispatch_id = "target-row"
        target_path = runs_dir / (
            S.goalflight_compat.safe_dispatch_filename(dispatch_id) + ".json"
        )
        target_path.write_text(
            json.dumps(
                {
                    "dispatch_id": dispatch_id,
                    "state": "complete",
                    "terminal_state": "complete",
                    "project_root": "/repo",
                }
            ),
            encoding="utf-8",
        )

        reads: list[str] = []
        parses: list[str] = []
        walks: list[str] = []
        original_read_text = Path.read_text
        original_loads = S.goalflight_ledger.json.loads
        original_listdir = os.listdir
        original_scandir = os.scandir

        def count_read_text(path: Path, *args, **kwargs):
            if path.parent == runs_dir:
                reads.append(path.name)
            return original_read_text(path, *args, **kwargs)

        def count_loads(value, *args, **kwargs):
            parses.append(value)
            return original_loads(value, *args, **kwargs)

        def is_runs_dir(path):
            try:
                return Path(path) == runs_dir
            except TypeError:
                return False

        def count_listdir(path="."):
            if is_runs_dir(path):
                walks.append("listdir")
            return original_listdir(path)

        def count_scandir(path="."):
            if is_runs_dir(path):
                walks.append("scandir")
            return original_scandir(path)

        with (
            mock.patch.dict(
                os.environ,
                {
                    "GOALFLIGHT_STATE_DIR": str(state_dir),
                    "GOALFLIGHT_MESSAGES_DIR": str(state_dir / "messages"),
                },
            ),
            mock.patch.object(
                S,
                "status_payload",
                side_effect=AssertionError("--dispatch must not build aggregate status"),
            ),
            mock.patch.object(
                S.goalflight_ledger,
                "read_records",
                side_effect=AssertionError("--dispatch must not scan the ledger"),
            ),
            mock.patch.object(S, "reconcile_fast_plane_record", side_effect=lambda row: row),
            mock.patch.object(goalflight_messages, "emit_wake_entry_notice", return_value=None),
            mock.patch.object(Path, "read_text", count_read_text),
            mock.patch.object(S.goalflight_ledger.json, "loads", side_effect=count_loads),
            mock.patch.object(os, "listdir", count_listdir),
            mock.patch.object(os, "scandir", count_scandir),
        ):
            output = io.StringIO()
            with redirect_stdout(output):
                rc = S.main(["--all-projects", "--dispatch", dispatch_id])
            check("large-ledger --dispatch returns 0", rc == 0)
            check("large-ledger --dispatch renders target", dispatch_id in output.getvalue())
            check("large-ledger --dispatch reads one ledger file", reads == [target_path.name])
            check("large-ledger --dispatch parses one record", len(parses) == 1)
            check("large-ledger --dispatch does not walk the directory", walks == [])

            output = io.StringIO()
            with redirect_stdout(output):
                unknown_rc = S.main(["--all-projects", "--dispatch", "unknown-row"])
            check("unknown --dispatch returns nonzero", unknown_rc == 2)
            check("unknown --dispatch reports unknown", "unknown" in output.getvalue())
            check("unknown --dispatch does not parse other records", len(parses) == 1)
            check("unknown --dispatch does not walk the directory", walks == [])


def test_dispatch_lookup_preserves_dead_session_and_worktree_hints() -> None:
    import goalflight_messages

    for session_field in ("codex_session_id", "engine_session_id"):
        record = {
            "dispatch_id": "dead-with-work",
            "state": "worker_dead",
            "terminal_state": "worker_dead",
            "agent": "codex",
            session_field: "session-123",
            "worktree_path": "/repo/worktree",
            "reason": "unharvested_work:committed",
        }
        with (
            mock.patch.object(S.goalflight_ledger, "read_record", return_value=record),
            mock.patch.object(S.goalflight_ledger, "classify", return_value="worker_dead"),
            mock.patch.object(S, "reconcile_fast_plane_record", side_effect=lambda row: row),
            mock.patch.object(goalflight_messages, "emit_wake_entry_notice", return_value=None),
        ):
            output = io.StringIO()
            with redirect_stdout(output):
                rc = S.main(["--all-projects", "--dispatch", "dead-with-work"])

        assert rc == 0
        assert "resumable (session session-123)" in output.getvalue()
        assert "UNHARVESTED WORK (a commit) in /repo/worktree" in output.getvalue()


def test_dashboard_status_requests_recent_window() -> None:
    calls = []
    original_read_records = S.goalflight_ledger.read_records
    try:
        S.goalflight_ledger.read_records = lambda **kwargs: calls.append(kwargs) or [
            {"dispatch_id": "dashboard-recent", "state": "queued", "project_root": "/repo"}
        ]
        rows = S._dashboard_status_records(None)
        check("dashboard retained test row", [row["dispatch_id"] for row in rows] == ["dashboard-recent"])
        check(
            "dashboard status requests recent window",
            calls == [{
                "recent_window_days": S.goalflight_ledger.STATUS_RECENT_WINDOW_DAYS,
                "vanished": "absent",
            }],
        )
    finally:
        S.goalflight_ledger.read_records = original_read_records


def test_output_tail_reconciles_success_marker_after_watcher_death() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tail = Path(tmp) / "dead-worker.tail"
        tail.write_text(
            "work finished\nCOMPLETE: tail-reconciled — done from tail\n",
            encoding="utf-8",
        )
        started = S.goalflight_ledger.utc_now()
        record = {
            "dispatch_id": "tail-reconciled",
            "classification": "stale_dead",
            "state": "running",
            "terminal_state": "unknown",
            "agent": "codex",
            "worker_pid": 999999,
            "worker_identity": {"start_token": "test:999:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
            "stdout_path": str(tail),
            "started_at": started,
        }
        orig_identity_matches = S.goalflight_ledger.identity_matches
        try:
            S.goalflight_ledger.identity_matches = lambda _record: (False, "dead")
            reconciled = S._reconcile_output_tail_record(record)
            check("stale dead + final COMPLETE tail -> complete",
                  reconciled.get("classification") == "complete")
            check("reconciled status is terminal success",
                  reconciled.get("terminal_state") == "complete" and S.done_code(reconciled) == 0)
            check("raw stale signal retained",
                  reconciled.get("raw_classification") == "stale_dead")
            check("dead-worker reconciliation records gate reason",
                  reconciled.get("output_tail_reconciliation", {}).get("promoted") is True)

            prompt = Path(tmp) / "assembled.prompt"
            prompt.write_text(
                "COMPLETE: tail-reconciled — echoed instruction\n",
                encoding="utf-8",
            )
            tail.write_text(
                "COMPLETE: tail-reconciled — echoed instruction\n",
                encoding="utf-8",
            )
            os.chmod(prompt, 0o000)
            try:
                unreadable_prompt = S._reconcile_output_tail_record(
                    {**record, "prompt_path": str(prompt)}
                )
            finally:
                os.chmod(prompt, 0o600)
            check(
                "unreadable prompt keeps echoed COMPLETE indeterminate",
                unreadable_prompt.get("classification") == "stale_dead"
                and unreadable_prompt.get("terminal_marker") is None,
            )
            check(
                "unreadable prompt reason surfaced",
                unreadable_prompt.get("output_tail_reconciliation", {}).get("reason")
                == "prompt_unreadable",
            )

            tail.write_text(
                "quota exceeded: usage limit reached\n"
                "COMPLETE: signals-lifecycle-audit\n",
                encoding="utf-8",
            )
            foreign = S._reconcile_output_tail_record(record)
            check(
                "foreign marker cannot outrank quota/error evidence",
                foreign.get("classification") == "stale_dead"
                and foreign.get("terminal_marker") is None,
            )

            tail.write_text(
                "work finished\nCOMPLETE: tail-reconciled — done from tail\n",
                encoding="utf-8",
            )

            S.goalflight_ledger.identity_matches = lambda _record: (True, "live")
            fresh_live = S._reconcile_output_tail_record({**record, "classification": "watcher_stopped"})
            check("live worker with fresh terminal tail does not reconcile complete",
                  fresh_live.get("classification") == "watcher_stopped")
            check("fresh live unpromoted record carries NO terminal_marker signal",
                  fresh_live.get("terminal_marker") is None and fresh_live.get("terminal_marker_source") is None)
            check("fresh live marker kept as diagnostic observed_marker only",
                  fresh_live.get("output_tail_reconciliation", {}).get("observed_marker", {}).get("kind") == "COMPLETE")
            check("fresh live reconciliation is explicitly unpromoted",
                  fresh_live.get("output_tail_reconciliation", {}).get("promoted") is False)
            check("fresh live worker is NOT false-done (done_code != 0)",
                  S.done_code(fresh_live) != 0)

            os.utime(
                tail,
                (
                    time.time() - S._OUTPUT_TAIL_IDLE_RECONCILE_S - 5,
                    time.time() - S._OUTPUT_TAIL_IDLE_RECONCILE_S - 5,
                ),
            )
            idle_live = dict(record)
            idle_live.pop("started_at", None)
            idle_live["classification"] = "idle_timeout"
            idle_reconciled = S._reconcile_output_tail_record(idle_live)
            check("live worker with idle terminal tail stays live",
                  idle_reconciled.get("classification") == "idle_timeout")
            check("idle live reconciliation is explicitly unpromoted",
                  idle_reconciled.get("output_tail_reconciliation", {}).get("promoted") is False)
            check("idle live reconciliation records alive reason",
                  str(idle_reconciled.get("output_tail_reconciliation", {}).get("reason", "")).startswith("worker_alive_tail_idle:"))

            no_identity = dict(record)
            no_identity.pop("worker_identity", None)
            no_identity.pop("started_at", None)
            no_identity["classification"] = "watcher_stopped"
            no_identity_reconciled = S._reconcile_output_tail_record(no_identity)
            check("terminal tail without identity does not reconcile complete",
                  no_identity_reconciled.get("classification") == "watcher_stopped")
            check("identity-unavailable reconciliation reason surfaced",
                  no_identity_reconciled.get("output_tail_reconciliation", {}).get("reason") == "liveness_indeterminate")
        finally:
            S.goalflight_ledger.identity_matches = orig_identity_matches

        future = dict(record)
        future["started_at"] = "2999-01-01T00:00:00+00:00"
        unchanged = S._reconcile_output_tail_record(future)
        check("implausible old tail mtime does not reconcile",
              unchanged.get("classification") == "stale_dead")


def _status_outbox_fixture(base: Path, dispatch_id: str) -> tuple[Path, Path, dict, str]:
    import goalflight_journal
    import goalflight_messages

    import subprocess

    project = base / "project"
    project.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=project, check=True)
    dispatch_dir = base / "state" / "dispatch"
    outbox = dispatch_dir / f"{dispatch_id}.questions"
    outbox.mkdir(parents=True)
    env = {
        "GOALFLIGHT_STATE_DIR": str(base / "state"),
        "GOALFLIGHT_DISPATCH_DIR": str(dispatch_dir),
        "GOALFLIGHT_MESSAGES_DIR": str(base / "messages"),
        "GOALFLIGHT_QUESTION_OUTBOX_DIR": str(outbox),
        "GOALFLIGHT_JOURNAL_DIR": str(base / "journal"),
        "GOALFLIGHT_TASK_STORE_DIR": str(base / "task-store"),
        "GOALFLIGHT_WAKE_LEDGER_DIR": str(base / "wake-ledger"),
        "GOALFLIGHT_DISPATCH_ID": dispatch_id,
    }
    with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(
        goalflight_messages,
        "_worker_journal_projection",
        return_value=((), RuntimeError("worker journal denied")),
    ):
        goalflight_journal.open_or_create_journal(project)
        posted = goalflight_messages.post_message(
            dispatch_id=dispatch_id,
            msg_type="user_need",
            payload={"text": "recover after watcher exit", "project_root": str(project)},
            messages_dir=Path(env["GOALFLIGHT_MESSAGES_DIR"]),
            source={"node": "local", "adapter": "pytest", "transport": "worker"},
        )
    record_path = outbox / "journal" / "journal-00000000000000000001.delivery"
    old_mtime = time.time() - 60
    os.utime(record_path, (old_mtime, old_mtime))
    return project, outbox, env, posted["envelope"]["id"]


def test_status_reconcile_drains_old_outbox_after_watcher_exit() -> None:
    import goalflight_journal
    import goalflight_messages

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        dispatch_id = "dead-watcher-running-outbox"
        project, _outbox, env, event_id = _status_outbox_fixture(base, dispatch_id)
        dead_watcher_pid = 2_147_483_647
        check("fixture watcher process has exited", not S.goalflight_compat.pid_alive(dead_watcher_pid))
        project_kwargs: list[dict] = []
        original_project = goalflight_messages.project_worker_journal_outbox

        def capture_project(worker_id: str, **kwargs) -> int:
            project_kwargs.append(kwargs)
            return original_project(worker_id, **kwargs)

        with mock.patch.dict(os.environ, {**env, "GOALFLIGHT_DISPATCH_ID": ""}, clear=False):
            with mock.patch.object(
                goalflight_messages,
                "project_worker_journal_outbox",
                side_effect=capture_project,
            ):
                reconciled = S.reconcile_fast_plane_record(
                    {
                        "dispatch_id": dispatch_id,
                        "state": "running",
                        "classification": "expected_live",
                        "watcher_pid": dead_watcher_pid,
                    }
                )
            rows = goalflight_journal.Journal(project).read_all(
                "SELECT event_uuid, projected_at FROM delivery_events WHERE event_uuid = ?",
                (event_id,),
            )
        check("status reconciliation retains the running row", reconciled["state"] == "running")
        check(
            "status uses the canonical outbox path without redundant path validation",
            len(project_kwargs) == 1 and "outbox_dir" not in project_kwargs[0],
        )
        check(
            "status poll drains an old outbox for a running row",
            len(rows) == 1 and rows[0]["projected_at"] is not None,
        )


def test_concurrent_watcher_and_status_outbox_drain_projects_once() -> None:
    import threading

    import goalflight_journal
    import goalflight_messages
    import goalflight_watch

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        dispatch_id = "concurrent-watcher-status-outbox"
        project, outbox, env, event_id = _status_outbox_fixture(base, dispatch_id)
        status_drain_called = threading.Event()
        start = threading.Barrier(3)
        errors: list[BaseException] = []
        original_project = goalflight_messages.project_worker_journal_outbox

        def tracked_project(worker_id: str, **kwargs) -> int:
            if threading.current_thread().name == "status-outbox-poll":
                status_drain_called.set()
            return original_project(worker_id, **kwargs)

        def run_status_poll() -> None:
            try:
                start.wait(timeout=3)
                S.reconcile_fast_plane_record(
                    {
                        "dispatch_id": dispatch_id,
                        "state": "running",
                        "classification": "expected_live",
                        "watcher_pid": 99999998,
                    }
                )
            except BaseException as exc:
                errors.append(exc)

        def run_watcher_pass() -> None:
            try:
                start.wait(timeout=3)
                goalflight_watch.consume_worker_journal_outbox(outbox, dispatch_id)
            except BaseException as exc:
                errors.append(exc)

        with mock.patch.dict(os.environ, {**env, "GOALFLIGHT_DISPATCH_ID": ""}, clear=False), mock.patch.object(
            goalflight_messages,
            "project_worker_journal_outbox",
            side_effect=tracked_project,
        ):
            status_thread = threading.Thread(target=run_status_poll, name="status-outbox-poll")
            watcher_thread = threading.Thread(target=run_watcher_pass, name="watcher-outbox-pass")
            status_thread.start()
            watcher_thread.start()
            start.wait(timeout=3)
            status_thread.join(timeout=5)
            watcher_thread.join(timeout=5)
            rows = goalflight_journal.Journal(project).read_all(
                "SELECT event_uuid, projected_at FROM delivery_events WHERE event_uuid = ?",
                (event_id,),
            )
        check("concurrent status poll attempted an outbox drain", status_drain_called.is_set())
        check("concurrent watcher and status threads completed", not status_thread.is_alive() and not watcher_thread.is_alive() and not errors)
        check(
            "concurrent watcher and status drain project exactly once",
            len(rows) == 1 and rows[0]["projected_at"] is not None,
        )
def test_done_reconciles_complete_after_frozen_blocked_attention() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "idle-blocked-then-complete"
        tail = root / "worker.tail"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n"
            f"COMPLETE: {dispatch_id} — finished work\n",
            encoding="utf-8",
        )
        status_path = root / "worker.status.json"
        status_path.write_text(
            json.dumps(
                {
                    "dispatch_id": dispatch_id,
                    "state": "watcher_stopped",
                    "tail_path": str(tail),
                    "terminal_pending_state": "blocked",
                    "attention_marker": {
                        "kind": "BLOCKED",
                        "dispatch_id": dispatch_id,
                        "sequence": 1,
                        "text": f"{dispatch_id} — waiting for controller",
                    },
                }
            ),
            encoding="utf-8",
        )
        identity = {"pid": 43211, "start_token": "test:43211:generation-1"}
        record = {
            "dispatch_id": dispatch_id,
            "project_root": str(root),
            "agent": "codex",
            "state": "blocked",
            "terminal_state": "blocked",
            "worker_pid": identity["pid"],
            "worker_identity": identity,
            "stdout_path": str(tail),
            "status_path": str(status_path),
            "started_at": S.goalflight_ledger.utc_now(),
        }
        saved_identity = S.goalflight_ledger.identity_matches
        S.goalflight_ledger.identity_matches = lambda _record: (False, "dead")
        try:
            row = S._dashboard_status_row(record)
            reconciled = S.reconcile_fast_plane_record(row)
        finally:
            S.goalflight_ledger.identity_matches = saved_identity

    check("done refreshes attention tail after watcher exit", reconciled.get("state") == "complete")
    check("done reports reconciled completion", S._terminal_done_code(reconciled) == 0)


def test_live_complete_tail_clears_superseded_blocked_attention() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        dispatch_id = "live-blocked-then-complete"
        tail = root / "worker.tail"
        tail.write_text(
            f"BLOCKED: {dispatch_id} — waiting for controller\n"
            f"COMPLETE: {dispatch_id} — finished work\n",
            encoding="utf-8",
        )
        record = {
            "dispatch_id": dispatch_id,
            "classification": "watcher_stopped",
            "state": "watcher_stopped",
            "terminal_pending_state": "blocked",
            "attention_marker": {
                "kind": "BLOCKED",
                "dispatch_id": dispatch_id,
                "sequence": 1,
                "text": f"{dispatch_id} — waiting for controller",
            },
            "worker_identity": {"pid": 43212, "start_token": "test:43212:generation-1"},
            "tail_path": str(tail),
        }
        saved_identity = S.goalflight_ledger.identity_matches
        S.goalflight_ledger.identity_matches = lambda _record: (True, "live")
        try:
            reconciled = S._reconcile_output_tail_record(record)
        finally:
            S.goalflight_ledger.identity_matches = saved_identity

    check("live COMPLETE tail clears stale BLOCKED attention", "attention_marker" not in reconciled)
    check("live COMPLETE tail remains nonterminal", S.done_code(reconciled, worker_alive=True) == 1)
    check("live COMPLETE tail is not promoted", reconciled.get("terminal_marker") is None)
    repeated = S._reconcile_output_tail_record(reconciled)
    check("repeated wait does not wake on superseded attention", S.done_code(repeated, worker_alive=True) == 1)


def test_idle_timeout_live_hint_rendered() -> None:
    orig_identity_matches = S.goalflight_ledger.identity_matches
    payload = sample_payload()
    payload["dispatch"]["records"].append(
        {
            "dispatch_id": "timeout-live",
            "project_root": "/repo/A",
            "classification": "idle_timeout",
            "agent": "codex",
            "worker_pid": 333,
            "worker_still_alive": True,
            "worker_identity": {"start_token": "test:333:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
            "status_path": "/tmp/timeout-live.json",
        }
    )
    try:
        S.goalflight_ledger.identity_matches = lambda record: (True, "live")
        digest = "\n".join(S.render_text(S.scope_payload(payload, "/repo/A"), 10))
        check("idle-timeout live worker counted running", digest.splitlines()[0].startswith("A: running2"))
        check("idle-timeout live worker hint rendered",
              "worker still alive - re-attach via goalflight_status.py --wait timeout-live" in digest)
    finally:
        S.goalflight_ledger.identity_matches = orig_identity_matches


def _single_status_record_payload(record: dict) -> dict:
    return {
        "capacity": {"operating_cap": 16},
        "capacity_state": {"leases": {}, "cooldowns": {}},
        "dispatch": {"records": [record]},
        "scope": {"project_root": "/repo/A", "machine_active_leases": 0},
    }


def test_effective_account_status_line_regression_pair() -> None:
    record = {
        "dispatch_id": "seatprobe",
        "classification": "complete",
        "terminal_state": "complete",
        "agent": "codex",
        "status_path": "/tmp/seatprobe.status.json",
    }
    absent = "\n".join(S.render_text(_single_status_record_payload(record), 10))
    absent_none = "\n".join(
        S.render_text(
            _single_status_record_payload({**record, "effective_account": None}),
            10,
        )
    )
    expected_absent_line = (
        f"  {'seatprobe':<30} complete codex  /tmp/seatprobe.status.json"
    )
    assert absent == absent_none
    assert expected_absent_line in absent.splitlines()

    present = S.render_text(
        _single_status_record_payload(
            {**record, "effective_account": "seat-a"}
        ),
        10,
    )
    assert (
        f"  {'seatprobe':<30} complete codex [account seat-a]  "
        "/tmp/seatprobe.status.json"
    ) in present


def test_rate_pressure_warning_rendered() -> None:
    digest = "\n".join(S.render_text(sample_pressure_payload(), 10))
    check("digest surfaces adaptive rate-pressure warning",
          "warning: adaptive rate pressure agent:codex" in digest)
    check("digest shows reduced codex cap", "codex 10->5" in digest)


def test_queue_pending_without_drainer_warns_in_json_and_text() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        old_env = os.environ.copy()
        orig_launchd = S._launchd_drainer_loaded
        orig_process = S._drain_process_running
        try:
            os.environ["GOALFLIGHT_STATE_DIR"] = str(Path(tmp) / "state")
            queue_dir = Path(tmp) / "state" / "dispatch-queue"
            queue_dir.mkdir(parents=True)
            (queue_dir / "pending.json").write_text("{}", encoding="utf-8")
            S._launchd_drainer_loaded = lambda: False
            S._drain_process_running = lambda: False

            payload = S.status_payload()
            warnings = payload.get("warnings", [])
            digest = "\n".join(S.render_text(payload, 10))
        finally:
            S._launchd_drainer_loaded = orig_launchd
            S._drain_process_running = orig_process
            os.environ.clear()
            os.environ.update(old_env)

        check("pending queue without drainer emits one warning", len(warnings) == 1)
        check("pending queue warning code stable",
              warnings and warnings[0].get("code") == "queue_pending_no_drainer")
        check("pending queue warning includes depth",
              warnings and warnings[0].get("queue_depth") == 1)
        check("pending queue warning text rendered",
              "WARN queue_pending_no_drainer" in digest)
        check("pending queue warning remedy rendered",
              "restore the scheduled drainer" in digest)


def test_queue_pending_warning_silent_when_empty_or_drainer_live() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        old_env = os.environ.copy()
        orig_launchd = S._launchd_drainer_loaded
        orig_process = S._drain_process_running
        try:
            os.environ["GOALFLIGHT_STATE_DIR"] = str(Path(tmp) / "state")
            queue_dir = Path(tmp) / "state" / "dispatch-queue"
            queue_dir.mkdir(parents=True)
            S._launchd_drainer_loaded = lambda: False
            S._drain_process_running = lambda: False
            check("empty queue emits no drainer warning", S._queue_drainer_warnings() == [])

            (queue_dir / "pending.json").write_text("{}", encoding="utf-8")
            S._launchd_drainer_loaded = lambda: True
            S._drain_process_running = lambda: False
            check("loaded drain agent suppresses queue warning", S._queue_drainer_warnings() == [])

            S._launchd_drainer_loaded = lambda: False
            S._drain_process_running = lambda: True
            check("running drain process suppresses queue warning", S._queue_drainer_warnings() == [])
        finally:
            S._launchd_drainer_loaded = orig_launchd
            S._drain_process_running = orig_process
            os.environ.clear()
            os.environ.update(old_env)


def test_queue_pending_with_unobservable_drainer_reports_unknown() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        old_env = os.environ.copy()
        try:
            os.environ["GOALFLIGHT_STATE_DIR"] = str(Path(tmp) / "state")
            os.environ["PATH"] = ""
            queue_dir = Path(tmp) / "state" / "dispatch-queue"
            queue_dir.mkdir(parents=True)
            (queue_dir / "pending.json").write_text("{}", encoding="utf-8")

            check("missing launchctl is unknown", S._launchd_drainer_loaded() is None)
            check("missing ps is unknown", S._drain_process_running() is None)
            check("boolean drainer caller fails safe", S._drainer_live() is True)
            warnings = S._queue_drainer_warnings()
        finally:
            os.environ.clear()
            os.environ.update(old_env)

        check("unknown drainer emits one warning", len(warnings) == 1)
        check(
            "unknown drainer warning code stable",
            warnings[0].get("code") == "queue_drainer_unknown",
        )
        check(
            "unknown drainer does not prescribe duplicate launch",
            "restore the scheduled drainer" not in str(warnings[0].get("remedy")),
        )


def test_drain_process_running_matches_only_real_invocation() -> None:
    """_drain_process_running must match a real `goalflight_dispatch.py drain`
    argv only -- never a lookalike path or a prompt arg that merely contains
    the word (those would wrongly suppress the no-drainer WARN)."""
    orig_run = S.subprocess.run

    class _Proc:
        returncode = 0

        def __init__(self, out: str) -> None:
            self.stdout = out

    def make_ps(lines: list[str]):
        def fake_run(*_a, **_k):
            return _Proc("\n".join(lines) + "\n")
        return fake_run

    try:
        # Positive: a genuine drain invocation (abs path, `drain` subcommand).
        S.subprocess.run = make_ps([
            "/opt/homebrew/bin/python3 /Users/x/.goal-flight/skill/scripts/goalflight_dispatch.py drain --json",
        ])
        check("real drain invocation detected", S._drain_process_running() is True)

        # Negatives: lookalikes that must NOT count as a live drainer.
        S.subprocess.run = make_ps([
            "python3 scripts/goalflight_dispatch.py --agent codex --prompt drain",
            "python3 scripts/not_goalflight_dispatch.py drain --json",
            "codex exec 'review goalflight_dispatch.py and drain the queue'",
        ])
        check("no false-positive on lookalike/prompt commands",
              S._drain_process_running() is False)
    finally:
        S.subprocess.run = orig_run


def test_cli() -> None:
    orig_payload, orig_root = S.status_payload, S.this_project_root
    orig_read_record = S.goalflight_ledger.read_record
    orig_classify = S.goalflight_ledger.classify
    orig_reconcile = S.reconcile_fast_plane_record
    S.status_payload = sample_payload
    S.this_project_root = lambda: "/repo/A"
    S.goalflight_ledger.read_record = lambda dispatch_id: (
        {
            "dispatch_id": dispatch_id,
            "project_root": "/repo/A",
            "classification": "expected_live",
            "agent": "codex",
            "worker_pid": 111,
            "status_path": "/tmp/live1.json",
        }
        if dispatch_id == "live1"
        else None
    )
    S.goalflight_ledger.classify = lambda record: record.get("classification", "unknown")
    S.reconcile_fast_plane_record = lambda record: record
    try:
        check("--done live1 -> 1 (live)", S.main(["--done", "live1"]) == 1)
        check("--done done1 -> 0 (terminal)", S.main(["--done", "done1"]) == 0)
        check("--done amb1 -> 2 (ambiguous)", S.main(["--done", "amb1"]) == 2)
        check("--done other1 scoped-out -> 2", S.main(["--done", "other1"]) == 2)
        check("--all-projects --done other1 -> 0", S.main(["--all-projects", "--done", "other1"]) == 0)
        check("--done missing -> 2", S.main(["--done", "nope"]) == 2)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.main(["--dispatch", "live1"])
        out = buf.getvalue()
        check("--dispatch returns 0", rc == 0)
        check("--dispatch is one line", out.count("\n") == 1)
        check("--dispatch shows id + drill-down path", "live1" in out and "/tmp/live1.json" in out)

        buf = io.StringIO()
        with redirect_stdout(buf):
            S.main(["--limit", "10"])
        digest = buf.getvalue()
        check("digest summary uses scoped label", digest.splitlines()[0].startswith("A:"))
        check("digest excludes other-project record", "other1" not in digest)
        check("digest stays small (<1KB)", len(digest) < 1024)
    finally:
        S.status_payload, S.this_project_root = orig_payload, orig_root
        S.goalflight_ledger.read_record = orig_read_record
        S.goalflight_ledger.classify = orig_classify
        S.reconcile_fast_plane_record = orig_reconcile


def test_wait_cli() -> None:
    orig_cycle, orig_root = S._wait_cycle_payload, S.this_project_root
    payload = sample_payload()
    payload["dispatch"]["records"].append(
        {
            "dispatch_id": "dead1",
            "project_root": "/repo/A",
            "classification": "idle_timeout",
            "agent": "codex",
            "worker_pid": 333,
            "worker_still_alive": True,
        }
    )
    for record in payload["dispatch"]["records"]:
        record["_wait_snapshot_complete"] = True
        record["_wait_ledger_snapshot"] = dict(record)
        record["_wait_status_snapshot"] = {}
    S._wait_cycle_payload = lambda *args, **kwargs: payload
    S.this_project_root = lambda: "/repo/A"
    try:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.main(["--wait", "done1,dead1", "--wait-timeout", "0", "--poll-s", "0.01"])
        out = buf.getvalue()
        check("--wait all-terminal returns 0", rc == 0)
        check("--wait prints complete digest", out.splitlines()[0] == "wait complete: 2/2 terminal")
        check("--wait preserves idle_timeout label", "dead1 -> idle_timeout" in out)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.main(
                [
                    "--wait",
                    "done1,dead1",
                    "--wait",
                    "amb1",
                    "--wait-timeout",
                    "0.01",
                    "--poll-s",
                    "0.01",
                ]
            )
        out = buf.getvalue()
        check("--wait timeout returns nonzero", rc == 1)
        check("--wait timeout reports pending id", "pending amb1" in out)
        check("--wait timeout keeps final per-id states", "amb1 -> timeout" in out)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.main(["--wait", "done1", "--json", "--wait-timeout", "0"])
        payload_json = json.loads(buf.getvalue())
        check("--wait --json returns 0", rc == 0)
        check("--wait --json has dispatch row", payload_json["dispatches"][0]["dispatch_id"] == "done1")
    finally:
        S._wait_cycle_payload, S.this_project_root = orig_cycle, orig_root


def _wait_payload(dispatch_id: str, classification: str, *, terminal_state: str | None = None) -> dict:
    record = {
        "dispatch_id": dispatch_id,
        "project_root": "/repo/A",
        "classification": classification,
        "agent": "codex",
        "worker_pid": 333,
        "worker_still_alive": classification == "expected_live",
    }
    if terminal_state is not None:
        record["terminal_state"] = terminal_state
    record["_wait_snapshot_complete"] = True
    record["_wait_ledger_snapshot"] = dict(record)
    record["_wait_status_snapshot"] = {}
    return {
        "schema": "goalflight.status.aggregate.v1",
        "capacity": {"operating_cap": 16},
        "capacity_state": {"leases": {}, "cooldowns": {}},
        "dispatch": {"records": [record], "surplus_processes": []},
    }


def test_parse_wait_ids_accepts_space_comma_and_repeated() -> None:
    check(
        "comma-separated --wait still splits",
        S._parse_wait_ids(["a,b"]) == ["a", "b"],
    )
    check(
        "space-separated nargs list flattens",
        S._parse_wait_ids([["a", "b"]]) == ["a", "b"],
    )
    check(
        "repeated --wait flags flatten",
        S._parse_wait_ids([["a"], ["b"]]) == ["a", "b"],
    )
    check(
        "mixed comma and space dedupes",
        S._parse_wait_ids([["a,b", "c"], ["a"]]) == ["a", "b", "c"],
    )
    check(
        "flat list of strings still works",
        S._parse_wait_ids(["done1,dead1"]) == ["done1", "dead1"],
    )


def test_wait_cli_accepts_space_separated_ids() -> None:
    orig_wait, orig_root = S.wait_for_dispatches, S.this_project_root
    seen: dict = {}

    def fake_wait(wait_ids, **_kwargs):
        seen["wait_ids"] = list(wait_ids)
        return 0

    try:
        S.wait_for_dispatches = fake_wait
        S.this_project_root = lambda: "/repo/A"
        rc = S.main(["--wait", "alpha", "bravo"])
        check("space-separated --wait exits via waiter", rc == 0)
        check("space-separated --wait ids", seen.get("wait_ids") == ["alpha", "bravo"])

        rc = S.main(["--wait", "alpha,bravo"])
        check("comma-separated --wait still accepted", rc == 0)
        check("comma-separated --wait ids", seen.get("wait_ids") == ["alpha", "bravo"])

        rc = S.main(["--wait", "alpha", "--wait", "bravo"])
        check("repeated --wait still accepted", rc == 0)
        check("repeated --wait ids", seen.get("wait_ids") == ["alpha", "bravo"])

        rc = S.main(["--wait", "alpha,bravo", "charlie"])
        check("mixed comma and space --wait accepted", rc == 0)
        check("mixed comma and space --wait ids", seen.get("wait_ids") == ["alpha", "bravo", "charlie"])
    finally:
        S.wait_for_dispatches, S.this_project_root = orig_wait, orig_root


def test_wait_default_timeout() -> None:
    orig_wait, orig_root = S.wait_for_dispatches, S.this_project_root
    seen: dict = {}

    def fake_wait(wait_ids, *, project_root, timeout_s, poll_s, json_output=False, **_kwargs):
        seen.update(
            {
                "wait_ids": wait_ids,
                "project_root": project_root,
                "timeout_s": timeout_s,
                "poll_s": poll_s,
                "json_output": json_output,
            }
        )
        return 7

    try:
        S.wait_for_dispatches = fake_wait
        S.this_project_root = lambda: "/repo/A"
        rc = S.main(["--wait", "live1"])
        check("--wait parser default is 1800s", rc == 7 and seen.get("timeout_s") == 1800.0)
        check("--wait parser keeps wait ids", seen.get("wait_ids") == ["live1"])
    finally:
        S.wait_for_dispatches, S.this_project_root = orig_wait, orig_root


def test_wait_help_distinguishes_unclaimed_join_from_claimed_doorbell() -> None:
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            S.main(["--help"])
    except SystemExit as exc:
        check("--wait help exits successfully", exc.code == 0)
    help_text = " ".join(buf.getvalue().split())
    check("--wait help says it does not claim", "does not claim/renew" in help_text)
    check("--wait help names exit 3 mail wake", "mail on any waited ID exits 3" in help_text)
    check("--wait help names exit 4 unreadable watermark", "unreadable mail watermark exits 4" in help_text)
    check("--wait help directs claimed controllers to doorbell", "claimed controllers" in help_text)


def _empty_wait_payload() -> dict:
    return {
        "schema": "goalflight.status.wait.v1",
        "dispatch": {"records": []},
    }


def test_wait_names_missing_ids_after_grace_once() -> None:
    orig_cycle = S._wait_cycle_payload
    orig_sleep = S.time.sleep
    orig_monotonic = S.time.monotonic
    orig_grace = S._WAIT_MISSING_RECORD_GRACE_S
    S._WAIT_MISSING_RECORD_GRACE_S = 0.5
    times = itertools.count(0.0, 0.2)
    S.time.monotonic = lambda: next(times)
    S.time.sleep = lambda _seconds: None
    S._wait_cycle_payload = lambda *_args, **_kwargs: _empty_wait_payload()
    try:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.wait_for_dispatches(
                ["no-such-id", "also-missing"],
                project_root="/repo/A",
                timeout_s=1.0,
                poll_s=0.01,
            )
        out = buf.getvalue()
        check("missing-id wait still times out rather than refusing", rc == 1)
        check(
            "missing-id wait names the first unknown id",
            out.count("wait: no-such-id has no dispatch record yet (continuing to wait)")
            == 1,
        )
        check(
            "missing-id wait names the second unknown id",
            out.count("wait: also-missing has no dispatch record yet (continuing to wait)")
            == 1,
        )
        check("missing-id wait does not refuse unknown ids", "wait requires" not in out)
    finally:
        S._wait_cycle_payload = orig_cycle
        S.time.sleep = orig_sleep
        S.time.monotonic = orig_monotonic
        S._WAIT_MISSING_RECORD_GRACE_S = orig_grace


def test_wait_armed_before_dispatch_exists_still_succeeds() -> None:
    orig_cycle = S._wait_cycle_payload
    orig_sleep = S.time.sleep
    orig_monotonic = S.time.monotonic
    orig_grace = S._WAIT_MISSING_RECORD_GRACE_S
    S._WAIT_MISSING_RECORD_GRACE_S = 0.3
    times = itertools.count(0.0, 0.2)
    calls = {"n": 0}

    def payload_sequence(*_args, **_kwargs) -> dict:
        calls["n"] += 1
        if calls["n"] <= 3:
            return _empty_wait_payload()
        if calls["n"] == 4:
            return _wait_payload("late-id", "expected_live")
        return _wait_payload("late-id", "complete", terminal_state="complete")

    S._wait_cycle_payload = payload_sequence
    S.time.monotonic = lambda: next(times)
    S.time.sleep = lambda _seconds: None
    try:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.wait_for_dispatches(
                ["late-id"],
                project_root="/repo/A",
                timeout_s=5.0,
                poll_s=0.01,
            )
        out = buf.getvalue()
        check("wait armed before dispatch exists returns success", rc == 0)
        check("wait armed before dispatch exists reports terminal", "late-id -> complete" in out)
        check(
            "late-appearing id is named once then succeeds",
            out.count("wait: late-id has no dispatch record yet (continuing to wait)") == 1,
        )
    finally:
        S._wait_cycle_payload = orig_cycle
        S.time.sleep = orig_sleep
        S.time.monotonic = orig_monotonic
        S._WAIT_MISSING_RECORD_GRACE_S = orig_grace


def test_wait_unbounded_sentinels_and_positive_timeout() -> None:
    orig_cycle = S._wait_cycle_payload
    orig_sleep = S.time.sleep
    orig_monotonic = S.time.monotonic

    def run_unbounded(timeout_s: float | None) -> tuple[int, int, str]:
        calls = {"count": 0}

        def payload_sequence(*_args, **_kwargs) -> dict:
            calls["count"] += 1
            if calls["count"] == 1:
                return _wait_payload("flip", "expected_live")
            return _wait_payload("flip", "complete", terminal_state="complete")

        S._wait_cycle_payload = payload_sequence
        S.time.sleep = lambda _seconds: None
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.wait_for_dispatches(
                ["flip"],
                project_root="/repo/A",
                timeout_s=timeout_s,
                poll_s=0.01,
            )
        return rc, calls["count"], buf.getvalue()

    try:
        rc, calls, out = run_unbounded(0)
        check("--wait-timeout 0 waits unbounded until terminal", rc == 0 and calls == 2)
        check("--wait-timeout 0 reports eventual terminal state", "flip -> complete" in out)

        rc, calls, out = run_unbounded(None)
        check("internal None timeout waits unbounded until terminal", rc == 0 and calls == 2)
        check("internal None reports eventual terminal state", "flip -> complete" in out)

        S._wait_cycle_payload = lambda *_args, **_kwargs: _wait_payload(
            "pending1", "expected_live"
        )
        times = itertools.count(0.0, 0.2)
        S.time.monotonic = lambda: next(times)
        S.time.sleep = lambda _seconds: None
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.wait_for_dispatches(
                ["pending1"],
                project_root="/repo/A",
                timeout_s=0.1,
                poll_s=0.01,
            )
        out = buf.getvalue()
        check("positive --wait-timeout returns nonzero", rc == 1)
        check("positive --wait-timeout reports pending ids", "pending pending1" in out)
        check("positive --wait-timeout marks nonterminal timeout", "pending1 -> timeout" in out)
    finally:
        S._wait_cycle_payload = orig_cycle
        S.time.sleep = orig_sleep
        S.time.monotonic = orig_monotonic


def test_wait_keyboard_interrupt_returns_130_without_signal() -> None:
    orig_cycle = S._wait_cycle_payload
    orig_sleep = S.time.sleep
    orig_run = S.subprocess.run
    subprocess_calls: list[tuple] = []

    # What this guard actually protects: Ctrl-C during a wait must never reach
    # a worker. It is scoped to AFTER the interrupt, not to the whole call,
    # because arming the wait legitimately shells out -- the mail notice
    # resolves project-addressed mailbox aliases via `git rev-parse`, which is
    # how a peer controller's message reaches this project at all. Banning
    # every subprocess for the whole call would forbid that unrelated read
    # while protecting nothing extra: the danger is signalling, and signalling
    # can only happen once we are unwinding.
    interrupted = {"yes": False}

    def fail_subprocess(*args, **kwargs):
        if not interrupted["yes"]:
            return orig_run(*args, **kwargs)
        subprocess_calls.append(args)
        raise AssertionError("wait interrupt path must not shell out or signal workers")

    def interrupt_now(_seconds):
        interrupted["yes"] = True
        raise KeyboardInterrupt()

    def payload_without_pid(*_args, **_kwargs) -> dict:
        payload = _wait_payload("live1", "unknown_no_pid")
        payload["dispatch"]["records"][0].pop("worker_pid", None)
        return payload

    try:
        S._wait_cycle_payload = payload_without_pid
        S.time.sleep = interrupt_now
        S.subprocess.run = fail_subprocess
        err = io.StringIO()
        with redirect_stderr(err):
            rc = S.wait_for_dispatches(
                ["live1"],
                project_root="/repo/A",
                timeout_s=1800.0,
                poll_s=0.01,
            )
        check("KeyboardInterrupt wait returns 130", rc == 130)
        check("KeyboardInterrupt wait prints re-attach hint",
              "goalflight_status.py --wait live1" in err.getvalue())
        check("KeyboardInterrupt wait sends no subprocess signal", subprocess_calls == [])
    finally:
        S._wait_cycle_payload = orig_cycle
        S.time.sleep = orig_sleep
        S.subprocess.run = orig_run


def test_wait_snapshot_uses_single_liveness_result() -> None:
    payload = sample_payload()
    payload["dispatch"]["records"].append(
        {
            "dispatch_id": "timeout-flip",
            "project_root": "/repo/A",
            "classification": "idle_timeout",
            "agent": "codex",
            "worker_pid": 333,
            "worker_still_alive": True,
            "worker_identity": {"start_token": "test:333:generation-1", "lstart": "Tue Jun  9 09:00:00 2026", "comm": "python3"},
        }
    )
    orig_identity_matches = S.goalflight_ledger.identity_matches
    calls: list[dict] = []

    def identity_flips_if_called_twice(record: dict) -> tuple[bool, str]:
        calls.append(record)
        return (False, "dead") if len(calls) == 1 else (True, "live")

    try:
        S.goalflight_ledger.identity_matches = identity_flips_if_called_twice
        rows = S._wait_snapshot(payload, ["timeout-flip"])
        check("--wait snapshot evaluates timeout liveness once", len(calls) == 1)
        check("--wait snapshot keeps terminal decision stable", rows[0]["terminal"] is True)
        check("--wait snapshot preserves idle-timeout label", rows[0]["state"] == "idle_timeout")
    finally:
        S.goalflight_ledger.identity_matches = orig_identity_matches


def test_dashboard_idle_age_reads_tail_mtime_not_watcher_seconds(tmp_path) -> None:
    tail = tmp_path / "worker.tail"
    tail.write_text("activity\n", encoding="utf-8")
    now = time.time()
    os.utime(tail, (now - 17.0, now - 17.0))
    status_path = tmp_path / "worker.status.json"
    status_path.write_text(
        json.dumps(
            {
                "dispatch_id": "activity-age",
                "tail_path": str(tail),
                "seconds_since_event": 9999.0,
            }
        ),
        encoding="utf-8",
    )
    original = S._dashboard_status_records
    S._dashboard_status_records = lambda _root: [
        {
            "dispatch_id": "activity-age",
            "project_root": "/repo",
            "classification": "expected_live",
            "status_path": str(status_path),
            "stdout_path": str(tail),
        }
    ]
    try:
        dispatch = S.dashboard_status_payload("/repo")["dispatches"][0]
    finally:
        S._dashboard_status_records = original
    check("dashboard idle age uses tail activity", 10.0 <= dispatch["idle_s"] <= 30.0)
    check("dashboard idle age ignores watcher heartbeat", dispatch["idle_s"] != 9999.0)


def test_wait_explicit_id_uses_drain_status_identity_across_scope() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        status_path = Path(tmp) / "drain-live.status.json"
        status_path.write_text(
            json.dumps(
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": "drain-live",
                    "state": "running",
                    "worker_pid": 4242,
                    "worker_alive": True,
                    "expected_worker_identity": {
                        "pid": 4242,
                        "start_token": "test:4242:generation-1",
                        "lstart": "Thu Jul  2 17:53:52 2026",
                        "comm": "node",
                    },
                }
            )
            + "\n",
            encoding="utf-8",
        )
        machine_payload = {
            "schema": "goalflight.status.aggregate.v1",
            "capacity": {"operating_cap": 16},
            "capacity_state": {"leases": {}, "cooldowns": {}},
            "dispatch": {
                "records": [
                    {
                        "dispatch_id": "drain-live",
                        "project_root": "/repo/drain-worktree",
                        "classification": "unknown",
                        "state": "running",
                        "agent": "codex",
                        "worker_pid": 4242,
                        "worker_identity": {
                            "pid": 4242,
                            "start_token": "test:4242:generation-1",
                            "lstart": "Thu Jul  2 17:53:52 2026",
                            "comm": "node",
                        },
                        "status_path": str(status_path),
                        "_wait_snapshot_complete": True,
                    }
                ],
                "surplus_processes": [],
            },
        }
        orig_cycle = S._wait_cycle_payload
        orig_read_records = S.goalflight_ledger.read_records
        orig_identity_matches = S.goalflight_ledger.identity_matches
        orig_pid_alive = S.goalflight_compat.pid_alive
        orig_progress = S._wait_progress_detail
        orig_sleep = S.time.sleep
        orig_monotonic = S.time.monotonic
        seen: list[dict] = []
        times = iter([0.0, 0.2])
        try:
            S._wait_cycle_payload = lambda *_args, **_kwargs: machine_payload
            S.goalflight_ledger.read_records = lambda **_kwargs: []
            S.goalflight_compat.pid_alive = lambda _pid: False
            S.goalflight_ledger.identity_matches = lambda record: seen.append(record) or (True, "live")
            S._wait_progress_detail = lambda *_args, **kwargs: {
                "worker_alive": bool(kwargs.get("worker_alive")),
                "tail_size": None,
            }
            S.time.sleep = lambda _seconds: None
            S.time.monotonic = lambda: next(times)
            out = io.StringIO()
            with redirect_stdout(out):
                rc = S.wait_for_dispatches(
                    ["drain-live"],
                    project_root="/repo/controller-worktree",
                    timeout_s=0.1,
                    poll_s=0.01,
                )
            text = out.getvalue()
            check("drain live wait times out instead of worker_dead", rc == 1)
            check("drain live wait never reports worker_dead", "worker_dead" not in text)
            check("drain live wait used status identity pid",
                  seen and seen[-1].get("worker_pid") == 4242)
        finally:
            S._wait_cycle_payload = orig_cycle
            S.goalflight_ledger.read_records = orig_read_records
            S.goalflight_ledger.identity_matches = orig_identity_matches
            S.goalflight_compat.pid_alive = orig_pid_alive
            S._wait_progress_detail = orig_progress
            S.time.sleep = orig_sleep
            S.time.monotonic = orig_monotonic


def test_wait_dead_drain_status_identity_does_not_cast_second_verdict() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        status_path = Path(tmp) / "drain-dead.status.json"
        status_path.write_text(
            json.dumps(
                {
                    "schema": "goalflight.status.v1",
                    "dispatch_id": "drain-dead",
                    "state": "running",
                    "worker_pid": 4242,
                    "worker_alive": False,
                    "expected_worker_identity": {
                        "pid": 4242,
                        "start_token": "test:4242:generation-1",
                        "lstart": "Thu Jul  2 17:53:52 2026",
                        "comm": "node",
                    },
                }
            )
            + "\n",
            encoding="utf-8",
        )
        machine_payload = {
            "schema": "goalflight.status.aggregate.v1",
            "capacity": {"operating_cap": 16},
            "capacity_state": {"leases": {}, "cooldowns": {}},
            "dispatch": {
                "records": [
                    {
                        "dispatch_id": "drain-dead",
                        "project_root": "/repo/drain-worktree",
                        "classification": "unknown",
                        "state": "running",
                        "agent": "codex",
                        "worker_pid": 4242,
                        "worker_identity": {
                            "pid": 4242,
                            "start_token": "test:4242:generation-1",
                            "lstart": "Thu Jul  2 17:53:52 2026",
                            "comm": "node",
                        },
                        "status_path": str(status_path),
                        "_wait_snapshot_complete": True,
                    }
                ],
                "surplus_processes": [],
            },
        }
        orig_identity_matches = S.goalflight_ledger.identity_matches
        orig_pid_alive = S.goalflight_compat.pid_alive
        try:
            S.goalflight_compat.pid_alive = lambda _pid: False
            S.goalflight_ledger.identity_matches = lambda _record: (False, "dead")
            rows = S._wait_snapshot(machine_payload, ["drain-dead"], now=0.0)
            check("wait leaves dead observation nonterminal", rows[0]["terminal"] is False)
            check("wait does not cast worker_dead verdict", rows[0]["state"] != "worker_dead")
        finally:
            S.goalflight_ledger.identity_matches = orig_identity_matches
            S.goalflight_compat.pid_alive = orig_pid_alive


def test_unresolvable_fixture_root_does_not_crash_or_fabricate() -> None:
    """``/repo/A`` is a fixture label, not a checkout to write into.

    The write resolver must still refuse that path. Advisory surfaces that
    inherited it used to raise; they must return a non-count instead of 0 mail
    or covered=True.
    """
    import goalflight_messages as gm
    import goalflight_task as task

    missing = "/repo/A"
    try:
        task.resolve_project_root(missing)
    except task.TaskError as exc:
        check("write of fixture root still refuses", "Refusing to write to another store" in str(exc))
    else:
        check("write of fixture root still refuses", False)

    stream = io.StringIO()
    notice = gm.emit_wake_entry_notice(project_root=missing, stream=stream)
    check("wake notice reason is unresolvable", notice.get("reason") == "unresolvable-project-root")
    check("wake notice has no mail count", "count" not in notice)
    check("wake notice does not claim coverage", notice.get("covered") is not True)
    check("wake notice printed nothing", stream.getvalue() == "")

    summary = gm.controller_mail_summary(task_store_project_root=Path(missing))
    check("mail summary reason is unresolvable", summary.get("reason") == "unresolvable-project-root")
    check("mail summary has no count", "count" not in summary)
    check("mail summary has no needs list", "needs" not in summary)

    signal = gm.emit_listener_activity_signal(project_root=missing, stream=io.StringIO())
    check("activity signal renders nothing", signal == "")

    milestone = S.milestone_status_payload(missing)
    check("milestone due is not a measured False", milestone.get("due") is None)
    check("milestone cadence is not a measured False", milestone.get("active_cadence") is None)


def test_wait_unresolvable_root_is_not_all_terminal() -> None:
    """A wait whose project root will not resolve must not exit 0 as 'all terminal'."""
    orig_cycle, orig_root = S._wait_cycle_payload, S.this_project_root
    payload = {
        "schema": "goalflight.status.aggregate.v1",
        "capacity": {"operating_cap": 16},
        "capacity_state": {"leases": {}, "cooldowns": {}},
        "dispatch": {
            "records": [
                {
                    "dispatch_id": "still-live",
                    "project_root": "/no/such/project/root",
                    "classification": "expected_live",
                    "agent": "codex",
                    "worker_pid": 111,
                    "worker_still_alive": True,
                    "status_path": "/tmp/still-live.json",
                    "_wait_snapshot_complete": True,
                }
            ],
            "surplus_processes": [],
        },
    }
    S._wait_cycle_payload = lambda *args, **kwargs: payload
    S.this_project_root = lambda: "/no/such/project/root"
    try:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = S.main(["--wait", "still-live", "--wait-timeout", "0.05", "--poll-s", "0.01"])
        check("wait unresolvable root is not all-terminal", rc != 0)
        check("wait unresolvable root is timeout not success", rc == 1)
    finally:
        S._wait_cycle_payload, S.this_project_root = orig_cycle, orig_root


def main() -> int:
    test_scope()
    test_worktree_scope()
    test_worktree_scope_symlinked_root()
    test_done_code()
    test_output_tail_reconciles_success_marker_after_watcher_death()
    test_status_reconcile_drains_old_outbox_after_watcher_exit()
    test_concurrent_watcher_and_status_outbox_drain_projects_once()
    test_done_reconciles_complete_after_frozen_blocked_attention()
    test_live_complete_tail_clears_superseded_blocked_attention()
    test_archived_id_status_and_wait_use_read_record_fallback()
    test_dispatch_read_falls_back_when_archival_moves_canonical_row()
    test_dispatch_lookup_reads_only_named_ledger_row()
    test_dispatch_lookup_preserves_dead_session_and_worktree_hints()
    test_dashboard_status_requests_recent_window()
    test_idle_timeout_live_hint_rendered()
    test_effective_account_status_line_regression_pair()
    test_rate_pressure_warning_rendered()
    test_queue_pending_without_drainer_warns_in_json_and_text()
    test_queue_pending_warning_silent_when_empty_or_drainer_live()
    test_queue_pending_with_unobservable_drainer_reports_unknown()
    test_drain_process_running_matches_only_real_invocation()
    test_cli()
    test_wait_cli()
    test_parse_wait_ids_accepts_space_comma_and_repeated()
    test_wait_cli_accepts_space_separated_ids()
    test_wait_default_timeout()
    test_wait_help_distinguishes_unclaimed_join_from_claimed_doorbell()
    test_wait_names_missing_ids_after_grace_once()
    test_wait_armed_before_dispatch_exists_still_succeeds()
    test_wait_unbounded_sentinels_and_positive_timeout()
    test_wait_keyboard_interrupt_returns_130_without_signal()
    test_wait_snapshot_uses_single_liveness_result()
    test_wait_explicit_id_uses_drain_status_identity_across_scope()
    test_wait_dead_drain_status_identity_does_not_cast_second_verdict()
    test_unresolvable_fixture_root_does_not_crash_or_fabricate()
    test_wait_unresolvable_root_is_not_all_terminal()
    if _FAILS:
        print(f"\n{len(_FAILS)} FAILED: {_FAILS}")
        return 1
    print("\nall goalflight_status tests passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
