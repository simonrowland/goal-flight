#!/usr/bin/env python3
"""Focused tests for task-store `next` frontier and parallel nudge."""

from __future__ import annotations

import builtins
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from support import skip_if_node_unavailable
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
TASK = ROOT / "goalflight_task.py"
CHECKER = ROOT / "scripts" / "check_tasks_mirror.js"
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import goalflight_messages as M  # noqa: E402
import goalflight_task as T  # noqa: E402


def assert_eq(name: str, got: object, exp: object) -> None:
    if got != exp:
        raise AssertionError(f"{name}: got {got!r}, expected {exp!r}")


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def _item(item_id: str, title: str, *, kind: str = "task", **extra) -> dict:
    item = {
        "schema_version": 1,
        "id": item_id,
        "kind": kind,
        "title": title,
        "blocked_by": [],
        "links": [],
        "done": False,
        "created_at": "2026-07-01T00:00:00+00:00",
        "created_by": "test",
    }
    item.update(extra)
    return item


def _write_items(project: Path, items: list[dict]) -> None:
    docs = project / "docs-private"
    docs.mkdir(parents=True, exist_ok=True)
    docs.joinpath("tasks.jsonl").write_text(
        "".join(json.dumps(item, sort_keys=True) + "\n" for item in items),
        encoding="utf-8",
    )


def _run_task(project: Path, env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(TASK), "--project-root", str(project), *args],
        cwd=str(ROOT),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
        check=False,
    )


def _env(tmp: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["GOALFLIGHT_MESSAGES_DIR"] = str(tmp / "messages")
    env["GOALFLIGHT_STATE_DIR"] = str(tmp / "state")
    env["GOALFLIGHT_TASK_STORE_DIR"] = str(tmp / "task-store")
    env["GOALFLIGHT_JOURNAL_DIR"] = str(tmp / "journal")
    env["GOALFLIGHT_WAKE_LEDGER_DIR"] = str(tmp / "wake-ledger")
    return env


def _nudge_inbox(env: dict[str, str], project: Path) -> Path:
    return M.inbox_path(Path(env["GOALFLIGHT_MESSAGES_DIR"]), T._next_nudge_dispatch_id(project))


def _frontier_fixture() -> list[dict]:
    return [
        _item("q-001", "Reviewed gate", kind="decision", done=True, done_reviewed=True),
        _item("q-002", "Open gate", kind="decision"),
        _item("t-001", "Ready task"),
        _item("b-001", "Ready bug", kind="bug"),
        _item("t-002", "Blocked by reviewed gate", blocked_by=["q-001"]),
        _item("t-003", "Blocked by open gate", blocked_by=["q-002"]),
        _item("t-004", "Awaiting review", done=True),
        _item("t-005", "Done reviewed", done=True, done_reviewed=True),
        _item("t-006", "Delegated", dispatches=[{"dispatch_id": "d-1", "state": "working", "ts": "2026-07-01T00:01:00+00:00"}]),
        _item("q-003", "Decision is not dispatchable", kind="decision"),
    ]


def test_next_frontier_filters_to_dispatchable_level_zero() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        _write_items(project, _frontier_fixture())
        proc = _run_task(project, _env(tmp), "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        assert_eq(
            "plain frontier id title rows",
            proc.stdout.splitlines(),
            [
                "t-001 Ready task",
                "b-001 Ready bug",
                "t-002 Blocked by reviewed gate",
            ],
        )


def test_next_json_shape_and_no_status_key() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        _write_items(project, _frontier_fixture())
        proc = _run_task(project, _env(tmp), "next", "--json")
        assert_true(f"next --json exits 0: {proc.stderr}", proc.returncode == 0)
        rows = json.loads(proc.stdout)
        assert_eq("json frontier ids", [row["id"] for row in rows], ["t-001", "b-001", "t-002"])
        assert_true("derived_status exposed", all(row.get("derived_status") == "pending" for row in rows))
        assert_true("no durable status key", all("status" not in row for row in rows))


def test_next_excludes_reserved_lanes_and_posts_no_nudge() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(
            project,
            [
                _item("t-001", "Deferred task", lane="deferred"),
                _item("t-002", "Held task", lane="held"),
            ],
        )
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        assert_eq("reserved lanes excluded from next", proc.stdout.splitlines(), [])
        assert_true("empty frontier has no CONTINUE directive", "CONTINUE:" not in proc.stderr)
        inbox = _nudge_inbox(env, project)
        assert_true("reserved-only frontier creates no inbox", not inbox.exists())


def test_next_includes_promoted_free_text_lane_and_no_lane() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        T.TaskStore(project).save_items_atomic(
            [
                _item("t-001", "Promoted task", lane="deferred"),
                _item("t-002", "No lane task"),
            ]
        )
        proc = _run_task(project, env, "lane", "t-001", "ui")
        assert_true(f"lane exits 0: {proc.stderr}", proc.returncode == 0)
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        assert_eq(
            "free-text lane and no-lane tasks stay eligible",
            proc.stdout.splitlines(),
            ["t-001 Promoted task", "t-002 No lane task"],
        )


def test_next_prints_continue_directive_for_top_task() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(
            project,
            [
                _item("t-001", "Ready task", prompt_path="prompts/t-001.md"),
                _item("t-002", "Second task"),
            ],
        )
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        assert_eq("stdout remains row list", proc.stdout.splitlines(), ["t-001 Ready task", "t-002 Second task"])
        expected_prompt = (project / "prompts" / "t-001.md").resolve()
        assert_true(
            "stderr carries CONTINUE directive",
            f"CONTINUE: t-001 Ready task (prompt: {expected_prompt})" in proc.stderr,
        )


def test_next_continue_directive_uses_dash_without_prompt() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(project, [_item("t-001", "Ready task")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        assert_true("dash prompt marker", "CONTINUE: t-001 Ready task (prompt: -)" in proc.stderr)


def test_parallel_nudge_posts_once_for_same_frontier() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(project, [_item("t-001", "A"), _item("t-002", "B")])
        for _ in range(2):
            proc = _run_task(project, env, "next")
            assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        inbox = _nudge_inbox(env, project)
        envelopes = M.read_envelopes(inbox)
        assert_eq("deduped nudge count", len(envelopes), 1)
        payload = envelopes[0]["payload"]
        assert_eq("nudge type", envelopes[0]["type"], "user_need")
        assert_eq("frontier ids sorted", payload["frontier_ids"], ["t-001", "t-002"])
        assert_eq("project root carried", payload["project_root"], str(project.resolve()))
        assert_true("project-scoped dispatch id", envelopes[0]["dispatch_id"].startswith("task-store:"))
        assert_true("nudge text states the parallel frontier", "2 parallel-ready (t-001, t-002)" in payload["text"])
        assert_true("parallel-ready text has no interrogative", "?" not in payload["text"])


def test_parallel_nudge_appends_changed_frontier_without_wedging() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(project, [_item("t-001", "A"), _item("t-002", "B")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        inbox = _nudge_inbox(env, project)
        envelopes = M.read_envelopes(inbox)
        assert_eq("first current nudge count", len(envelopes), 1)
        assert_eq("first frontier ids", envelopes[0]["payload"]["frontier_ids"], ["t-001", "t-002"])

        _write_items(project, [_item("t-001", "A"), _item("t-002", "B"), _item("t-003", "C")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        envelopes = M.read_envelopes(inbox)
        assert_eq("both assigned snapshots remain in the carrier", len(envelopes), 2)
        assert_eq("carrier sequences stay contiguous", [env["seq"] for env in envelopes], [1, 2])
        assert_eq("first frontier stays projected", envelopes[0]["payload"]["frontier_ids"], ["t-001", "t-002"])
        assert_eq("latest frontier is appended", envelopes[1]["payload"]["frontier_ids"], ["t-001", "t-002", "t-003"])
        assert_true("latest nudge text is current", "3 parallel-ready (t-001, t-002, t-003)" in envelopes[1]["payload"]["text"])
        assert_true("updated parallel-ready text has no interrogative", "?" not in envelopes[1]["payload"]["text"])

        _write_items(project, [
            _item("t-001", "A"),
            _item("t-002", "B"),
            _item("t-003", "C"),
            _item("t-004", "D"),
        ])
        proc = _run_task(project, env, "next")
        assert_true(f"burst next exits 0: {proc.stderr}", proc.returncode == 0)
        envelopes = M.read_envelopes(inbox)
        assert_eq("burst keeps every snapshot", len(envelopes), 3)
        assert_eq("burst sequences stay contiguous", [env["seq"] for env in envelopes], [1, 2, 3])
        assert_eq("burst latest frontier is deliverable", envelopes[-1]["payload"]["frontier_ids"], ["t-001", "t-002", "t-003", "t-004"])


def test_parallel_nudge_preserves_unrelated_inbox_envelopes_when_appending() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(project, [_item("t-001", "A"), _item("t-002", "B")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        inbox = _nudge_inbox(env, project)
        dispatch_id = T._next_nudge_dispatch_id(project)
        M.post_message(
            dispatch_id=dispatch_id,
            msg_type="status",
            payload={"text": "unrelated envelope"},
            messages_dir=Path(env["GOALFLIGHT_MESSAGES_DIR"]),
            source={"node": "local", "adapter": "test", "transport": "unit"},
        )

        _write_items(project, [_item("t-001", "A"), _item("t-002", "B"), _item("t-003", "C")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        envelopes = M.read_envelopes(inbox)
        nudges = [
            env
            for env in envelopes
            if env.get("type") == "user_need" and (env.get("payload") or {}).get("nudge_kind") == T.NEXT_NUDGE_KIND
        ]
        unrelated = [env for env in envelopes if (env.get("payload") or {}).get("text") == "unrelated envelope"]
        assert_eq("unrelated envelope survives append", len(unrelated), 1)
        assert_eq("both frontier snapshots remain", len(nudges), 2)
        assert_eq("first nudge retains its frontier", nudges[0]["payload"]["frontier_ids"], ["t-001", "t-002"])
        assert_eq("latest nudge has changed frontier ids", nudges[1]["payload"]["frontier_ids"], ["t-001", "t-002", "t-003"])


def test_parallel_nudge_is_project_scoped_for_same_default_ids() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        env = _env(tmp)
        project_a = tmp / "project-a"
        project_b = tmp / "project-b"
        for project in (project_a, project_b):
            _write_items(project, [_item("t-001", "A"), _item("t-002", "B")])
            proc = _run_task(project, env, "next")
            assert_true(f"next exits 0 for {project.name}: {proc.stderr}", proc.returncode == 0)

        inbox_a = _nudge_inbox(env, project_a)
        inbox_b = _nudge_inbox(env, project_b)
        assert_true("project-specific inbox paths differ", inbox_a != inbox_b)
        env_a = M.read_envelopes(inbox_a)
        env_b = M.read_envelopes(inbox_b)
        assert_eq("project A nudge count", len(env_a), 1)
        assert_eq("project B nudge count", len(env_b), 1)
        assert_true("dedup keys differ by project", env_a[0]["payload"]["dedup_key"] != env_b[0]["payload"]["dedup_key"])
        assert_eq("project A root carried", env_a[0]["payload"]["project_root"], str(project_a.resolve()))
        assert_eq("project B root carried", env_b[0]["payload"]["project_root"], str(project_b.resolve()))


def test_parallel_nudge_silent_for_single_frontier() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        project = tmp / "project"
        env = _env(tmp)
        _write_items(project, [_item("t-001", "Solo")])
        proc = _run_task(project, env, "next")
        assert_true(f"next exits 0: {proc.stderr}", proc.returncode == 0)
        inbox = _nudge_inbox(env, project)
        assert_true("single frontier creates no inbox", not inbox.exists())


def test_next_still_prints_when_mail_import_fails() -> None:
    with tempfile.TemporaryDirectory() as td:
        project = Path(td) / "project"
        _write_items(project, [_item("t-001", "A"), _item("t-002", "B")])
        store = T.TaskStore(project)
        args = SimpleNamespace(json=False)
        real_import = builtins.__import__

        def fail_mail(name, *args, **kwargs):
            if name == "goalflight_messages":
                raise ImportError("mail unavailable")
            return real_import(name, *args, **kwargs)

        out = io.StringIO()
        builtins.__import__ = fail_mail
        try:
            with contextlib.redirect_stdout(out):
                rc = T._cmd_next(store, args)
        finally:
            builtins.__import__ = real_import
        assert_eq("next return code", rc, 0)
        assert_eq("frontier still printed", out.getvalue().splitlines(), ["t-001 A", "t-002 B"])


def test_check_tasks_mirror_accepts_next_fixture_without_status() -> None:
    if skip_if_node_unavailable(
        "test_check_tasks_mirror_accepts_next_fixture_without_status",
        script_mode=__name__ == "__main__",
    ):
        return
    from unittest.mock import patch
    with patch.dict(os.environ, {"GOALFLIGHT_DASHBOARD_EXPORT_ENABLED": "1"}), tempfile.TemporaryDirectory() as td:
        project = Path(td) / "project"
        store = T.TaskStore(project)
        store.save_items_atomic(_frontier_fixture())
        proc = subprocess.run(
            ["node", str(CHECKER), str(project / "docs-private"), str(project / "dashboard")],
            cwd=str(ROOT),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
            check=False,
        )
        assert_true(f"mirror checker exits 0: {proc.stderr}", proc.returncode == 0)
        raw_items = [
            json.loads(line)
            for line in (project / "docs-private" / "tasks.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        data_js = (project / "dashboard" / "tasks-data.js").read_text(encoding="utf-8")
        payload = data_js.split("window.GF_ITEMS = ", 1)[1].split(";\nif (typeof module", 1)[0]
        mirrored = json.loads(payload)
        assert_true("tasks.jsonl has no status key", all("status" not in item for item in raw_items))
        assert_true("tasks-data.js has no status key", all("status" not in item for item in mirrored))


def main() -> None:
    test_next_frontier_filters_to_dispatchable_level_zero()
    test_next_json_shape_and_no_status_key()
    test_next_excludes_reserved_lanes_and_posts_no_nudge()
    test_next_includes_promoted_free_text_lane_and_no_lane()
    test_next_prints_continue_directive_for_top_task()
    test_next_continue_directive_uses_dash_without_prompt()
    test_parallel_nudge_posts_once_for_same_frontier()
    test_parallel_nudge_appends_changed_frontier_without_wedging()
    test_parallel_nudge_preserves_unrelated_inbox_envelopes_when_appending()
    test_parallel_nudge_is_project_scoped_for_same_default_ids()
    test_parallel_nudge_silent_for_single_frontier()
    test_next_still_prints_when_mail_import_fails()
    test_check_tasks_mirror_accepts_next_fixture_without_status()
    print("OK: next frontier tests pass")


if __name__ == "__main__":
    main()
