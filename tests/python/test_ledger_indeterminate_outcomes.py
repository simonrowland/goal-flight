#!/usr/bin/env python3
"""Unknown ledger observations must not become definite lifecycle answers."""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
import sys
import threading
import time

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_dispatch as dispatch  # noqa: E402
import goalflight_dispatch_states as states  # noqa: E402
import goalflight_ledger as ledger  # noqa: E402


REQUIRES_UNSEARCHABLE_ANCESTOR = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="an unsearchable ancestor requires POSIX mode enforcement as non-root",
)
REQUIRES_POSIX_SHELL = pytest.mark.skipif(
    sys.platform == "win32", reason="controlled ps executable uses /bin/sh"
)


@contextlib.contextmanager
def _mode(path: Path, mode: int, restore: int = 0o700):
    os.chmod(path, mode)
    try:
        yield
    finally:
        os.chmod(path, restore)


def _finish(dispatch_id: str) -> tuple[int, dict]:
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = ledger.cmd_finish(
            argparse.Namespace(
                dispatch_id=dispatch_id,
                state="complete",
                reason=None,
                terminal_state=None,
                elapsed_s=None,
                worker_still_alive=False,
            )
        )
    return code, json.loads(output.getvalue())


def test_f1_nonterminal_states_remain_nonterminal_through_ledger_wrapper() -> None:
    """Reverting F1 maps each state to ``error`` and makes the consumer terminal."""
    for state in (
        states.WORKER_STALLED_CANDIDATE_STATE,
        "awaiting_permission",
        "launch_unconfirmed",
    ):
        assert ledger.terminal_state_for(state) == "unknown"
        assert dispatch._dispatch_record_is_terminal({"state": state}) is False


def test_f1_known_terminal_states_still_close_dispatches() -> None:
    for state in ("complete", "worker_dead", "wedged"):
        assert ledger.terminal_state_for(state) != "unknown"
        assert dispatch._dispatch_record_is_terminal({"state": state}) is True


@REQUIRES_UNSEARCHABLE_ANCESTOR
def test_f2_unsearchable_ledger_ancestor_is_not_an_empty_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverting F2 returns ``[]`` before the real directory listing is attempted."""
    hidden = tmp_path / "hidden"
    runs = hidden / "state" / "runs.d"
    runs.mkdir(parents=True)
    (runs / "queued.json").write_text(
        json.dumps({"dispatch_id": "queued", "state": "queued"}),
        encoding="utf-8",
    )
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(hidden / "state"))

    with _mode(hidden, 0o000):
        assert runs.exists() is False
        with pytest.raises(OSError, match="ledger directory unreadable"):
            ledger.read_records()

    assert [row["dispatch_id"] for row in ledger.read_records()] == ["queued"]


def test_f2_genuinely_absent_ledger_directory_is_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "missing-state"))
    assert ledger.read_records() == []
    assert ledger.last_read_work() == {
        "listed": 0,
        "parsed": 0,
        "skipped_terminal": 0,
    }


@REQUIRES_UNSEARCHABLE_ANCESTOR
def test_f3_finish_reports_inaccessible_existing_dispatch_as_retryable_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverting F3 emits ``missing_dispatch`` for the inaccessible real row."""
    hidden = tmp_path / "hidden"
    state_dir = hidden / "state"
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(state_dir))
    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "existing-finish",
            "state": "running",
            "started_at": ledger.utc_now(),
        }
    )

    with _mode(hidden, 0o000):
        code, payload = _finish("existing-finish")

    assert code == 2
    assert payload == {
        "dispatch_id": "existing-finish",
        "error": "ledger_record_unreadable",
        "ledger_presence": "unknown",
        "ok": False,
        "retryable": True,
    }
    assert ledger.read_record("existing-finish")["state"] == "running"


def test_f3_genuinely_absent_dispatch_is_still_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    code, payload = _finish("absent-finish")
    assert code == 1
    assert payload["error"] == "missing_dispatch"
    assert payload["dispatch_id"] == "absent-finish"


def test_f6_malformed_present_row_is_preserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverting F6 replaces the malformed terminal prefix with ``running``."""
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    path = ledger.record_path("malformed-row", create=True)
    original = b'{"dispatch_id":"malformed-row","state":"complete"'
    path.write_bytes(original)

    with pytest.raises(OSError, match="refusing to overwrite"):
        ledger.write_record({"dispatch_id": "malformed-row", "state": "running"})

    assert path.read_bytes() == original


def test_f6_genuinely_absent_row_can_still_be_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    path = ledger.write_record({"dispatch_id": "new-row", "state": "running"})
    assert json.loads(path.read_text(encoding="utf-8"))["state"] == "running"


def test_unchanged_nonterminal_hold_skips_the_ledger_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    record = {
        "schema": ledger.SCHEMA,
        "dispatch_id": "unchanged-hold",
        "state": "running",
        "sidecar_hold": "live",
        "sidecar_hold_reason": "identity_matches",
    }
    ledger.write_record(record)
    writes: list[dict] = []
    monkeypatch.setattr(ledger, "write_record", lambda value: writes.append(dict(value)))

    ledger._stamp_nonterminal_fields(
        record,
        {"sidecar_hold": "live", "sidecar_hold_reason": "identity_matches"},
    )

    assert writes == []


def test_archive_moves_old_terminal_rows_and_read_record_falls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    now = dt.datetime(2026, 9, 23, 12, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(ledger, "utc_now", lambda: now.isoformat())
    ended_at = now - dt.timedelta(days=ledger.TERMINAL_RECORD_RETENTION_DAYS + 1)
    record = {
        "schema": ledger.SCHEMA,
        "dispatch_id": "archived-id",
        "state": "complete",
        "terminal_state": "complete",
        "ended_at": ended_at.isoformat(),
    }
    live_path = ledger.write_record(record)
    recent_path = ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "recent-terminal",
            "state": "complete",
            "terminal_state": "complete",
            "ended_at": (now - dt.timedelta(days=2)).isoformat(),
        }
    )
    nonterminal_path = ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "old-nonterminal",
            "state": "running",
            "ended_at": ended_at.isoformat(),
        }
    )
    untimed_terminal_path = ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "untimed-terminal",
            "state": "complete",
            "terminal_state": "complete",
        }
    )

    summary = ledger.archive_terminal_records(now=now)

    assert summary["moved"] == 1
    assert not live_path.exists()
    assert recent_path.exists()
    assert nonterminal_path.exists()
    assert untimed_terminal_path.exists()
    archived_path = (
        ledger.runs_archive_dir(create=False)
        / ended_at.strftime("%Y-%m")
        / live_path.name
    )
    assert archived_path.exists()
    assert ledger.read_record("archived-id")["state"] == "complete"


def test_reconcile_includes_archived_terminal_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    project = tmp_path / "project"
    project.mkdir()
    now = dt.datetime(2026, 9, 23, 12, tzinfo=dt.timezone.utc)
    ended_at = now - dt.timedelta(days=ledger.TERMINAL_RECORD_RETENTION_DAYS + 1)
    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "archived-reconcile",
            "project_root": str(project),
            "state": "complete",
            "terminal_state": "complete",
            "ended_at": ended_at.isoformat(),
        }
    )
    ledger.archive_terminal_records(now=now)

    result = ledger.reconcile_terminal_outbox(project)

    assert result["committed"] == 1
    assert not ledger.record_path("archived-reconcile", create=False).exists()
    assert ledger.read_record("archived-reconcile")["terminal_state"] == "complete"


def test_status_reads_live_and_recent_rows_without_parsing_old_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    old_epoch = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)).timestamp()
    for index in range(3000):
        path = runs / f"old-{index:04d}.json"
        path.write_text(
            json.dumps(
                {
                    "dispatch_id": f"old-{index:04d}",
                    "state": "complete",
                    "terminal_state": "complete",
                    "ended_at": "2026-08-01T12:00:00+00:00",
                },
                indent=2,
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
        os.utime(path, (old_epoch, old_epoch))
    (runs / "recent.json").write_text(
        json.dumps(
            {
                "dispatch_id": "recent",
                "state": "complete",
                "terminal_state": "complete",
                "ended_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    (runs / "live.json").write_text(
        json.dumps(
            {"dispatch_id": "live", "state": "queued"},
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(ledger, "scan_surplus", lambda _records: [])

    payload = ledger.status_payload()
    work = ledger.last_read_work()

    assert {row["dispatch_id"] for row in payload["records"]} == {"live", "recent"}
    assert work["listed"] == 3002
    assert work["parsed"] == 2
    assert work["skipped_terminal"] == 3000


def test_f7_relative_retry_delay_without_anchor_is_indeterminate() -> None:
    """Reverting F7 declares the malformed-anchor record immediately eligible."""
    policy = states.retry_policy_for_record(
        {
            "state": states.TRANSIENT_THROTTLE_STATE,
            "retry_after": 60,
            "ended_at": "not-a-timestamp",
        },
        now=2_000.0,
    )
    assert policy == {
        "kind": states.LIMIT_KIND_TRANSIENT,
        "eligible": None,
        "not_before": None,
        "mode": "hold_retry_anchor_unknown",
    }


def test_f7_anchored_retry_delay_becomes_eligible_after_deadline() -> None:
    record = {
        "state": states.TRANSIENT_THROTTLE_STATE,
        "retry_after": 60,
        "observed_at": "1970-01-01T00:16:40+00:00",
    }
    before = states.retry_policy_for_record(record, now=1_059.0)
    after = states.retry_policy_for_record(record, now=1_060.0)
    assert before == {
        "kind": states.LIMIT_KIND_TRANSIENT,
        "eligible": False,
        "not_before": "1970-01-01T00:17:40+00:00",
        "mode": "retry_soon",
    }
    assert after == {
        "kind": states.LIMIT_KIND_TRANSIENT,
        "eligible": True,
        "not_before": None,
        "mode": "retry_soon",
    }


def test_f9_failed_process_scan_is_published_as_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverting F9 publishes the real executable lookup failure as ``[]``."""
    empty_path = tmp_path / "empty-path"
    empty_path.mkdir()
    monkeypatch.setenv("PATH", str(empty_path))

    payload = ledger.status_payload()
    assert payload["surplus_processes"] is None
    assert "surplus worker-like process scan unavailable" in ledger.format_status_lines(
        payload
    )


@REQUIRES_POSIX_SHELL
def test_f9_successful_process_scan_still_reports_real_surplus_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    ps = bin_dir / "ps"
    ps.write_text(
        "#!/bin/sh\nprintf '%s\\n' '424242 codex codex exec worker'\n",
        encoding="utf-8",
    )
    ps.chmod(0o700)
    monkeypatch.setenv("PATH", str(bin_dir))

    assert ledger.scan_surplus([]) == [
        {"pid": 424242, "comm": "codex", "args": "codex exec worker"}
    ]
    assert ledger.scan_surplus([{"worker_pid": 424242}]) == []


def test_find_dispatch_record_oserror_is_unreadable_not_free(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reverting the OSError arm to ``return None`` fabricates "id is free"."""
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "real-row",
            "state": "running",
            "started_at": ledger.utc_now(),
        }
    )
    found = dispatch._find_dispatch_record("real-row")
    assert found is not None and found.get("dispatch_id") == "real-row"
    assert found.get("state") == "running"
    assert dispatch._find_dispatch_record("no-such-id") is None

    def boom(_dispatch_id: str):
        raise OSError("injected unlistable ledger")

    monkeypatch.setattr(dispatch.goalflight_ledger, "read_record", boom)
    record = dispatch._find_dispatch_record("maybe-there")
    assert record is not None, "OSError must not read as a free id"
    assert ledger.record_is_unreadable(record), record


@REQUIRES_UNSEARCHABLE_ANCESTOR
def test_unlistable_runs_dir_lookup_is_not_a_free_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unlistable parent cannot make either lookup invent absence."""
    hidden = tmp_path / "hidden"
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(hidden / "state"))
    ledger.write_record(
        {
            "schema": ledger.SCHEMA,
            "dispatch_id": "existing-lookup",
            "state": "running",
            "started_at": ledger.utc_now(),
        }
    )

    with _mode(hidden, 0o000):
        via_read = ledger.read_record("existing-lookup")
        via_find = dispatch._find_dispatch_record("existing-lookup")
        via_read_missing = ledger.read_record("never-created")
        via_find_missing = dispatch._find_dispatch_record("never-created")

    assert ledger.record_is_unreadable(via_read), via_read
    assert ledger.record_is_unreadable(via_find), via_find
    assert ledger.record_is_unreadable(via_read_missing), via_read_missing
    assert ledger.record_is_unreadable(via_find_missing), via_find_missing
    assert via_read.get("state") != "running"
    assert via_find.get("state") != "running"

    restored = ledger.read_record("existing-lookup")
    assert restored is not None and restored.get("state") == "running"
    assert dispatch._find_dispatch_record("never-created") is None


def test_unfiltered_reads_skip_unused_state_peek_and_remain_fresh(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    path = runs / "owner.json"
    path.write_text(json.dumps({"dispatch_id": "owner", "state": "running"}))
    def unused(_raw):
        raise AssertionError("unfiltered launch reads do not use a state peek")
    monkeypatch.setattr(ledger, "_peek_top_level_state", unused)
    assert ledger.read_records()[0]["state"] == "running"
    replacement = runs / "replacement.tmp"
    replacement.write_text(json.dumps({"dispatch_id": "owner", "state": "starting"}))
    replacement.replace(path)
    assert ledger.read_records()[0]["state"] == "starting"
    path.write_text("unreadable json")
    assert ledger.record_is_unreadable(ledger.read_records()[0])


def test_read_records_keeps_unarchived_vanish_unknown_by_default(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    vanished = runs / "unrelated.json"
    survivor = runs / "survivor.json"
    vanished.write_text(json.dumps({"dispatch_id": "unrelated", "state": "running"}))
    survivor.write_text(json.dumps({"dispatch_id": "survivor", "state": "running"}))
    original = Path.read_text

    def delete_during_read(path, *args, **kwargs):
        if path == vanished:
            path.unlink()
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", delete_during_read)

    rows = ledger.read_records()

    assert [row["dispatch_id"] for row in rows] == ["survivor", "unrelated"]
    assert rows[-1]["state"] == "unreadable"


def test_read_records_does_not_change_absence_for_report_scan(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    vanished = runs / "unrelated.json"
    survivor = runs / "survivor.json"
    vanished.write_text(json.dumps({"dispatch_id": "unrelated", "state": "running"}))
    survivor.write_text(json.dumps({"dispatch_id": "survivor", "state": "running"}))
    original = Path.read_text

    def delete_during_read(path, *args, **kwargs):
        if path == vanished:
            path.unlink()
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", delete_during_read)
    rows = ledger.read_records(vanished="absent")
    assert rows == [{"dispatch_id": "survivor", "state": "running"}]


def test_preworker_discard_during_scan_is_absent_to_dispatch_gates(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    waiting = runs / "waiting.json"
    waiting.write_text(json.dumps({
        "dispatch_id": "waiting",
        "state": "waiting_capacity",
        "project_root": str(tmp_path),
        "preworker_discard_identity": "refusing-attempt",
    }))
    original = Path.read_text
    discarded = False

    def discard_during_read(path, *args, **kwargs):
        nonlocal discarded
        if path == waiting and not discarded:
            discarded = True
            dispatch._discard_preworker_ledger(argparse.Namespace(
                dispatch_id="waiting",
                _preworker_discard_identity="refusing-attempt",
            ))
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", discard_during_read)
    occupancy = dispatch._worktree_incumbent_reason(
        argparse.Namespace(cwd=str(tmp_path), dispatch_id="current", parent_dispatch_id=None)
    )

    assert occupancy == (None, None, None)
    assert ledger.read_record("waiting") is None
    assert not waiting.exists()
    tombstones = ledger.runs_tombstone_dir().glob("waiting.*.json")
    tombstone = json.loads(next(tombstones).read_text())
    assert tombstone["dispatch_id"] == "waiting"
    assert tombstone["attempt_identity"] == "refusing-attempt"
    assert tombstone["state"] == "discarded_preworker"
    assert ledger._read_archived_records() == []


def test_waiting_capacity_record_fields_are_classified(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    prompt = tmp_path / "prompt.md"
    prompt.write_text("test prompt\n", encoding="utf-8")
    dispatch_id = "classified-waiting-capacity"
    args = argparse.Namespace(
        dispatch_id=dispatch_id,
        json=False,
        worker_pid=None,
        status_json=str(tmp_path / "classified-waiting-capacity.status.json"),
        tail=str(tmp_path / "classified-waiting-capacity.tail"),
        request_envelope_json=None,
        parent_dispatch_id=None,
        controller_pid=None,
        controller_session_id=None,
        controller_label=None,
        claimant_pid=None,
        os_sandbox_json=None,
        agent="codex",
        shape=None,
        transport="dispatch",
        account=None,
        project_root=str(tmp_path),
        prompt_id="test-prompt",
        prompt_path=str(prompt),
        acp_session_id=None,
        logical_session_id=dispatch_id,
        lease_id=None,
        stdout_path=str(tmp_path / "worker.out"),
        stderr_path=str(tmp_path / "worker.err"),
        status_path=str(tmp_path / "worker.status.json"),
        state="waiting_capacity",
        preworker_discard_identity="discard-attempt",
    )

    assert ledger.cmd_record(args) == 0
    record = ledger.read_record(dispatch_id)
    assert record is not None
    populated_fields = {
        key for key, value in record.items()
        if value is not None and value is not False and value != "" and value != [] and value != {}
    }
    worker_evidence_fields = {
        "acp_session_id",
        "codex_session_id",
        "engine_pid",
        "engine_session_id",
        "worker_cwd",
        "worker_identity",
        "worker_pid",
        "worker_pgid",
    }
    inert_fields = (
        dispatch._NEVER_LAUNCHED_RECORD_FIELDS
        | dispatch._NEVER_LAUNCHED_PREPARED_RECORD_FIELDS
    )
    assert populated_fields <= inert_fields | worker_evidence_fields
    assert "preworker_discard_identity" in inert_fields
    assert record["preworker_discard_identity"] == "discard-attempt"

    dispatch._record_prelaunch_failure(
        args,
        error="synthetic worktree refusal",
        state="failed_worktree",
        allow_existing_record=True,
    )
    status_record = json.loads(Path(args.status_json).read_text(encoding="utf-8"))
    assert status_record["state"] == "failed_worktree"
    assert status_record["project_root"] == str(tmp_path.resolve())


def test_same_id_loser_cannot_tombstone_winners_waiting_row(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    waiting = runs / "same-id.json"
    waiting.write_text(json.dumps({
        "dispatch_id": "same-id",
        "state": "waiting_capacity",
        "preworker_discard_identity": "winner-attempt",
    }))

    dispatch._discard_preworker_ledger(argparse.Namespace(
        dispatch_id="same-id",
        _preworker_discard_identity="loser-attempt",
    ))

    assert json.loads(waiting.read_text())["preworker_discard_identity"] == "winner-attempt"
    assert list(ledger.runs_tombstone_dir().glob("*.json")) == []


def test_reused_inode_with_different_mtime_does_not_match_tombstone(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    row_path = runs / "reused.json"
    row_path.write_text(json.dumps({"dispatch_id": "reused", "state": "running"}))
    stat = row_path.stat()
    tombstones = ledger.runs_tombstone_dir()
    (tombstones / "reused.old-attempt.json").write_text(json.dumps({
        "dispatch_id": "reused",
        "attempt_identity": "old-attempt",
        "state": "discarded_preworker",
        "timestamp": ledger.utc_now(),
        "record_device": stat.st_dev,
        "record_inode": stat.st_ino,
        "record_mtime_ns": stat.st_mtime_ns + 1,
        "record_size": stat.st_size,
    }))
    original = Path.read_text

    def delete_after_listing(path, *args, **kwargs):
        if path == row_path:
            path.unlink()
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", delete_after_listing)

    rows = ledger.read_records()

    assert len(rows) == 1
    assert ledger.record_is_unreadable(rows[0])


def test_preworker_discard_tombstone_uses_terminal_retention(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    ledger.runs_dir()
    old = ledger.dt.datetime.now(ledger.dt.timezone.utc) - ledger.dt.timedelta(days=8)
    tombstone = ledger.runs_tombstone_dir() / "discarded.attempt.json"
    tombstone.write_text(json.dumps({
        "dispatch_id": "discarded",
        "attempt_identity": "attempt",
        "state": "discarded_preworker",
        "timestamp": old.isoformat(),
    }))
    broken = ledger.runs_tombstone_dir() / "broken.json"
    broken.write_text("not json")
    leftover = ledger.runs_tombstone_dir() / "stale.json.crash.tmp"
    leftover.write_text("partial")
    old_mtime = old.timestamp()
    os.utime(broken, (old_mtime, old_mtime))
    os.utime(leftover, (old_mtime, old_mtime))

    ledger.archive_terminal_records()

    assert not tombstone.exists()
    assert not broken.exists()
    assert not leftover.exists()


def test_vanished_starting_owner_stays_unknown_to_dispatch_gates(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    vanished = runs / "aaa-unrelated.json"
    survivor = runs / "zzz-survivor.json"
    vanished.write_text(json.dumps({
        "dispatch_id": "owner",
        "state": "starting",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "task_ids": ["wanted"],
    }))
    survivor.write_text(json.dumps({"dispatch_id": "survivor", "state": "running"}))
    original = Path.read_text

    def delete_during_read(path, *args, **kwargs):
        if path == vanished:
            path.unlink()
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", delete_during_read)
    launch_args = argparse.Namespace(
        cwd=str(tmp_path),
        dispatch_id="current",
        parent_dispatch_id=None,
        agent="test",
        worker=["--", sys.executable, "-c", "pass"],
        shape="bash",
        os_sandbox=None,
        occupied_worktree_forced=False,
        from_queue=False,
    )
    with pytest.raises(dispatch.DispatchUsageError, match="worktree occupancy.*unknown"):
        dispatch._prepare_attempt_worktree_occupancy(launch_args)
    vanished.write_text(json.dumps({
        "dispatch_id": "owner",
        "state": "starting",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "task_ids": ["wanted"],
    }))
    with pytest.raises(dispatch.DispatchUsageError, match="unreadable evidence"):
        dispatch._redispatch_matching_records(
            {"dispatch_id": "current", "project_root": str(tmp_path), "task_ids": ["wanted"]}
        )
    vanished.write_text(json.dumps({
        "dispatch_id": "owner",
        "state": "starting",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "task_ids": ["wanted"],
    }))
    assert dispatch._ledger_task_ids_advanced(
        ["wanted"], self_dispatch_id="current", self_project_root=str(tmp_path)
    ) == (0, 0, "ledger_unavailable")


def test_read_records_recovers_terminal_row_archived_mid_scan(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    terminal = runs / "terminal.json"
    survivor = runs / "survivor.json"
    terminal.write_text(json.dumps({"dispatch_id": "terminal", "state": "complete"}))
    survivor.write_text(json.dumps({"dispatch_id": "survivor", "state": "running"}))
    original = Path.read_text

    def archive_during_read(path, *args, **kwargs):
        if path == terminal:
            destination = ledger.runs_archive_dir() / "2026-11" / terminal.name
            destination.parent.mkdir(parents=True)
            path.replace(destination)
            raise FileNotFoundError(path)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", archive_during_read)
    occupancy = dispatch._worktree_incumbent_reason(
        argparse.Namespace(cwd=str(tmp_path), dispatch_id="current", parent_dispatch_id=None)
    )
    assert occupancy == (None, None, None)
    assert ledger.read_record("terminal")["state"] == "complete"


def test_launch_cache_reuses_only_unchanged_rows_and_returns_independent_values(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    runs = ledger.runs_dir()
    first = runs / "first.json"
    first.write_text(json.dumps({"dispatch_id": "first", "state": "running", "nested": [1]}))
    now_ns = ledger.time.time_ns()
    monkeypatch.setattr(ledger.time, "time_ns", lambda: now_ns + 10_000_000_000)
    with ledger._cache_launch_records():
        row = ledger.read_records()[0]
        row["state"] = "complete"
        row["nested"].append(2)
        assert ledger.read_records() == [{"dispatch_id": "first", "state": "running", "nested": [1]}]
        assert ledger.last_read_work()["parsed"] == 0
        # Atomic replacement with preserved mtime and size must invalidate by inode.
        stamp = first.stat()
        other = runs / "replace.tmp"
        other.write_text(first.read_text().replace("running", "waiting"))
        os.utime(other, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        assert other.stat().st_size == stamp.st_size
        other.replace(first)
        assert ledger.read_records()[0]["state"] == "waiting"
        assert ledger.last_read_work()["parsed"] == 1
        second = runs / "second.json"
        second.write_text(json.dumps({"dispatch_id": "second", "state": "starting"}))
        assert {r["dispatch_id"] for r in ledger.read_records()} == {"first", "second"}
        first.unlink()
        assert ledger.read_records() == [{"dispatch_id": "second", "state": "starting"}]
        second.write_text("bad json")
        assert ledger.record_is_unreadable(ledger.read_records()[0])
    assert ledger._LAUNCH_RECORD_CACHE.get() is None


@REQUIRES_UNSEARCHABLE_ANCESTOR
def test_launch_cache_preserves_unreadable_file_refusal(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    path = ledger.runs_dir() / "owner.json"
    path.write_text(json.dumps({"dispatch_id": "owner", "state": "running"}))
    with ledger._cache_launch_records():
        assert ledger.read_records()[0]["state"] == "running"
        with _mode(path, 0o000, 0o600):
            assert ledger.record_is_unreadable(ledger.read_records()[0])


def test_launch_cache_does_not_reuse_a_row_changed_during_its_read(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    path = ledger.runs_dir() / "owner.json"
    path.write_text(json.dumps({"dispatch_id": "owner", "state": "running"}))
    original = Path.read_text
    reads = []
    def read(p, *args, **kwargs):
        raw = original(p, *args, **kwargs)
        if p == path:
            reads.append(True)
            if len(reads) == 1:
                replacement = p.with_suffix(".new")
                replacement.write_text(json.dumps({"dispatch_id": "owner", "state": "starting"}))
                replacement.replace(p)
        return raw
    monkeypatch.setattr(Path, "read_text", read)
    with ledger._cache_launch_records():
        assert ledger.read_records()[0]["state"] == "running"
        assert ledger.read_records()[0]["state"] == "starting"
        assert len(reads) == 2


def test_launch_cache_racy_same_size_rewrite_is_read_again(tmp_path, monkeypatch):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    path = ledger.runs_dir() / "owner.json"
    path.write_text(json.dumps({"dispatch_id": "owner", "state": "complete"}))
    stamp = path.stat()
    original_stat = Path.stat
    original_read = Path.read_text
    reads = []

    class CoarseStat:
        # Simulate a same-inode write inside a filesystem timestamp quantum.
        st_mtime_ns = stamp.st_mtime_ns
        st_ctime_ns = stamp.st_ctime_ns
        def __getattr__(self, name):
            return getattr(stamp, name)

    def stat(p, *args, **kwargs):
        return CoarseStat() if p == path else original_stat(p, *args, **kwargs)

    def read(p, *args, **kwargs):
        if p == path:
            reads.append(True)
        return original_read(p, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)
    monkeypatch.setattr(Path, "read_text", read)
    with ledger._cache_launch_records():
        assert ledger.read_records()[0]["state"] == "complete"
        path.write_text(json.dumps({"dispatch_id": "owner", "state": "starting"}))
        os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        assert original_stat(path).st_size == stamp.st_size
        assert ledger.read_records()[0]["state"] == "starting"
        assert len(reads) == 2


def _archive_row(tmp_path, monkeypatch, dispatch_id="archive-row"):
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    now = dt.datetime.now(dt.timezone.utc)
    row = {
        "dispatch_id": dispatch_id, "state": "complete", "terminal_state": "complete",
        "ended_at": (now - dt.timedelta(days=8)).isoformat(),
        "project_root": str(tmp_path),
    }
    return now, row, ledger.write_record(row)


def test_archive_existing_destination_skips_and_continues(tmp_path, monkeypatch, capsys):
    now, row, source = _archive_row(tmp_path, monkeypatch, "a-duplicate")
    destination = ledger.runs_archive_dir() / ledger.parse_utc(row["ended_at"]).strftime("%Y-%m") / source.name
    destination.parent.mkdir(parents=True)
    destination.write_text(json.dumps(row))
    other = ledger.write_record({**row, "dispatch_id": "b-other"})
    result = ledger.archive_terminal_records(now=now)
    assert source.exists()
    assert not other.exists()
    assert result["moved"] == 1
    assert "destination present" in capsys.readouterr().err


def test_archive_deadline_stops_between_candidates(tmp_path, monkeypatch):
    now, row, first = _archive_row(tmp_path, monkeypatch, "a-first")
    second = ledger.write_record({**row, "dispatch_id": "b-second"})
    clock = [0.0]
    monkeypatch.setattr(ledger.time, "monotonic", lambda: clock[0])
    original = Path.replace

    def move_then_expire(path, destination):
        result = original(path, destination)
        if path == first:
            clock[0] = 2.0
        return result

    monkeypatch.setattr(Path, "replace", move_then_expire)
    result = ledger.archive_terminal_records(now=now, deadline=1.0)
    assert result["moved"] == 1
    assert result["remaining"] == 1
    assert result["deadline_reached"]
    assert second.exists()


def test_archive_scans_without_lock_and_rereads_under_lock(tmp_path, monkeypatch):
    now, _row, source = _archive_row(tmp_path, monkeypatch)
    events = []
    held = [False]
    enter = ledger.StateLock.__enter__
    leave = ledger.StateLock.__exit__
    read = Path.read_text

    def acquire(lock):
        events.append("lock")
        held[0] = True
        return enter(lock)

    def release(lock, *args):
        held[0] = False
        return leave(lock, *args)

    def observe(path, *args, **kwargs):
        if path == source:
            events.append("locked-read" if held[0] else "scan")
        return read(path, *args, **kwargs)

    monkeypatch.setattr(ledger.StateLock, "__enter__", acquire)
    monkeypatch.setattr(ledger.StateLock, "__exit__", release)
    monkeypatch.setattr(Path, "read_text", observe)
    assert ledger.archive_terminal_records(now=now)["moved"] == 1
    assert events == ["lock", "scan", "lock", "locked-read"]


def test_archive_rechecks_updated_body_before_move(tmp_path, monkeypatch):
    now, row, source = _archive_row(tmp_path, monkeypatch)
    enter = ledger.StateLock.__enter__

    def update_before_acquire(lock):
        ledger.write_record({**row, "unharvested_work": True})
        return enter(lock)

    monkeypatch.setattr(ledger.StateLock, "__enter__", update_before_acquire)
    assert ledger.archive_terminal_records(now=now)["moved"] == 0
    assert source.exists()
    assert ledger.read_record(row["dispatch_id"])["unharvested_work"]


@pytest.mark.parametrize("when", ["before", "during"])
def test_finish_reads_archived_row_across_terminal_commit(tmp_path, monkeypatch, when):
    now, row, source = _archive_row(tmp_path, monkeypatch)
    # Establish terminal authority with the same outcome before the retry.
    assert _finish(row["dispatch_id"])[0] == 0
    original = ledger.commit_terminal_authority
    if when == "before":
        assert ledger.archive_terminal_records(now=now)["moved"] == 1
    else:
        def archive_after_authority(*args, **kwargs):
            winner = original(*args, **kwargs)
            assert ledger.archive_terminal_records(now=now)["moved"] == 1
            return winner
        monkeypatch.setattr(ledger, "commit_terminal_authority", archive_after_authority)
    code, payload = _finish(row["dispatch_id"])
    assert code == 0, payload
    assert payload["idempotent"]
    assert source.exists()
    assert ledger.read_record(row["dispatch_id"])["state"] == "complete"


def test_queue_account_reads_archived_requeue_source(tmp_path, monkeypatch):
    now, row, _source = _archive_row(tmp_path, monkeypatch)
    ledger.write_record({**row, "agent": "codex", "effective_account": "secondary"})
    assert ledger.archive_terminal_records(now=now)["moved"] == 1
    assert dispatch._queue_entry_provider_account({"requeued_from": row["dispatch_id"]}) == ("codex", "secondary")


def test_finish_initial_read_excludes_concurrent_archive(tmp_path, monkeypatch):
    now, row, source = _archive_row(tmp_path, monkeypatch)
    assert _finish(row["dispatch_id"])[0] == 0
    original = Path.read_text
    attempted = [False]
    results = []
    errors = []

    def archive():
        try:
            results.append(ledger.archive_terminal_records(now=now, deadline=time.monotonic() + 0.1))
        except Exception as exc:
            errors.append(exc)

    def read_while_archiver_waits(path, *args, **kwargs):
        if path == source and threading.current_thread() is threading.main_thread() and not attempted[0]:
            attempted[0] = True
            worker = threading.Thread(target=archive)
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_while_archiver_waits)
    code, payload = _finish(row["dispatch_id"])
    assert code == 0, payload
    assert attempted[0]
    assert not errors
    assert results[0]["moved"] == 0
    assert results[0]["deadline_reached"]
    assert source.exists()


@pytest.mark.parametrize("phase", ["prune", "queue"])
def test_archive_checks_deadline_after_lock_before_scanning(tmp_path, monkeypatch, phase):
    import goalflight_reap_dispatch_homes as reaper

    now, _row, source = _archive_row(tmp_path, monkeypatch)
    clock = [0.0]
    monkeypatch.setattr(ledger.time, "monotonic", lambda: clock[0])
    acquire = ledger.StateLock.try_acquire
    acquisitions = []

    def expire_after_acquiring(deadline):
        lock = acquire(deadline)
        acquisitions.append(lock)
        if len(acquisitions) == (1 if phase == "prune" else 2):
            clock[0] = deadline
        return lock

    monkeypatch.setattr(ledger.StateLock, "try_acquire", expire_after_acquiring)
    if phase == "prune":
        monkeypatch.setattr(ledger, "_prune_preworker_discard_tombstones",
                            lambda *_args: pytest.fail("expired pruning started"))
    else:
        monkeypatch.setattr(reaper, "_pending_codex_home_resume_ids",
                            lambda: pytest.fail("expired queue scan started"))
    result = ledger.archive_terminal_records(now=now, deadline=1.0)
    assert result["deadline_reached"]
    assert result["moved"] == 0
    assert result["remaining"] == (0 if phase == "prune" else 1)
    assert source.exists()


def test_manual_archive_has_finite_sweep_deadline(monkeypatch, capsys):
    import goalflight_reap_dispatch_homes as reaper

    deadlines = []
    monkeypatch.setattr(ledger.time, "monotonic", lambda: 10.0)

    def archive(**kwargs):
        deadlines.append(kwargs.get("deadline"))
        return {"moved": 0, "remaining": 1, "deadline_reached": True}

    monkeypatch.setattr(ledger, "archive_terminal_records", archive)
    assert ledger.cmd_archive(argparse.Namespace(json=True)) == 0
    assert deadlines == [10.0 + reaper._SWEEP_TIMEOUT_SECONDS]
    assert json.loads(capsys.readouterr().out)["remaining"] == 1
