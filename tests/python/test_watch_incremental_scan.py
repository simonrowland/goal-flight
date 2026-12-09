"""Incremental tail-scan regressions through the real watcher entry point."""

from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Callable

import pytest


ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

import goalflight_watch as watch  # noqa: E402


POLL_SECS = 0.125
DISPATCH_ID = "incremental-watch"


@pytest.fixture(autouse=True)
def _clear_active_worker_probe_after_test():
    yield
    probe = watch._ACTIVE_WORKER_PROCESS_PROBE
    if probe is not None:
        probe.close()
        if watch._ACTIVE_WORKER_PROCESS_PROBE is probe:
            watch._ACTIVE_WORKER_PROCESS_PROBE = None


def _run_live_watcher(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    initial: bytes,
    on_poll_sleep: Callable[[int, Path], None],
    *,
    dispatch_record: dict | None = None,
) -> tuple[int, list[dict], Path]:
    """Run ``main`` against disk files without invoking process/CPU probes."""

    tail = tmp_path / "worker.tail"
    status = tmp_path / "watcher.status.json"
    tail.write_bytes(initial)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_TASK_STORE_DIR", str(tmp_path / "task-store"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journal"))
    monkeypatch.setenv("GOALFLIGHT_MESSAGES_DIR", str(tmp_path / "messages"))
    monkeypatch.setenv("GOALFLIGHT_WAKE_LEDGER_DIR", str(tmp_path / "wake-ledger"))
    monkeypatch.setenv("GOAL_FLIGHT_PIDFILE_DIR", str(tmp_path / "pids"))
    project_root = Path((dispatch_record or {}).get("project_root") or ROOT)
    owner_label = "incremental-watch-test-controller"
    # b-650-ownerless-attempts.md: terminal marker tests model the dispatch's recorded controller.
    authority = watch.goalflight_journal.open_or_create_journal(project_root)
    owner = authority.claim_or_renew_lease(
        owner_label, principal={"principal_id": owner_label}
    )
    assert owner.committed and owner.value is not None, owner
    prepared = authority.prepare_attempt(
        DISPATCH_ID,
        owner_controller_label=owner_label,
        owner_session_nonce=owner.value.nonce,
    )
    assert prepared.committed and prepared.value is not None, prepared
    started = authority.start_attempt(
        prepared.value.attempt_id, prepared.value.launch_token
    )
    assert started.committed, started
    claimed = watch.goalflight_ledger.claim_attempt_running(
        project_root, DISPATCH_ID, 424242
    )
    assert claimed.lifecycle_state == watch.goalflight_journal.ATTEMPT_RUNNING, claimed
    monkeypatch.setenv("GOALFLIGHT_PROJECT_ROOT", str(project_root))
    monkeypatch.setenv("GOALFLIGHT_CONTROLLER_LABEL", owner_label)
    monkeypatch.setenv("GOALFLIGHT_CONTROLLER_LEASE_NONCE", owner.value.nonce)
    payloads: list[dict] = []
    poll_sleeps = 0
    real_write_status = watch.write_status

    def capture_status(path: Path, payload: dict) -> None:
        payloads.append(json.loads(json.dumps(payload)))
        real_write_status(path, payload)

    def controlled_sleep(seconds: float) -> None:
        nonlocal poll_sleeps
        if seconds == POLL_SECS:
            on_poll_sleep(poll_sleeps, tail)
            poll_sleeps += 1

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "goalflight_watch.py",
            "--pid",
            "424242",
            "--tail",
            str(tail),
            "--status-json",
            str(status),
            "--dispatch-id",
            DISPATCH_ID,
            "--project-root",
            str(project_root),
            "--poll-secs",
            str(POLL_SECS),
            "--max-idle-secs",
            "999999",
            "--agent",
            "test",
        ],
    )
    monkeypatch.setattr(watch, "write_status", capture_status)
    if dispatch_record is not None:
        monkeypatch.setattr(watch, "_load_dispatch_record", lambda _dispatch_id: dispatch_record)
    monkeypatch.setattr(watch.time, "sleep", controlled_sleep)
    monkeypatch.setattr(watch.atexit, "register", lambda _callback: None)
    monkeypatch.setattr(watch.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(
        watch,
        "worker_alive",
        lambda pid, _identity: (True, "live", {"pid": pid}),
    )
    monkeypatch.setattr(watch, "process_group_id", lambda pid: pid)
    monkeypatch.setattr(watch, "pgroup_cpu_pct", lambda _pgid: 1.0)
    monkeypatch.setattr(watch, "system_starved", lambda: False)
    monkeypatch.setattr(watch.TraceLiveness, "sample", lambda self, **_kwargs: {})

    return watch.main(), payloads, tail


def _append(path: Path, content: bytes) -> None:
    with path.open("ab") as handle:
        handle.write(content)


def test_live_entry_point_scans_only_appended_bytes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Input path: main loop -> IncrementalTailScanner.scan -> status tail_scan."""

    initial = b"x\n" * 500_000
    appends = [
        b"STATUS: delta one\n",
        b"STATUS: delta two\n",
        b"COMPLETE: incremental-watch - incremental accounting\n",
    ]

    def grow(index: int, tail: Path) -> None:
        if index >= len(appends):
            raise AssertionError("watcher missed the terminal marker")
        _append(tail, appends[index])

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch, tmp_path, initial, grow
    )

    assert returncode == 0
    scans = [payload["tail_scan"] for payload in payloads if "tail_scan" in payload]
    assert scans[0]["content_bytes"] == len(initial)
    for scan, appended in zip(scans[1:], appends, strict=True):
        assert scan["content_bytes"] == len(appended)
        assert scan["bytes_read"] <= len(appended) + watch.TAIL_SCAN_BOUNDARY_BYTES
        assert scan["lines_materialized"] <= appended.count(b"\n") + 1


def test_live_entry_point_detects_split_marker_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Input path: partial EOF -> next poll suffix -> main terminal payload."""

    suffix = b"LETE: incremental-watch - split across polls\n"

    def finish_line(index: int, tail: Path) -> None:
        if index == 0:
            _append(tail, suffix)
            return
        raise AssertionError("split marker was not detected on its completing poll")

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch, tmp_path, b"COMP", finish_line
    )

    assert returncode == 0
    terminal_payload = payloads[-1]
    assert terminal_payload["terminal_marker"]["kind"] == "COMPLETE"
    assert [m["kind"] for m in terminal_payload["markers"]].count("COMPLETE") == 1
    assert terminal_payload["tail_scan"]["content_bytes"] == len(suffix)


def test_live_status_write_retains_worker_checkout_fields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dispatch_record = {
        "dispatch_id": DISPATCH_ID,
        "attempt_id": "watch-status-attempt",
        "project_root": str(tmp_path),
        "worker_cwd": str(tmp_path),
        "worktree_path": str(tmp_path),
        "worktree_seat": "seat-a",
    }
    # b-650-ownerless-attempts.md: status retention must commit the attempt under its dispatch root.

    def append_terminal(_index: int, tail: Path) -> None:
        _append(tail, b"COMPLETE: incremental-watch - retained status metadata\n")

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch,
        tmp_path,
        b"",
        append_terminal,
        dispatch_record=dispatch_record,
    )

    assert returncode == 0
    terminal_payload = payloads[-1]
    assert terminal_payload["attempt_id"] == dispatch_record["attempt_id"]
    assert terminal_payload["worker_cwd"] == dispatch_record["worker_cwd"]
    assert terminal_payload["worktree_path"] == dispatch_record["worktree_path"]
    assert terminal_payload["worktree_seat"] == dispatch_record["worktree_seat"]


def test_live_entry_point_resyncs_replaced_tail(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Input path: inode replacement -> scanner reset -> status marker -> terminal."""

    old = b"A" * 64 + b"B" * 64
    rotated_prefix = b"STATUS: rotated generation\n"
    rotated = rotated_prefix + b"C" * (64 - len(rotated_prefix)) + b"B" * 64

    def rotate_then_finish(index: int, tail: Path) -> None:
        if index == 0:
            replacement = tail.with_suffix(".replacement")
            replacement.write_bytes(rotated)
            replacement.replace(tail)
            return
        if index == 1:
            _append(tail, b"\nCOMPLETE: incremental-watch - replacement observed\n")
            return
        raise AssertionError("watcher failed to finish after tail replacement")

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch, tmp_path, old, rotate_then_finish
    )

    assert returncode == 0
    replacement_payloads = [
        payload
        for payload in payloads
        if payload.get("tail_scan", {}).get("resync_reason") == "replacement"
    ]
    assert len(replacement_payloads) == 1
    assert any(
        marker["kind"] == "STATUS" and marker["text"] == "rotated generation"
        for marker in replacement_payloads[0]["markers"]
    )
    assert payloads[-1]["terminal_marker"]["kind"] == "COMPLETE"


def test_live_entry_point_resyncs_truncated_tail(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Input path: same-inode shrink -> scanner reset -> later terminal append."""

    def truncate_then_finish(index: int, tail: Path) -> None:
        if index == 0:
            tail.write_bytes(b"")
            return
        if index == 1:
            _append(tail, b"COMPLETE: incremental-watch - after truncation\n")
            return
        raise AssertionError("watcher failed to finish after tail truncation")

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch, tmp_path, b"STATUS: old generation\n", truncate_then_finish
    )

    assert returncode == 0
    truncated_payloads = [
        payload
        for payload in payloads
        if payload.get("tail_scan", {}).get("resync_reason") == "truncated"
    ]
    assert len(truncated_payloads) == 1
    assert truncated_payloads[0]["markers"] == []
    assert payloads[-1]["terminal_marker"]["kind"] == "COMPLETE"


def test_live_entry_point_keeps_unbalanced_fence_state_across_polls(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Input path: prior-poll fence opener -> next-poll marker -> live terminal."""

    marker = b"COMPLETE: incremental-watch - unbalanced fence remains permissive\n"

    def append_marker(index: int, tail: Path) -> None:
        if index == 0:
            _append(tail, marker)
            return
        raise AssertionError("unbalanced cross-poll fence hid the terminal marker")

    returncode, payloads, _tail = _run_live_watcher(
        monkeypatch, tmp_path, b"```text\n", append_marker
    )

    assert returncode == 0
    terminal_payload = payloads[-1]
    assert terminal_payload["terminal_marker"]["kind"] == "COMPLETE"
    assert terminal_payload["tail_scan"]["fence_unbalanced"] is True


def test_scratch_budget_steers_once_until_the_sampled_size_doubles(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    dispatch_id = "scratch-budget-soft"
    mailbox = tmp_path / "scratch-budget.steer.jsonl"
    monkeypatch.setattr(
        watch.goalflight_steer_mailbox, "steer_file",
        lambda _dispatch_id: mailbox,
    )
    soft = watch.DEFAULT_SCRATCH_SOFT_BUDGET_BYTES
    hard = watch.DEFAULT_SCRATCH_HARD_BUDGET_BYTES
    sample = {
        "bytes": soft + watch.SCRATCH_GIB_BYTES,
        "complete": True,
        "largest_subdirs": [
            ("pytest-output", watch.SCRATCH_GIB_BYTES),
            ("baseline-copy", watch.SCRATCH_GIB_BYTES // 2),
            ("bundles", watch.SCRATCH_GIB_BYTES // 4),
        ],
    }

    next_threshold = watch._enforce_scratch_budget_sample(
        dispatch_id,
        sample,
        soft_budget_bytes=soft,
        hard_budget_bytes=hard,
        next_steer_bytes=soft,
        dispatch_record=None,
    )
    entries = watch.goalflight_steer_mailbox.read_steer_entries(mailbox)
    assert len(entries) == 1
    assert "worker scratch is 4.00 GiB" in entries[0]["text"]
    assert "pytest-output" in entries[0]["text"]
    assert "baseline-copy" in entries[0]["text"]
    assert "bundles" in entries[0]["text"]
    assert "remote CI/studios" in entries[0]["text"]

    # A replacement watcher reconstructs its threshold from the steer mailbox.
    restored_threshold = watch._enforce_scratch_budget_sample(
        dispatch_id,
        sample,
        soft_budget_bytes=soft,
        hard_budget_bytes=hard,
        next_steer_bytes=soft,
        dispatch_record=None,
    )
    assert restored_threshold == next_threshold
    assert len(watch.goalflight_steer_mailbox.read_steer_entries(mailbox)) == 1

    below_double = dict(sample, bytes=next_threshold - 1)
    next_threshold = watch._enforce_scratch_budget_sample(
        dispatch_id,
        below_double,
        soft_budget_bytes=soft,
        hard_budget_bytes=hard,
        next_steer_bytes=next_threshold,
        dispatch_record=None,
    )
    assert len(watch.goalflight_steer_mailbox.read_steer_entries(mailbox)) == 1

    above_double = dict(sample, bytes=next_threshold + 1)
    watch._enforce_scratch_budget_sample(
        dispatch_id,
        above_double,
        soft_budget_bytes=soft,
        hard_budget_bytes=hard,
        next_steer_bytes=next_threshold,
        dispatch_record=None,
    )
    assert len(watch.goalflight_steer_mailbox.read_steer_entries(mailbox)) == 2


def test_hard_scratch_budget_posts_one_controller_notice(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    import goalflight_messages as messages

    dispatch_id = "scratch-budget-hard"
    envelopes: list[dict] = []
    posted: list[dict] = []
    monkeypatch.setattr(messages, "default_messages_dir", lambda: tmp_path)
    monkeypatch.setattr(
        messages, "inbox_path", lambda _directory, _dispatch_id: tmp_path / "inbox.jsonl",
    )
    monkeypatch.setattr(
        messages, "read_envelopes_tolerant",
        lambda _path, **_kwargs: list(envelopes),
    )

    def post_message(**kwargs) -> dict:
        posted.append(kwargs)
        envelopes.append({"id": kwargs["event_id"], "ts": "2026-11-24T00:00:00Z"})
        return envelopes[-1]

    monkeypatch.setattr(messages, "post_message", post_message)
    sample = {
        "bytes": watch.DEFAULT_SCRATCH_HARD_BUDGET_BYTES + watch.SCRATCH_GIB_BYTES,
        "complete": True,
        "largest_subdirs": [],
    }
    record = {
        "dispatch_id": dispatch_id,
        "controller_label": "budget-test-controller",
        "project_root": str(tmp_path),
    }
    limits = {
        "soft_budget_bytes": watch.DEFAULT_SCRATCH_SOFT_BUDGET_BYTES,
        "hard_budget_bytes": watch.DEFAULT_SCRATCH_HARD_BUDGET_BYTES,
        "next_steer_bytes": sample["bytes"],
        "dispatch_record": record,
    }

    watch._enforce_scratch_budget_sample(dispatch_id, sample, **limits)
    watch._enforce_scratch_budget_sample(dispatch_id, sample, **limits)

    assert len(posted) == 1
    assert posted[0]["msg_type"] == "controller-notice"
    assert posted[0]["dispatch_id"] == dispatch_id


def test_scratch_size_walk_stops_at_time_and_entry_caps(
    tmp_path: Path,
) -> None:
    root = tmp_path / "scratch"
    root.mkdir()
    for index in range(10):
        (root / f"artifact-{index}").write_bytes(b"x")

    entry_limited = watch._sample_scratch_tree(
        root, time_budget_s=10.0, max_entries=3,
    )
    assert entry_limited is not None
    assert entry_limited["entries"] == 3
    assert entry_limited["complete"] is False

    ticks = iter(index / 10 for index in range(10))
    time_limited = watch._sample_scratch_tree(
        root,
        time_budget_s=0.25,
        max_entries=100,
        monotonic=lambda: next(ticks),
    )
    assert time_limited is not None
    assert time_limited["entries"] == 1
    assert time_limited["complete"] is False


def test_scratch_budget_defaults_and_config_and_environment_overrides(monkeypatch) -> None:
    assert watch._scratch_budget_limits({}) == (
        watch.DEFAULT_SCRATCH_SOFT_BUDGET_BYTES,
        watch.DEFAULT_SCRATCH_HARD_BUDGET_BYTES,
    )
    monkeypatch.setattr(watch, "LOCAL_OVERRIDES", {
        "scratch_soft_budget_gib": 2.5,
        "scratch_hard_budget_gib": 8,
    })
    assert watch._scratch_budget_limits({}) == (
        int(2.5 * watch.SCRATCH_GIB_BYTES),
        8 * watch.SCRATCH_GIB_BYTES,
    )
    soft, hard = watch._scratch_budget_limits({
        "GOALFLIGHT_SCRATCH_SOFT_BUDGET_GIB": "1.5",
        "GOALFLIGHT_SCRATCH_HARD_BUDGET_GIB": "12",
    })
    assert soft == int(1.5 * watch.SCRATCH_GIB_BYTES)
    assert hard == 12 * watch.SCRATCH_GIB_BYTES
