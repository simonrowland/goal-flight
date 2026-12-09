"""Hermetic contracts for the bounded native remote-CI result index."""

from __future__ import annotations

import base64
import json
import shutil
import time
from pathlib import Path

import goalflight_remote_ci_node as node
import pytest


_EXPIRED_RUN_ID = "0123456789abcdef0123456789abcdef"


def _released_run(managed: Path, lease_id: str, released_at: float) -> tuple[Path, dict]:
    run = managed / "runs" / lease_id
    run.mkdir(parents=True)
    lease = {
        "lease_id": lease_id,
        "lease_token": f"token-{lease_id}",
        "request_id": "request-1",
        "arm": "candidate",
        "repo": "goal-flight",
        "sha": "a" * 40,
        "slot": "slot-1",
        "box": "studio-1",
        "measured_hostname": "studio-1.local",
        "destination_address": "192.0.2.10",
        "state": "released",
        "release_reason": "completed",
        "started_at": released_at - 1,
        "released_at": released_at,
        "result_tail_bytes": 1024,
    }
    node.write_json(run / "lease.json", lease)
    node.write_json(run / "result.json", {"returncode": 0, "status": "completed"})
    (run / "holder.lock").touch()
    return run, lease


def test_list_filters_bound_serialized_records_and_keep_required_leases(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    monkeypatch.setattr(node, "pin_managed_root", lambda path: Path(path))
    now = time.time()
    old_released_at = now - node.RELEASED_PAYLOAD_GRACE_SECONDS - 60

    def seed(lease_id, *, repo, state, released_at=None, request_id=None):
        run = managed / "runs" / lease_id
        run.mkdir(parents=True)
        lease = {
            "lease_id": lease_id, "lease_token": f"token-{lease_id}",
            "run_directory": str(run), "repo": repo, "state": state,
        }
        if released_at is not None:
            lease["released_at"] = released_at
        if request_id is not None:
            lease.update(request_id=request_id, arm="candidate")
        node.write_json(run / "lease.json", lease)
        node.write_json(run / "owner.json", {})

    old_lease_id = f"{0:032x}"
    for index in range(2000):
        seed(f"{index:032x}", repo="goal-flight", state="released",
             released_at=old_released_at)
    live_ids = [f"{index:032x}" for index in range(2000, 2003)]
    for lease_id in live_ids:
        seed(lease_id, repo="goal-flight", state="running")
    recent_lease_id = f"{2003:032x}"
    recent_released_at = now - node.RELEASED_PAYLOAD_GRACE_SECONDS + 10
    seed(recent_lease_id, repo="goal-flight", state="released",
         released_at=recent_released_at,
         request_id="recent-request")
    for index in range(2004, 2006):
        seed(f"{index:032x}", repo="other-project", state="running")
    unreadable_lease_id = f"{2006:032x}"
    unreadable = managed / "runs" / unreadable_lease_id
    unreadable.mkdir(parents=True)
    (unreadable / "lease.json").write_text("null", encoding="utf-8")
    node.write_json(unreadable / "request.json", {
        "resident_submission": True, "request_id": "unidentified-request",
        "arm": "candidate",
    })

    def list_runs(**filters):
        return node._dispatch({
            "operation": "list", "managed_root": str(managed),
            "p_cores": 1, "token_pool_size": 1, **filters,
        })

    filtered = list_runs(repo="goal-flight", active_only=True)
    # The reply serializes one record per returned row, so this is the payload work unit.
    serialized_record_count = len(filtered)
    assert serialized_record_count == len(live_ids) + 1
    assert {row["lease_id"] for row in filtered} == {*live_ids, unreadable_lease_id}
    assert any(row["state"] == "UNREADABLE" for row in filtered)

    just_released = list_runs(
        repo="goal-flight", request_id="recent-request", arm="candidate",
        active_only=True,
    )
    assert 0 <= now - recent_released_at < node.RELEASED_PAYLOAD_GRACE_SECONDS
    assert [row["lease_id"] for row in just_released
            if row["state"] != "UNREADABLE"] == [recent_lease_id]
    assert any(row["state"] == "UNREADABLE" for row in just_released)

    old_specific_lease = list_runs(
        repo="goal-flight", lease_id=old_lease_id, active_only=True,
    )
    assert [row["lease_id"] for row in old_specific_lease
            if row["state"] != "UNREADABLE"] == [old_lease_id]

    # Old clients send no filter fields and keep the historical all-runs response.
    unfiltered = list_runs()
    assert len(unfiltered) == 2007
    assert len(json.dumps(filtered)) * 100 < len(json.dumps(unfiltered))


def test_append_rotates_and_archived_run_reads_both_segments(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    released_at = time.time()
    first, first_lease = _released_run(managed, "run-first", released_at)
    second, second_lease = _released_run(managed, "run-second", released_at)
    for run in (first, second):
        (run / "stdout").write_bytes(b"x" * 4096)
        (run / "stderr").write_bytes(b"y" * 4096)

    node.append_result(managed, first_lease, first)
    index = managed / "results" / "index.jsonl"
    monkeypatch.setattr(
        node, "RESULT_INDEX_MAX_BYTES",
        index.stat().st_size + index.stat().st_size // 2,
        raising=False,
    )
    node.append_result(managed, second_lease, second)

    previous = index.with_name("index.jsonl.1")
    assert previous.is_file()
    assert index.stat().st_size < node.RESULT_INDEX_MAX_BYTES
    first_row = node.archived_run(managed, first.name)
    second_row = node.archived_run(managed, second.name)
    assert first_row["run_id"] == first.name
    assert second_row["run_id"] == second.name
    assert "lease" not in first_row
    tail = first_row["result"]["streams"]["stdout"]["tail"]
    assert len(base64.b64decode(tail["bytes_base64"])) <= 1024
    assert base64.b64decode(tail["bytes_base64"]) == b"x" * 1024


def test_rotation_keeps_previous_segment_until_atomic_replace(tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    released_at = time.time()
    first, first_lease = _released_run(managed, "run-first", released_at)
    second, second_lease = _released_run(managed, "run-second", released_at)
    third, third_lease = _released_run(managed, "run-third", released_at)
    for run in (first, second, third):
        (run / "stdout").write_bytes(b"x" * 4096)
        (run / "stderr").write_bytes(b"y" * 4096)

    node.append_result(managed, first_lease, first)
    index = managed / "results" / "index.jsonl"
    previous = index.with_name("index.jsonl.1")
    monkeypatch.setattr(
        node, "RESULT_INDEX_MAX_BYTES",
        index.stat().st_size + index.stat().st_size // 2,
        raising=False,
    )
    node.append_result(managed, second_lease, second)
    shutil.rmtree(first)
    shutil.rmtree(second)

    replace = Path.replace

    def fail_before_replace(path, target):
        if path == index and target == previous:
            assert previous.is_file()
            assert node.archived_run(managed, "run-first")["run_id"] == "run-first"
            assert node.archived_run(managed, "run-second")["run_id"] == "run-second"
            raise OSError("simulated interruption before atomic replacement")
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_before_replace)
    with pytest.raises(OSError, match="simulated interruption"):
        node.append_result(managed, third_lease, third)
    assert index.is_file() and previous.is_file()
    assert node.archived_run(managed, "run-first")["run_id"] == "run-first"
    assert node.archived_run(managed, "run-second")["run_id"] == "run-second"

    monkeypatch.setattr(Path, "replace", replace)
    node.append_result(managed, third_lease, third)
    assert node.archived_run(managed, "run-first") is None
    assert node.archived_run(managed, "run-second")["run_id"] == "run-second"
    assert node.archived_run(managed, "run-third")["run_id"] == "run-third"


def test_aged_out_index_uses_run_markers_for_terminal_status_and_gc(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    index_dir = managed / "results"
    index_dir.mkdir(parents=True)
    (index_dir / "index.jsonl").write_text('{"run_id":"newer","finish":1}\n')
    (index_dir / "index.jsonl.1").write_text('{"run_id":"older","finish":1}\n')
    now = time.time()
    run, lease = _released_run(
        managed, _EXPIRED_RUN_ID,
        now - node.RELEASED_PAYLOAD_GRACE_SECONDS - 10,
    )
    (run / "stdout").write_bytes(b"x" * 4096)
    (run / "stderr").write_bytes(b"y" * 4096)
    (run / "source.bundle").write_bytes(b"bundle")

    archived = node.archived_run(managed, run.name)

    assert archived["run_id"] == run.name
    assert archived["status"] == "completed"
    assert archived["lease"]["released_at"] == lease["released_at"]
    monkeypatch.setattr(
        node, "_CwdSnapshotGuard",
        lambda: type("NoCwd", (), {"intruders": lambda *_args, **_kwargs: []})(),
    )
    rows = node._gc_released_run_payloads(
        managed, False, deadline=time.monotonic() + 10, budget=[1 << 20],
    )
    assert {row["gc_class"] for row in rows} >= {"output_tail"}
    assert any(row["class"] == "ELIGIBLE" and row["gc_class"] == "source_bundle"
               for row in rows)

    shutil.rmtree(run)
    assert node.archived_run(managed, run.name) is None
    monkeypatch.setattr(node, "pin_managed_root", lambda path: Path(path))
    monkeypatch.setattr(node, "_reap_for_node_request", lambda _managed: None)
    with pytest.raises(ValueError, match="run result has expired"):
        node._dispatch({
            "managed_root": str(managed),
            "operation": "status",
            "run_dir": str(run),
            "lease_token": lease["lease_token"],
            "p_cores": 1,
            "token_pool_size": 1,
        })


def test_gc_released_run_without_result_prunes_only_source_bundle(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    released_at = time.time() - node.RELEASED_PAYLOAD_GRACE_SECONDS - 10
    run, _lease = _released_run(managed, "run-no-result", released_at)
    (run / "result.json").unlink()
    (run / "source.bundle").write_bytes(b"bundle")
    (run / "stdout").write_bytes(b"stdout")
    (run / "stderr").write_bytes(b"stderr")
    monkeypatch.setattr(
        node, "_CwdSnapshotGuard",
        lambda: type("NoCwd", (), {"intruders": lambda *_args, **_kwargs: []})(),
    )

    rows = node._gc_released_run_payloads(
        managed, False, deadline=time.monotonic() + 10, budget=[1 << 20],
    )

    assert any(row["class"] == "ELIGIBLE" and row["gc_class"] == "source_bundle"
               and row["path"] == str(run / "source.bundle") for row in rows)
    assert not any(row["gc_class"] == "output_tail" for row in rows)
    assert (run / "source.bundle").is_file()
    assert (run / "stdout").read_bytes() == b"stdout"
    assert (run / "stderr").read_bytes() == b"stderr"

    rows = node._gc_released_run_payloads(
        managed, True, deadline=time.monotonic() + 10, budget=[1 << 20],
    )

    assert any(row["class"] == "ELIGIBLE" and row["gc_class"] == "source_bundle"
               and row["path"] == str(run / "source.bundle") for row in rows)
    assert not (run / "source.bundle").exists()
    assert (run / "stdout").read_bytes() == b"stdout"
    assert (run / "stderr").read_bytes() == b"stderr"


@pytest.mark.parametrize("blocked_by", ["inside-grace", "holder-locked", "not-released"])
def test_gc_keeps_bundle_without_result_until_released_and_unlocked(
        tmp_path, monkeypatch, blocked_by):
    managed = tmp_path / "managed"
    now = time.time()
    released_at = now - node.RELEASED_PAYLOAD_GRACE_SECONDS - 10
    run, lease = _released_run(managed, f"run-{blocked_by}", released_at)
    (run / "result.json").unlink()
    (run / "source.bundle").write_bytes(b"bundle")
    if blocked_by == "inside-grace":
        lease["released_at"] = now - node.RELEASED_PAYLOAD_GRACE_SECONDS + 1
    elif blocked_by == "not-released":
        lease["state"] = "draining"
    node.write_json(run / "lease.json", lease)
    monkeypatch.setattr(
        node, "_CwdSnapshotGuard",
        lambda: type("NoCwd", (), {"intruders": lambda *_args, **_kwargs: []})(),
    )

    holder_lock = node.try_lock(run / "holder.lock") if blocked_by == "holder-locked" else None
    assert blocked_by != "holder-locked" or holder_lock is not None
    try:
        rows = node._gc_released_run_payloads(
            managed, True, deadline=time.monotonic() + 10, budget=[1 << 20],
        )
    finally:
        if holder_lock is not None:
            holder_lock.close()

    assert (run / "source.bundle").is_file()
    assert not any(row.get("gc_class") == "source_bundle" for row in rows)


@pytest.mark.parametrize("unreadable_segment", ["index.jsonl", "index.jsonl.1"])
def test_unreadable_result_index_keeps_run_bodies_this_pass(
        tmp_path, monkeypatch, unreadable_segment):
    managed = tmp_path / "managed"
    old = time.time() - 30 * 24 * 60 * 60
    run, _lease = _released_run(managed, "run-unreadable", old)
    (run / "stdout").write_bytes(b"stdout")
    (run / "stderr").write_bytes(b"stderr")
    (run / "source.bundle").write_bytes(b"bundle")
    index = managed / "results" / "index.jsonl"
    previous = index.with_name("index.jsonl.1")
    index.parent.mkdir(parents=True)
    index.write_text('{"run_id":"current","finish":1}\n')
    previous.write_text('{"run_id":"previous","finish":1}\n')
    unreadable = managed / "results" / unreadable_segment
    open_path = Path.open

    def fail_index_segment(path, *args, **kwargs):
        if path == unreadable:
            raise PermissionError("simulated unreadable result index")
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_index_segment)
    rows = node._gc_released_run_payloads(
        managed, True, deadline=time.monotonic() + 10, budget=[1 << 20],
    )
    assert rows[0]["class"] == "UNKNOWN"
    payload_rows = node.gc_run_bodies(
        managed,
        {"retain_max_count": 0, "retain_max_age_seconds": 0,
         "retain_failure_count": 0, "retain_failure_age_seconds": 0},
        True,
    )
    assert payload_rows[0]["class"] == "UNKNOWN"
    assert all((run / name).is_file() for name in (
        "lease.json", "result.json", "stdout", "stderr", "source.bundle",
    ))


def test_archived_run_reads_previous_segment_if_current_is_unreadable(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    current, previous = node._result_index_paths(managed)
    current.parent.mkdir(parents=True)
    current.write_text('{"run_id":"current","finish":1}\n')
    expected = {"run_id": "previous", "status": "completed", "finish": 2}
    previous.write_text(json.dumps(expected) + "\n")
    open_path = Path.open

    def fail_current_index(path, *args, **kwargs):
        if path == current:
            raise PermissionError("simulated unreadable current index")
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_current_index)
    assert node.archived_run(managed, "previous") == expected


def test_archived_run_falls_back_to_marker_if_both_indexes_are_unreadable(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run, lease = _released_run(managed, "run-from-marker", time.time())
    (run / "stdout").write_text("marker output\n")
    (run / "stderr").write_text("")
    current, previous = node._result_index_paths(managed)
    current.parent.mkdir(parents=True)
    current.write_text("ignored\n")
    previous.write_text("ignored\n")
    open_path = Path.open

    def fail_indexes(path, *args, **kwargs):
        if path in {current, previous}:
            raise PermissionError("simulated unreadable result index")
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail_indexes)
    archived = node.archived_run(managed, run.name)
    assert archived["run_id"] == run.name
    assert archived["lease"]["lease_token"] == lease["lease_token"]


def test_status_keeps_errors_for_unknown_id_token_mismatch_and_bad_paths(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    monkeypatch.setattr(node, "pin_managed_root", lambda path: Path(path))
    monkeypatch.setattr(node, "_reap_for_node_request", lambda _managed: None)

    def status_request(run_dir, token):
        return {
            "managed_root": str(managed), "operation": "status",
            "run_dir": str(run_dir), "lease_token": token,
            "p_cores": 1, "token_pool_size": 1,
        }

    never_issued = managed / "runs" / "never-issued"
    with pytest.raises(ValueError, match="run id was never issued"):
        node._dispatch(status_request(never_issued, "token"))

    outside = tmp_path / "outside" / _EXPIRED_RUN_ID
    with pytest.raises(ValueError, match="outside managed admission runs"):
        node._dispatch(status_request(outside, "token"))

    run, lease = _released_run(managed, _EXPIRED_RUN_ID, time.time())
    (run / "stdout").write_text("cached output\n")
    (run / "stderr").write_text("")
    node.append_result(managed, lease, run)
    shutil.rmtree(run)
    with pytest.raises(ValueError, match="lease token does not match"):
        node._dispatch(status_request(run, "wrong-token"))
    wrong_path = managed / "resident-results" / run.name
    with pytest.raises(ValueError, match="run directory does not match"):
        node._dispatch(status_request(wrong_path, lease["lease_token"]))


def test_archived_run_ignores_a_torn_last_row(tmp_path):
    managed = tmp_path / "managed"
    index = managed / "results" / "index.jsonl"
    index.parent.mkdir(parents=True)
    valid = {"run_id": "finished", "status": "completed", "finish": 12.5}
    index.write_bytes(
        (json.dumps(valid) + "\n").encode() + b'{"run_id":"interrupted"'
    )

    assert node.archived_run(managed, "finished") == valid
    assert node.archived_run(managed, "interrupted") is None


def test_status_returns_released_state_from_compact_index_after_body_gc(
        tmp_path, monkeypatch):
    managed = tmp_path / "managed"
    run, lease = _released_run(managed, "cached-run", time.time())
    (run / "stdout").write_text("finished output\n")
    (run / "stderr").write_text("")
    node.append_result(managed, lease, run)
    shutil.rmtree(run)
    monkeypatch.setattr(node, "pin_managed_root", lambda path: Path(path))
    monkeypatch.setattr(node, "_reap_for_node_request", lambda _managed: None)
    request = {
        "managed_root": str(managed),
        "operation": "status",
        "run_dir": str(run),
        "lease_token": lease["lease_token"],
        "p_cores": 1,
        "token_pool_size": 1,
    }

    status = node._dispatch(request)

    assert status["state"] == "released"
    assert status["lease_token"] == lease["lease_token"]
    assert status["measured_hostname"] == lease["measured_hostname"]
    assert status["destination_address"] == lease["destination_address"]
    assert status["result"]["streams"]["stdout"]["tail"]["text"] == "finished output\n"
    assert base64.b64decode(
        status["result"]["streams"]["stdout"]["tail"]["bytes_base64"]
    ) == b"finished output\n"
