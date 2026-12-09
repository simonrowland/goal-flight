#!/usr/bin/env python3
"""Tests for fleet status --fleet CLI aggregation (Track A goal 9c)."""

from __future__ import annotations

import io
import json
import shutil
import sys
import tempfile
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_fleet as fleet
import goalflight_fleet_billing as billing
import goalflight_fleet_ssh as fleet_ssh
import goalflight_fleet_status as status
import goalflight_fleet_status_cli as fleet_status_cli
import goalflight_fleet_watch as fleet_watch

FIXTURES = ROOT / "tests" / "fixtures" / "fleet_mirrors"


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def green_runner(_argv: list[str]) -> tuple[int, str, str]:
    return 0, '{"models":[{"id":"gpt-5"}]}\n', ""


def _fixture_fleet(fleet_dir: Path, *, node_id: str = "localhost") -> None:
    fleet.bootstrap(fleet_dir)
    fleet_doc = fleet.read_json(fleet_dir / "fleet.json")
    fleet_doc["nodes"] = {
        node_id: {
            "node_id": node_id,
            "status": "active",
            "ssh": {"alias": "localhost", "hostname": "localhost"},
            "repo_root": str(ROOT),
            "state_dir": "~/.goal-flight",
            "billing_accounts": [],
            "added_at": "2026-05-24T12:00:00+00:00",
        }
    }
    fleet._atomic_write_json(fleet_dir / "fleet.json", fleet_doc)


def _write_quarantined_dispatch(fleet_dir: Path, *, node_id: str = "localhost") -> str:
    dispatch_id = "acp-codex-fixture-01"
    dispatch_dir = fleet_dir / "register" / "dispatches" / dispatch_id
    dispatch_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy(FIXTURES / "valid_ok.json", dispatch_dir / "status.json")
    fleet._atomic_write_json(
        dispatch_dir / "meta.json",
        {
            "dispatch_id": dispatch_id,
            "node_id": node_id,
            "lease_active": True,
            "pid_hint": "alive",
            "ssh_reachable": True,
            "last_mirror_seq": 10,
        },
    )
    fleet._atomic_write_json(
        fleet_dir / "register" / "aggregate.json",
        {
            "schema": "goalflight.fleet.register.aggregate.v1",
            "schema_version": 1,
            "min_reader_version": 1,
            "open_user_needs": [],
            "active_dispatches": [dispatch_id],
            "last_steering": None,
        },
    )
    return dispatch_id


def _write_terminal_dispatch(fleet_dir: Path, *, lease_active: bool = True) -> str:
    dispatch_id = "acp-terminal-pid-fixture"
    dispatch_dir = fleet_dir / "register" / "dispatches" / dispatch_id
    dispatch_dir.mkdir(parents=True, exist_ok=True)
    terminal = json.loads((FIXTURES / "valid_ok.json").read_text())
    terminal.update(state="complete", worker_pid=4242)
    fleet._atomic_write_json(dispatch_dir / "status.json", terminal)
    fleet._atomic_write_json(
        dispatch_dir / "meta.json",
        {
            "dispatch_id": dispatch_id,
            "node_id": "localhost",
            "lease_active": lease_active,
            "pid_hint": "alive",
            "ssh_reachable": True,
            "remote_pid_identity": {
                "pid": 4242,
                "lstart": "Thu Jun 11 12:00:00 2026",
                "comm": "python3",
            },
        },
    )
    fleet._atomic_write_json(
        fleet_dir / "register" / "aggregate.json",
        {
            "schema": "goalflight.fleet.register.aggregate.v1",
            "schema_version": 1,
            "min_reader_version": 1,
            "open_user_needs": [],
            "active_dispatches": [dispatch_id],
            "last_steering": None,
        },
    )
    return dispatch_id


def _identity_probe_result(*, alive: object, identity: dict | None) -> dict:
    return {
        "schema": "goalflight.fleet.pid_identity.v1",
        "pid": 4242,
        "alive": alive,
        "identity": identity,
        "identity_reason": "identity_indeterminate" if alive is None else "live" if alive else "dead",
    }


def test_terminal_stale_alive_hint_is_replaced_by_dead_probe() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_terminal_dispatch(fleet_dir)
        dead = _identity_probe_result(alive=False, identity=None)
        with mock.patch.object(
            fleet_ssh,
            "run_ssh",
            return_value={"ok": True, "stdout": json.dumps(dead), "stderr": "", "exit_code": 0},
        ):
            payload = fleet_status_cli.build_fleet_status(fleet_dir)

        row = payload["dispatches"][0]
        saved_meta = json.loads(
            (fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json").read_text()
        )
        assert_true("dead probe preserves terminal", row["state"] == "terminal")
        assert_true("fresh pid hint", row["pid_hint"] == "dead")
        assert_true("pid hint persisted", saved_meta["pid_hint"] == "dead")


def test_terminal_stale_alive_hint_with_same_lstart_stays_quarantined() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_terminal_dispatch(fleet_dir)
        expected_lstart = "Thu Jun 11 12:00:00 2026"
        same_process = _identity_probe_result(
            alive=None,
            identity={"pid": 4242, "lstart": expected_lstart, "comm": "python3"},
        )
        with mock.patch.object(
            fleet_ssh,
            "run_ssh",
            return_value={
                "ok": True,
                "stdout": json.dumps(same_process),
                "stderr": "",
                "exit_code": 0,
            },
        ):
            payload = fleet_status_cli.build_fleet_status(fleet_dir)

        row = payload["dispatches"][0]
        saved_meta = json.loads(
            (fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json").read_text()
        )
        assert_true("same pid and lstart quarantined", row["state"] == "quarantined")
        assert_true("terminal pid reason", row["quarantine_reason"] == status.QUARANTINE_TERMINAL_PID_ALIVE)
        assert_true("fresh pid hint", row["pid_hint"] == "alive")
        assert_true("pid hint persisted", saved_meta["pid_hint"] == "alive")


def test_terminal_unavailable_pid_probe_is_unknown_and_terminal() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_terminal_dispatch(fleet_dir)
        with mock.patch.object(
            fleet_ssh,
            "run_ssh",
            return_value={"ok": False, "stdout": "", "stderr": "ssh unavailable", "exit_code": 255},
        ):
            payload = fleet_status_cli.build_fleet_status(fleet_dir)

        row = payload["dispatches"][0]
        saved_meta = json.loads(
            (fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json").read_text()
        )
        assert_true("unavailable probe preserves terminal", row["state"] == "terminal")
        assert_true("probe failure is unknown", row["pid_hint"] == "unknown")
        assert_true("unknown persisted", saved_meta["pid_hint"] == "unknown")


def test_running_alive_without_lease_remains_quarantined() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_terminal_dispatch(fleet_dir, lease_active=False)
        status_path = fleet_dir / "register" / "dispatches" / dispatch_id / "status.json"
        running = json.loads(status_path.read_text())
        running["state"] = "running"
        fleet._atomic_write_json(status_path, running)
        with mock.patch.object(fleet_ssh, "run_ssh") as run_ssh:
            payload = fleet_status_cli.build_fleet_status(fleet_dir)

        row = payload["dispatches"][0]
        assert_true("running pid without lease quarantined", row["state"] == "quarantined")
        assert_true("lease incident reason", row["quarantine_reason"] == status.QUARANTINE_LEASE_MISSING)
        assert_true("running row not probed", run_ssh.call_count == 0)


def test_terminal_pid_probe_timeout_is_bounded_and_cached_per_node() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        first_id = _write_terminal_dispatch(fleet_dir)
        second_id = f"{first_id}-second"
        first_dir = fleet_dir / "register" / "dispatches" / first_id
        second_dir = fleet_dir / "register" / "dispatches" / second_id
        second_dir.mkdir(parents=True)
        shutil.copy(first_dir / "status.json", second_dir / "status.json")
        second_meta = json.loads((first_dir / "meta.json").read_text())
        second_meta["dispatch_id"] = second_id
        fleet._atomic_write_json(second_dir / "meta.json", second_meta)
        aggregate_path = fleet_dir / "register" / "aggregate.json"
        aggregate = fleet.read_json(aggregate_path)
        aggregate["active_dispatches"].append(second_id)
        fleet._atomic_write_json(aggregate_path, aggregate)

        with mock.patch.object(
            fleet_ssh,
            "run_ssh",
            return_value={
                "ok": False,
                "stdout": "",
                "stderr": "SSH probe timed out after 8s",
                "exit_code": 124,
                "timed_out": True,
            },
        ) as run_ssh, mock.patch.object(
            fleet_ssh,
            "build_ssh_command",
            wraps=fleet_ssh.build_ssh_command,
        ) as build_ssh_command:
            payload = fleet_status_cli.build_fleet_status(fleet_dir)

        assert_true("only one probe for failed node", run_ssh.call_count == 1)
        assert_true("run timeout", run_ssh.call_args.kwargs.get("timeout_s") == 8.0)
        assert_true("ssh connect timeout", build_ssh_command.call_args.kwargs.get("timeout_s") == 8.0)
        assert_true("both terminal rows remain terminal", all(row["state"] == "terminal" for row in payload["dispatches"]))
        assert_true("failed probes are unknown", all(row["pid_hint"] == "unknown" for row in payload["dispatches"]))


def test_terminal_pid_refresh_preserves_meta_and_uses_unique_temp_files() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_terminal_dispatch(fleet_dir)
        dead = _identity_probe_result(alive=False, identity=None)
        temporary_paths: list[Path] = []
        real_named_temporary_file = fleet_watch.tempfile.NamedTemporaryFile

        def record_temp_file(*args, **kwargs):
            handle = real_named_temporary_file(*args, **kwargs)
            temporary_paths.append(Path(handle.name))
            return handle

        with mock.patch.object(fleet_ssh, "run_ssh", return_value={
            "ok": True,
            "stdout": json.dumps(dead),
            "stderr": "",
            "exit_code": 0,
        }), mock.patch.object(fleet_watch, "_read_json_object", return_value={}), mock.patch.object(
            fleet_watch.tempfile,
            "NamedTemporaryFile",
            side_effect=record_temp_file,
        ), mock.patch.object(
            fleet_watch,
            "_mark_meta_identity",
            wraps=fleet_watch._mark_meta_identity,
        ) as mark_meta_identity:
            payload = fleet_status_cli.build_fleet_status(fleet_dir)
            fleet_status_cli.build_fleet_status(fleet_dir)

        meta_path = fleet_dir / "register" / "dispatches" / dispatch_id / "meta.json"
        saved_meta = json.loads(meta_path.read_text())
        refreshed_in_memory = [call.kwargs["meta"] for call in mark_meta_identity.call_args_list]
        assert_true("status sees refreshed hint", payload["dispatches"][0]["pid_hint"] == "dead")
        assert_true("in-memory meta refreshed", all(meta.get("pid_hint") == "dead" for meta in refreshed_in_memory))
        assert_true("registration fields preserved", saved_meta.get("remote_pid_identity", {}).get("pid") == 4242)
        assert_true("lease field preserved", saved_meta.get("lease_active") is True)
        assert_true("node field preserved", saved_meta.get("node_id") == "localhost")
        assert_true("unique temp used per refresh", len(temporary_paths) == 2 and len(set(temporary_paths)) == 2)
        assert_true("temp files share target directory", all(path.parent == meta_path.parent for path in temporary_paths))


def test_build_fleet_status_quarantined_mirror_stale_row() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        billing.link_account_to_node(
            fleet_dir,
            "openai/default",
            "localhost",
            runner=green_runner,
        )
        dispatch_id = _write_quarantined_dispatch(fleet_dir)

        payload = fleet_status_cli.build_fleet_status(fleet_dir)
        assert_true("available", payload["available"] is True)
        assert_true("auth nodes", len(payload["auth"]["nodes"]) == 1)
        assert_true("flat dispatches", len(payload["dispatches"]) == 1)

        row = payload["dispatches"][0]
        assert_true("node", row["node"] == "localhost")
        assert_true("dispatch_id", row["dispatch_id"] == dispatch_id)
        assert_true("state", row["state"] == "quarantined")
        assert_true("reason", row["quarantine_reason"] == status.QUARANTINE_MIRROR_STALE)
        assert_true("may_release", row["may_release"] is False)

        node = payload["nodes"][0]
        assert_true("node dispatches", len(node["dispatches"]) == 1)
        assert_true("auth_probe field", node["accounts"][0]["auth_probe"] == "green")


def test_missing_ssh_reachability_fails_closed_for_release_gate() -> None:
    dispatch_id = "acp-status-missing-reachability"
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_dir = fleet_dir / "register" / "dispatches" / dispatch_id
        dispatch_dir.mkdir(parents=True, exist_ok=True)
        terminal = json.loads((FIXTURES / "valid_ok.json").read_text())
        terminal["state"] = "complete"
        (dispatch_dir / "status.json").write_text(json.dumps(terminal) + "\n")
        fleet._atomic_write_json(
            dispatch_dir / "meta.json",
            {
                "dispatch_id": dispatch_id,
                "node_id": "localhost",
                "lease_active": True,
                "pid_hint": "dead",
            },
        )
        fleet._atomic_write_json(
            fleet_dir / "register" / "aggregate.json",
            {
                "schema": "goalflight.fleet.register.aggregate.v1",
                "schema_version": 1,
                "min_reader_version": 1,
                "open_user_needs": [],
                "active_dispatches": [dispatch_id],
                "last_steering": None,
            },
        )

        payload = fleet_status_cli.build_fleet_status(fleet_dir)
        row = payload["dispatches"][0]

        assert_true("missing ssh not terminal", row["state"] != "terminal")
        assert_true("partition reason", row["quarantine_reason"] == status.QUARANTINE_SSH_PARTITION)
        assert_true("may not release", row["may_release"] is False)


def test_live_only_status_counts_history_without_projecting_registry_rows() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        dispatch_id = _write_quarantined_dispatch(fleet_dir)
        register_dir = fleet_dir / "register" / "dispatches"
        for index in range(25):
            (register_dir / f"ancient-{index:02d}.jsonl").write_text(
                '{"state":"complete"}\n', encoding="utf-8"
            )

        payload = fleet_status_cli.build_fleet_status(
            fleet_dir,
            live_only=True,
        )

        assert_true("only live metadata directory is classified", len(payload["dispatches"]) == 1)
        assert_true("active dispatch remains visible", payload["dispatches"][0]["dispatch_id"] == dispatch_id)
        assert_true("history registry rows become a scalar count", payload["history_excluded"] == 25)
        assert_true("node row counts only live dispatches", payload["nodes"][0]["dispatches"] == payload["dispatches"])


def test_cmd_status_legacy_shape_unchanged() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = fleet.cmd_status(argparse_namespace(fleet_dir=fleet_dir, fleet=False, json=False))
        assert_true("exit ok", code == 0)
        payload = json.loads(buf.getvalue())
        assert_true("legacy files key", "files" in payload)
        assert_true("legacy nodes count", payload["nodes"]["count"] == 1)
        assert_true("no dispatches key", "dispatches" not in payload)


def test_cmd_status_fleet_json_and_table() -> None:
    with tempfile.TemporaryDirectory() as td:
        fleet_dir = Path(td) / "fleet"
        _fixture_fleet(fleet_dir)
        _write_quarantined_dispatch(fleet_dir)

        json_buf = io.StringIO()
        with redirect_stdout(json_buf):
            code = fleet.cmd_status(argparse_namespace(fleet_dir=fleet_dir, fleet=True, json=True))
        assert_true("json exit ok", code == 0)
        payload = json.loads(json_buf.getvalue())
        assert_true("json quarantined", payload["dispatches"][0]["state"] == "quarantined")

        table_buf = io.StringIO()
        with redirect_stdout(table_buf):
            fleet.cmd_status(argparse_namespace(fleet_dir=fleet_dir, fleet=True, json=False))
        table = table_buf.getvalue()
        assert_true("table header", "quarantine_reason" in table)
        assert_true("table row", "mirror_stale" in table)
        assert_true("table dispatch", "acp-codex-fixture-01" in table)


class argparse_namespace:
    def __init__(self, **kwargs) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)


def main() -> None:
    test_build_fleet_status_quarantined_mirror_stale_row()
    test_missing_ssh_reachability_fails_closed_for_release_gate()
    test_terminal_stale_alive_hint_is_replaced_by_dead_probe()
    test_terminal_stale_alive_hint_with_same_lstart_stays_quarantined()
    test_terminal_unavailable_pid_probe_is_unknown_and_terminal()
    test_running_alive_without_lease_remains_quarantined()
    test_terminal_pid_probe_timeout_is_bounded_and_cached_per_node()
    test_terminal_pid_refresh_preserves_meta_and_uses_unique_temp_files()
    test_live_only_status_counts_history_without_projecting_registry_rows()
    test_cmd_status_legacy_shape_unchanged()
    test_cmd_status_fleet_json_and_table()
    print("OK: fleet status CLI tests pass")


if __name__ == "__main__":
    main()
