"""Dead-holder seat reclaim names cwd-live processes and clears orphaned ssh muxes.

A mux is identified by its cwd and the control socket under the holder's
scratch directory. These tests never signal a live process: kill and
``ssh -O exit`` are replaced, and command lines are not a selection input.
"""

from __future__ import annotations

import os
from pathlib import Path
import signal
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_compat  # noqa: E402
import goalflight_dispatch_paths  # noqa: E402
import goalflight_subprocess  # noqa: E402
import goalflight_worktree_pool as pool  # noqa: E402
from test_worktree_seat_pool import finish_seat_holder, make_repo  # noqa: E402


SSH = "/usr/bin/ssh"
HOLDER = "dead-mux"
TOKEN = "mux-start-token"


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=repo,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(result.stderr or result.stdout)
    return result.stdout.strip()


def _scratch(holder: str) -> Path:
    scratch = goalflight_dispatch_paths.worker_scratch_dir(holder)
    scratch.mkdir(parents=True, exist_ok=True)
    return scratch


@pytest.fixture
def dead_seat(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("GOALFLIGHT_WORKTREES_PER_REPO", "1")
    repo = make_repo(tmp_path)
    lease = pool.acquire_worktree_seat(repo, "old")
    seat = lease.path
    finish_seat_holder(lease)
    return repo, seat


def test_unix_socket_paths_parse_lsof_names(monkeypatch: pytest.MonkeyPatch):
    captured: dict[str, tuple[str, int, str]] = {}

    def run(args, **kwargs):
        stdout, rc, stderr = captured["result"]
        return subprocess.CompletedProcess(args, rc, stdout, stderr)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", run)
    captured["result"] = ("p424242\nf5\nn/tmp/scratch/cm.sock\n", 0, "")
    assert pool._process_unix_socket_paths(424242) == ["/tmp/scratch/cm.sock"]
    captured["result"] = ("p424242\nf5\nn/tmp/a.sock->/tmp/b.sock\n", 0, "")
    assert pool._process_unix_socket_paths(424242) == ["/tmp/a.sock", "/tmp/b.sock"]
    captured["result"] = ("p424242\nf5\nn/tmp/a.sock (deleted)\n", 0, "")
    assert pool._process_unix_socket_paths(424242) == ["/tmp/a.sock"]
    captured["result"] = ("", 1, "")
    assert pool._process_unix_socket_paths(424242) == []
    captured["result"] = ("p424242\nG0x1\nn/tmp/a.sock\n", 0, "")
    assert pool._process_unix_socket_paths(424242) is None
    captured["result"] = ("p424242\nf5\nn/tmp/a.sock\n", 0, "boom\n")
    assert pool._process_unix_socket_paths(424242) is None
    assert pool._process_unix_socket_paths(True) is None  # type: ignore[arg-type]
    assert pool._process_unix_socket_paths(0) is None


def test_cwd_live_detail_names_each_pid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    seat = tmp_path / "s-1"
    seat.mkdir()
    monkeypatch.setattr(pool, "_cwd_pid_liveness", lambda pid: True)
    monkeypatch.setattr(pool, "_process_command_text", lambda pid: f"cmd-{pid}")
    detail = pool._cwd_live_process_detail(
        [(7, str(seat)), (8, str(seat)), (9, str(tmp_path))], seat
    )
    assert detail == ": pid=7 command=cmd-7; pid=8 command=cmd-8"


def test_select_ssh_mux_control_path_requires_one_socket_under_scratch(tmp_path: Path):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    sock = scratch / "cm.sock"
    sock.write_text("", encoding="utf-8")
    other = scratch / "second.sock"
    other.write_text("", encoding="utf-8")
    outside = tmp_path / "outside.sock"
    outside.write_text("", encoding="utf-8")
    sibling = tmp_path / "scratch-evil"
    sibling.mkdir()
    sibling_sock = sibling / "cm.sock"
    sibling_sock.write_text("", encoding="utf-8")

    selected = pool._select_ssh_mux_control_path(SSH, [str(sock)], scratch)
    assert selected == sock.resolve()
    assert pool._select_ssh_mux_control_path("/usr/bin/python3", [str(sock)], scratch) is None
    assert pool._select_ssh_mux_control_path(SSH, [str(outside)], scratch) is None
    assert pool._select_ssh_mux_control_path(SSH, [str(sibling_sock)], scratch) is None
    assert pool._select_ssh_mux_control_path(SSH, [str(sock), str(other)], scratch) is None
    assert pool._select_ssh_mux_control_path(SSH, [], scratch) is None
    assert pool._select_ssh_mux_control_path(SSH, None, scratch) is None
    assert pool._select_ssh_mux_control_path(None, [str(sock)], scratch) is None
    assert pool._select_ssh_mux_control_path(
        SSH, [f"{sock}->{outside}"], scratch
    ) == sock.resolve()


def test_control_path_symlink_outside_scratch_is_rejected(tmp_path: Path):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    outside = tmp_path / "outside.sock"
    outside.write_text("", encoding="utf-8")
    link = scratch / "cm.sock"
    link.symlink_to(outside)
    assert pool._select_ssh_mux_control_path(SSH, [str(link)], scratch) is None


def test_ssh_control_exit_requests_exit_without_a_signal(monkeypatch: pytest.MonkeyPatch):
    calls = []
    killed = []

    def run(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", run)
    monkeypatch.setattr(pool.os, "kill", lambda pid, sig: killed.append((pid, sig)))

    pool._ssh_control_exit(Path("/tmp/scratch/mux.sock"))
    argv = calls[0]
    assert argv[0] == "ssh"
    assert argv[argv.index("-O") + 1] == "exit"
    assert "-oControlMaster=no" in argv
    assert "-oControlPath=/tmp/scratch/mux.sock" in argv
    assert killed == []

    calls.clear()
    pool._ssh_control_exit(Path("/tmp/scratch/mux%C.sock"))
    assert "-oControlPath=/tmp/scratch/mux%%C.sock" in calls[0]

    calls.clear()
    pool._ssh_control_exit(Path("relative.sock"))
    assert calls == []


def test_term_verified_pid_requires_matching_start_token(monkeypatch: pytest.MonkeyPatch):
    killed = []
    monkeypatch.setattr(pool.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    monkeypatch.setattr(
        pool.goalflight_compat, "process_identity_matches", lambda pid, token: False
    )
    assert pool._term_verified_pid(424242, TOKEN) is False
    monkeypatch.setattr(
        pool.goalflight_compat, "process_identity_matches", lambda pid, token: None
    )
    assert pool._term_verified_pid(424242, TOKEN) is False
    monkeypatch.setattr(
        pool.goalflight_compat,
        "process_identity_matches",
        lambda pid, token: token == TOKEN,
    )
    assert pool._term_verified_pid(1, TOKEN) is False
    assert pool._term_verified_pid(True, TOKEN) is False  # type: ignore[arg-type]
    assert killed == []
    assert pool._term_verified_pid(424242, TOKEN) is True
    assert killed == [(424242, signal.SIGTERM)]


def _bind_reclaim_probes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    executable: str | dict[int, str],
    sockets: list[str] | dict[int, list[str]],
    identity_for: dict[int, str | None],
    match_for: dict[int, bool | None],
    snapshot: list[tuple[int, str]],
    seat: Path,
):
    events: list[tuple] = []

    def exe(pid: int) -> str | None:
        if isinstance(executable, dict):
            return executable.get(pid)
        return executable

    def socket_paths(pid: int) -> list[str]:
        if isinstance(sockets, dict):
            return sockets.get(pid, [])
        return sockets

    def start_identity(pid: int, include_ancestry: bool = False):
        token = identity_for.get(pid)
        if token is None:
            return None
        return {"pid": pid, "start_token": token}

    def matches(pid: int, token: str):
        expected = match_for.get(pid)
        if expected is True:
            return token == identity_for.get(pid)
        return expected

    def control_exit(path: Path) -> None:
        events.append(("exit", Path(path)))

    def kill(pid: int, sig: int) -> None:
        events.append(("term", pid, sig))

    def argv(pid: int, expected_basename: str | None = None):
        raise AssertionError(f"command line inspected for pid {pid}")

    monkeypatch.setattr(pool, "_process_executable_path", exe)
    monkeypatch.setattr(pool, "_process_unix_socket_paths", socket_paths)
    monkeypatch.setattr(pool.goalflight_compat, "process_start_identity", start_identity)
    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", matches)
    monkeypatch.setattr(pool, "_ssh_control_exit", control_exit)
    monkeypatch.setattr(pool.os, "kill", kill)
    monkeypatch.setattr(goalflight_compat, "process_argv", argv)
    monkeypatch.setattr(
        pool, "_seat_cwd_snapshot", lambda path, **_kwargs: list(snapshot)
    )
    monkeypatch.setattr(pool, "_cwd_pid_liveness", lambda pid: True)
    monkeypatch.setattr(pool, "SSH_MUX_EXIT_CONFIRM_S", 0.0)
    return events, seat


def test_reclaim_exits_socket_before_verified_term(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    pid = 424242
    ended = {"value": False}
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable=SSH,
        sockets=[str(sock)],
        identity_for={pid: TOKEN},
        match_for={pid: True},
        snapshot=[(pid, str(seat))],
        seat=seat,
    )

    def kill(checked: int, sig: int) -> None:
        events.append(("term", checked, sig))
        ended["value"] = True

    def snapshot(path: Path, **_kwargs):
        if ended["value"]:
            return []
        return [(pid, str(seat))]

    monkeypatch.setattr(pool.os, "kill", kill)
    monkeypatch.setattr(pool, "_seat_cwd_snapshot", snapshot)
    assert pool._reclaim_dead_holder_ssh_muxes(seat, HOLDER, [pid]) is True
    assert [kind for kind, *_rest in events] == ["exit", "term"]
    assert events[0][1] == sock.resolve()
    assert events[1][1:] == (pid, signal.SIGTERM)


def test_reclaim_does_not_signal_when_any_occupant_is_not_ssh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    mux_pid = 424242
    other_pid = 424243
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable={mux_pid: SSH, other_pid: "/usr/bin/python3"},
        sockets=[str(sock)],
        identity_for={mux_pid: TOKEN, other_pid: TOKEN},
        match_for={mux_pid: True, other_pid: True},
        snapshot=[(mux_pid, str(seat)), (other_pid, str(seat))],
        seat=seat,
    )
    assert pool._reclaim_dead_holder_ssh_muxes(
        seat, HOLDER, [mux_pid, other_pid]
    ) is False
    assert events == []


def test_reclaim_does_not_signal_without_a_start_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    pid = 424242
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable=SSH,
        sockets=[str(sock)],
        identity_for={pid: None},
        match_for={pid: True},
        snapshot=[(pid, str(seat))],
        seat=seat,
    )
    assert pool._reclaim_dead_holder_ssh_muxes(seat, HOLDER, [pid]) is False
    assert events == []


def test_reclaim_skips_term_when_exit_clears_the_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    pid = 424242
    alive = {"value": True}
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable=SSH,
        sockets=[str(sock)],
        identity_for={pid: TOKEN},
        match_for={pid: True},
        snapshot=[],
        seat=seat,
    )

    def matches(checked: int, token: str):
        return bool(alive["value"] and checked == pid and token == TOKEN)

    def control_exit(path: Path) -> None:
        events.append(("exit", Path(path)))
        alive["value"] = False

    monkeypatch.setattr(pool.goalflight_compat, "process_identity_matches", matches)
    monkeypatch.setattr(pool, "_ssh_control_exit", control_exit)
    assert pool._reclaim_dead_holder_ssh_muxes(seat, HOLDER, [pid]) is True
    assert [kind for kind, *_rest in events] == ["exit"]


def test_reclaim_refuses_when_the_mux_remains(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    pid = 424242
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable=SSH,
        sockets=[str(sock)],
        identity_for={pid: TOKEN},
        match_for={pid: True},
        snapshot=[(pid, str(seat))],
        seat=seat,
    )
    assert pool._reclaim_dead_holder_ssh_muxes(seat, HOLDER, [pid]) is False
    assert [kind for kind, *_rest in events] == ["exit", "term"]


def test_reclaim_does_not_exit_a_control_path_that_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    sock = _scratch(HOLDER) / "cm.sock"
    sock.write_text("", encoding="utf-8")
    pid = 424242
    events, seat = _bind_reclaim_probes(
        monkeypatch,
        executable=SSH,
        sockets=[str(sock)],
        identity_for={pid: TOKEN},
        match_for={pid: True},
        snapshot=[(pid, str(seat))],
        seat=seat,
    )
    seen = {"count": 0}

    def control_path(checked: int, scratch: Path):
        seen["count"] += 1
        if seen["count"] == 1:
            return sock.resolve()
        return None

    monkeypatch.setattr(pool, "_ssh_mux_control_path", control_path)
    assert pool._reclaim_dead_holder_ssh_muxes(seat, HOLDER, [pid]) is False
    assert events == []


def test_claim_refusal_names_cwd_live_pid_and_does_not_signal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    seat = tmp_path / "s-1"
    seat.mkdir()
    pid = os.getpid()
    sock = _scratch("old") / "cm.sock"
    sock.write_text("", encoding="utf-8")
    events: list[tuple] = []
    monkeypatch.setattr(
        pool, "_seat_cwd_snapshot", lambda path, **_kwargs: [(pid, str(seat))]
    )
    monkeypatch.setattr(pool, "_process_executable_path", lambda checked: "/usr/bin/python3")
    monkeypatch.setattr(pool, "_process_unix_socket_paths", lambda checked: [str(sock)])
    monkeypatch.setattr(pool, "_ssh_control_exit", lambda path: events.append(("exit", path)))
    monkeypatch.setattr(
        pool.os, "kill", lambda checked, sig: events.append(("term", checked, sig))
    )
    with pytest.raises(pool.WorktreeSeatUnavailable, match="worker_cwd_live") as raised:
        pool._validate_seat_cwd_at_claim(
            seat, holder_dispatch_id="old", end_orphaned_ssh_muxes=True
        )
    message = str(raised.value)
    assert raised.value.reason == "worker_cwd_live"
    assert f"pid={pid} command={pool._process_command_text(pid)}" in message
    assert events == []


def test_validation_without_reclaim_names_pid_and_does_not_signal(
    dead_seat, monkeypatch: pytest.MonkeyPatch
):
    repo, seat = dead_seat
    pid = os.getpid()
    sock = _scratch("old") / "cm.sock"
    sock.write_text("", encoding="utf-8")
    events: list[tuple] = []
    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda **_kwargs: [(pid, str(seat))])
    monkeypatch.setattr(pool, "_process_executable_path", lambda checked: SSH)
    monkeypatch.setattr(pool, "_process_unix_socket_paths", lambda checked: [str(sock)])
    monkeypatch.setattr(pool, "_ssh_control_exit", lambda path: events.append(("exit", path)))
    monkeypatch.setattr(
        pool.os, "kill", lambda checked, sig: events.append(("term", checked, sig))
    )
    dead = {
        "dispatch_id": "old",
        "state": "complete",
        "worker_pid": 2147483647,
        "worker_identity": {
            "pid": 2147483647,
            "start_token": "exited-test-worker",
        },
    }
    monkeypatch.setattr(pool, "_holder_record", lambda *_args, **_kwargs: (dict(dead), False))

    def census():
        return [(pid, str(seat))]

    with pytest.raises(pool.WorktreeSeatUnavailable, match="worker_cwd_live") as raised:
        pool._validate_holder(
            seat,
            "old",
            project_root=repo,
            process_cwd_census=census,
            end_orphaned_ssh_muxes=False,
        )
    assert raised.value.reason == "worker_cwd_live"
    assert f"pid={pid} command={pool._process_command_text(pid)}" in str(raised.value)
    assert events == []


def test_acquire_reclaims_seat_pinned_only_by_dead_holder_mux(
    dead_seat, monkeypatch: pytest.MonkeyPatch
):
    repo, seat = dead_seat
    pid = os.getpid()
    sock = _scratch("old") / "cm.sock"
    sock.write_text("", encoding="utf-8")
    ended = {"value": False}
    events: list[tuple] = []

    def census(**_kwargs):
        return [(pid, str(seat))]

    def snapshot(path: Path, **_kwargs):
        if ended["value"]:
            return []
        return [(pid, str(seat))]

    def control_exit(path: Path) -> None:
        events.append(("exit", Path(path)))

    def term(checked: int, token: str) -> bool:
        identity = goalflight_compat.process_start_identity(pid)
        assert identity is not None
        assert checked == pid
        assert token == identity["start_token"]
        events.append(("term", checked, token))
        ended["value"] = True
        return True

    monkeypatch.setattr(pool, "_process_cwd_snapshot", census)
    monkeypatch.setattr(pool, "_seat_cwd_snapshot", snapshot)
    monkeypatch.setattr(
        pool, "_process_executable_path", lambda checked: SSH if checked == pid else None
    )
    monkeypatch.setattr(
        pool,
        "_process_unix_socket_paths",
        lambda checked: [str(sock)] if checked == pid else [],
    )
    monkeypatch.setattr(pool, "_ssh_control_exit", control_exit)
    monkeypatch.setattr(pool, "_term_verified_pid", term)
    monkeypatch.setattr(pool, "SSH_MUX_EXIT_CONFIRM_S", 0.0)

    lease = pool.acquire_worktree_seat(repo, "next")
    try:
        assert lease.path == seat
        assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/next"
    finally:
        lease.release()
    kinds = [kind for kind, *_rest in events]
    assert "exit" in kinds and "term" in kinds
    assert kinds.index("exit") < kinds.index("term")
    assert events[kinds.index("exit")][1] == sock.resolve()


def test_occupy_refusal_names_other_cwd_live_process(
    dead_seat, monkeypatch: pytest.MonkeyPatch
):
    repo, seat = dead_seat
    pid = os.getpid()
    sock = _scratch("old") / "cm.sock"
    sock.write_text("", encoding="utf-8")
    events: list[tuple] = []
    monkeypatch.setattr(pool, "_process_cwd_snapshot", lambda **_kwargs: [(pid, str(seat))])
    monkeypatch.setattr(
        pool, "_seat_cwd_snapshot", lambda path, **_kwargs: [(pid, str(seat))]
    )
    monkeypatch.setattr(pool, "_process_executable_path", lambda checked: "/usr/bin/python3")
    monkeypatch.setattr(pool, "_process_unix_socket_paths", lambda checked: [str(sock)])
    monkeypatch.setattr(pool, "_ssh_control_exit", lambda path: events.append(("exit", path)))
    monkeypatch.setattr(pool, "_term_verified_pid", lambda checked, token: events.append(("term", checked)))
    monkeypatch.setattr(pool, "SSH_MUX_EXIT_CONFIRM_S", 0.0)

    with pytest.raises(pool.WorktreeSeatError, match="worker_cwd_live") as raised:
        pool.acquire_worktree_seat(repo, "next", occupy_path=seat)
    assert getattr(raised.value, "reason", None) == "worker_cwd_live"
    assert f"pid={pid} command={pool._process_command_text(pid)}" in str(raised.value)
    assert events == []
    assert _git(seat, "rev-parse", "--abbrev-ref", "HEAD") == "worktree/old"
