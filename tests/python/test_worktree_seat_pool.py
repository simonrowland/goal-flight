#!/usr/bin/env python3
"""Acceptance tests for the fixed local worktree seat pool."""

from __future__ import annotations

from support import skip_posix_on_native_windows

skip_posix_on_native_windows("worktree seat leases require POSIX fcntl locks")

import ast
import contextlib
import datetime as dt
import errno
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import goalflight_worktree_pool
import goalflight_seat_dedupe
import goalflight_worktree_gc
import goalflight_subprocess
import goalflight_seat_cow
import goalflight_compat
import goalflight_journal
import goalflight_dispatch_paths
import goalflight_ledger

_REAL_REMINT_ARCHIVE_SLOT_ROOT = goalflight_worktree_pool._remint_archive_slot_root
import goalflight_dispatch
import goalflight_worktree_holder_diagnostic


@pytest.fixture(autouse=True)
def _clear_native_seat_cwd_census(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if sys.platform == "darwin":
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_seat_cwd_snapshot",
            lambda *_args, **_kwargs: [],
        )
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )


def test_canonical_terminal_cleanup_uses_dispatch_state_source() -> None:
    states = goalflight_dispatch.goalflight_dispatch_states
    assert goalflight_worktree_pool.goalflight_dispatch_states is states
    excluded = (
        states.SALVAGE_NEEDED_STATES
        | states.WEDGED_TERMINAL_RECORD_STATES
        | states.LIVENESS_RECHECK_STATES
        | {"stalled", "controller_dead"}
    )
    for state in states.TERMINAL_STATES | {"blocked", "quota_exhausted"}:
        expected = state not in excluded
        assert goalflight_worktree_pool._canonical_lock_dispatch_is_terminal(
            {"state": state, "worker_still_alive": False}
        ) is expected, state
        assert goalflight_worktree_pool._canonical_lock_dispatch_is_terminal(
            {"state": state, "worker_still_alive": True}
        ) is False, state
    assert not goalflight_worktree_pool._canonical_lock_dispatch_is_terminal(
        {"state": "running", "worker_still_alive": False}
    )


def assert_true(name: str, condition: bool) -> None:
    if not condition:
        raise AssertionError(name)


def git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"git {' '.join(args)} failed: {result.stderr or result.stdout}"
        )
    return result.stdout.strip()


class _AdvancingDeadlineClock:
    def __init__(self) -> None:
        self.started = time.monotonic()
        self.elapsed = 0.0
        self.requested_sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.started + self.elapsed

    def sleep(self, seconds: float) -> None:
        self.requested_sleeps.append(seconds)
        self.elapsed += max(0.0, seconds)

    def __getattr__(self, name: str):
        return getattr(time, name)


def make_repo(root: Path) -> Path:
    repo = root / "repo"
    repo.mkdir()
    git(repo, "init", "-b", "main")
    git(repo, "config", "user.email", "goalflight-test@example.invalid")
    git(repo, "config", "user.name", "Goal Flight Test")
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    git(repo, "add", "tracked.txt")
    git(repo, "commit", "-m", "base")
    return repo


def configure_rematerialize_default_path(repo: Path) -> None:
    git(repo, "config", "core.sparseCheckout", "false")
    attributes = Path(git(repo, "rev-parse", "--git-path", "info/attributes"))
    if not attributes.is_absolute():
        attributes = repo / attributes
    attributes.unlink(missing_ok=True)


def record_cow_population(monkeypatch: pytest.MonkeyPatch):
    commands: list[tuple[Path, tuple[str, ...]]] = []
    clones: list[tuple[Path, Path, str]] = []
    real_git = goalflight_worktree_pool._git
    real_clone = goalflight_seat_cow.clone_tree_payload

    def record_git(cwd: Path, *args: str, **kwargs):
        commands.append((Path(cwd), tuple(args)))
        return real_git(cwd, *args, **kwargs)

    def record_clone(src: Path, dst: Path, **kwargs) -> str:
        result = real_clone(src, dst, **kwargs)
        clones.append((Path(src), Path(dst), result))
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", record_git)
    monkeypatch.setattr(goalflight_seat_cow, "clone_tree_payload", record_clone)
    return commands, clones


def assert_no_full_checkout(commands: list[tuple[Path, tuple[str, ...]]]) -> None:
    for _cwd, args in commands:
        if "checkout" in args and ({"-f", "--force"} & set(args)):
            raise AssertionError(f"plain full checkout ran: {args!r}")
        if "read-tree" in args and {"--reset", "-u"} <= set(args):
            raise AssertionError(f"empty-index full rewrite ran: {args!r}")


def expect_cow_failure(attempt):
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
        attempt()
    reasons = [caught.value.reason, *(reason for _, reason in caught.value.skipped_slots)]
    assert any(reason in {"cow_required", "cow_remint_failed"} for reason in reasons)
    return caught.value


def test_thirteenth_writer_preparation_waits_for_governor_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    assert goalflight_worktree_pool.SEAT_PREPARATION_SLOT_COUNT == 12
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "SEAT_PREPARATION_LOCK_ROOT",
        tmp_path / "seat-preparation-locks",
    )
    preparing = threading.Event()
    release = threading.Event()
    thirteenth_entered = threading.Event()
    count_lock = threading.Lock()
    call_count = 0
    errors: list[BaseException] = []

    class StopPreparation(Exception):
        pass

    def stop_after_slot(_project_root: Path, **_kwargs) -> None:
        nonlocal call_count
        with count_lock:
            call_count += 1
            if call_count == 12:
                preparing.set()
            elif call_count == 13:
                thirteenth_entered.set()
        if not release.wait(10):
            raise AssertionError("test did not release prepared callers")
        raise StopPreparation

    monkeypatch.setattr(
        goalflight_worktree_pool, "_verify_project_root", stop_after_slot
    )

    def acquire(index: int) -> None:
        try:
            goalflight_worktree_pool.acquire_worktree_seat(
                tmp_path, f"preparation-{index}"
            )
        except StopPreparation:
            return
        except BaseException as exc:
            errors.append(exc)

    callers = [threading.Thread(target=acquire, args=(index,)) for index in range(13)]
    try:
        for caller in callers[:12]:
            caller.start()
        assert preparing.wait(5), "the first twelve preparations did not enter"
        callers[12].start()
        time.sleep(0.2)
        assert not thirteenth_entered.is_set()
        assert call_count == 12
        assert "waiting for seat-preparation slot (12 ahead)" in capsys.readouterr().err
    finally:
        release.set()
        for caller in callers:
            if caller.ident is not None:
                caller.join(5)

    assert not errors
    assert thirteenth_entered.is_set()
    assert call_count == 13
    assert all(not caller.is_alive() for caller in callers)


def test_shared_read_only_deadline_starts_when_governor_slot_is_acquired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "SEAT_PREPARATION_LOCK_ROOT",
        tmp_path / "seat-preparation-locks",
    )
    monkeypatch.setattr(goalflight_worktree_pool, "SEAT_PREPARATION_SLOT_COUNT", 1)
    entered = threading.Event()
    observed_timeouts: list[float | None] = []
    errors: list[BaseException] = []

    class StopPreparation(Exception):
        pass

    def capture_deadline(_project_root: Path, *, timeout=None) -> None:
        observed_timeouts.append(timeout)
        raise StopPreparation

    monkeypatch.setattr(
        goalflight_worktree_pool, "_verify_project_root", capture_deadline
    )
    deadline = time.monotonic() + 1.0

    def acquire() -> None:
        entered.set()
        try:
            goalflight_worktree_pool.shared_read_only_worktree(
                tmp_path, _deadline=deadline
            )
        except StopPreparation:
            return
        except BaseException as exc:
            errors.append(exc)

    with goalflight_worktree_pool._seat_preparation_slot():
        caller = threading.Thread(target=acquire)
        caller.start()
        assert entered.wait(2)
        time.sleep(0.3)
    caller.join(5)

    assert not caller.is_alive()
    assert not errors
    assert len(observed_timeouts) == 1
    assert observed_timeouts[0] is not None and observed_timeouts[0] > 0.8


def test_seat_preparation_guard_preserves_zero_capacity_deadline_sentinel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "SEAT_PREPARATION_LOCK_ROOT",
        tmp_path / "seat-preparation-locks",
    )

    def capture_deadline(*, capacity_deadline: float) -> float:
        return capacity_deadline

    guarded = goalflight_worktree_pool._seat_preparation_guard("capacity_deadline")(
        capture_deadline
    )
    assert guarded(capacity_deadline=0.0) == 0.0


def test_killed_seat_preparation_holder_releases_flock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock_root = tmp_path / "seat-preparation-locks"
    monkeypatch.setattr(
        goalflight_worktree_pool, "SEAT_PREPARATION_LOCK_ROOT", lock_root
    )
    monkeypatch.setattr(goalflight_worktree_pool, "SEAT_PREPARATION_SLOT_COUNT", 1)
    ready = tmp_path / "holder-ready"
    child_code = "\n".join(
        (
            "import pathlib, sys, time",
            "sys.path.insert(0, sys.argv[1])",
            "import goalflight_worktree_pool as pool",
            "pool.SEAT_PREPARATION_LOCK_ROOT = pathlib.Path(sys.argv[2])",
            "pool.SEAT_PREPARATION_SLOT_COUNT = 1",
            "with pool._seat_preparation_slot():",
            "    pathlib.Path(sys.argv[3]).write_text('ready', encoding='utf-8')",
            "    time.sleep(60)",
        )
    )
    child_command = [
        sys.executable,
        "-c",
        child_code,
        str(ROOT / "scripts"),
        str(lock_root),
        str(ready),
    ]
    child = subprocess.Popen(
        child_command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        limit = time.monotonic() + 10
        while not ready.exists() and child.poll() is None and time.monotonic() < limit:
            time.sleep(0.025)
        if not ready.exists():
            _stdout, stderr = child.communicate(timeout=2)
            pytest.fail(f"child did not acquire its slot: {stderr}")
        child.kill()
        child.wait(timeout=5)
        with goalflight_worktree_pool._seat_preparation_slot():
            pass
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)


def make_large_ref_repo(root: Path) -> tuple[Path, str, str, str, str]:
    repo = make_repo(root)
    base = git(repo, "rev-parse", "main")

    git(repo, "checkout", "-q", "-b", "moving-covered", "main")
    (repo / "covered.txt").write_text("covered\n", encoding="utf-8")
    git(repo, "add", "covered.txt")
    git(repo, "commit", "-qm", "covered")
    covered = git(repo, "rev-parse", "HEAD")

    git(repo, "checkout", "-q", "-b", "moving", "main")
    (repo / "moving.txt").write_text("moving\n", encoding="utf-8")
    git(repo, "add", "moving.txt")
    git(repo, "commit", "-qm", "moving")
    moving = git(repo, "rev-parse", "HEAD")

    git(repo, "checkout", "-q", "-b", "detached-source", "main")
    (repo / "detached.txt").write_text("detached\n", encoding="utf-8")
    git(repo, "add", "detached.txt")
    git(repo, "commit", "-qm", "detached")
    detached = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-q", "main")
    git(repo, "branch", "-D", "detached-source")

    git(repo, "pack-refs", "--all", "--prune")
    packed_refs = Path(git(repo, "rev-parse", "--git-path", "packed-refs"))
    if not packed_refs.is_absolute():
        packed_refs = repo / packed_refs
    entries = {
        "refs/heads/main": base,
        "refs/heads/moving": moving,
        "refs/heads/moving-covered": covered,
    }
    for index in range(30_000):
        entries[f"refs/fixture/{index:05d}-{'x' * 80}"] = covered
    assert sum(len(ref) + 1 for ref in entries) > os.sysconf("SC_ARG_MAX")
    packed_refs.write_text(
        "# pack-refs with: peeled fully-peeled sorted\n"
        + "".join(f"{entries[ref]} {ref}\n" for ref in sorted(entries)),
        encoding="utf-8",
    )
    return repo, base, covered, moving, detached


def add_read_only_base(repo: Path, index: int) -> str:
    path = repo / f"read-only-base-{index}.txt"
    path.write_text(f"base {index}\n", encoding="utf-8")
    git(repo, "add", path.name)
    git(repo, "commit", "-m", f"read-only base {index}")
    return git(repo, "rev-parse", "HEAD")


def add_read_only_population_base(repo: Path) -> str:
    for index in range(5):
        path = repo / f"population-base-{index}.txt"
        path.write_text(f"population {index}\n", encoding="utf-8")
        git(repo, "add", path.name)
    git(repo, "commit", "-m", "read-only population base")
    return git(repo, "rev-parse", "HEAD")


def stage_read_only_population_deletions(path: Path) -> None:
    tracked = git(path, "ls-tree", "-r", "--name-only", "HEAD").splitlines()
    git(path, "rm", *tracked[:4])
    (path / "population-stub.txt").write_text("partial population\n", encoding="utf-8")


def read_only_worktrees(repo: Path) -> list[Path]:
    root = (repo / "worktrees" / ".goalflight-readonly").resolve()
    output = git(repo, "worktree", "list", "--porcelain")
    paths = []
    for line in output.splitlines():
        if not line.startswith("worktree "):
            continue
        path = Path(line[len("worktree ") :].strip()).resolve()
        if path.parent == root:
            paths.append(path)
    return sorted(paths)


def make_dangling_read_only_worktree(
    repo: Path, base: str, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, Path]:
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(repo.parent / "state"))
    goalflight_ledger.runs_dir(create=True)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    path = root / base[:16]
    git(
        repo,
        "worktree",
        "add",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    admin = Path(git(repo, "rev-parse", "--git-common-dir")) / "worktrees" / path.name
    if not admin.is_absolute():
        admin = repo / admin
    assert admin.is_dir()
    assert (admin / "gitdir").read_text(encoding="utf-8").strip() == str(path / ".git")
    (path / ".git").unlink()
    (path / "partial-population.txt").write_text("preserve this partial checkout\n")
    record_read_only_holder(
        f"read-only-ledger-seed-{base[:16]}", root / "unrelated-ledger-seed", state="complete"
    )
    return path, admin


def record_read_only_holder(dispatch_id: str, path: Path, *, state: str = "running") -> None:
    record = {
        "dispatch_id": dispatch_id,
        "state": state,
        "worker_cwd": str(path),
        "worktree_path": str(path),
    }
    if state == "complete":
        identity = {"pid": 2147483647, "start_token": "exited-test-worker"}
        record.update(worker_pid=identity["pid"], worker_identity=identity)
    goalflight_ledger.write_record(record)


def record_read_only_waiter(
    dispatch_id: str, project_root: Path, *, worktree_path: Path | None = None
) -> None:
    record = {
        "dispatch_id": dispatch_id,
        "state": "waiting_capacity",
        "terminal_state": "unknown",
        "project_root": str(project_root),
        "agent": "codex",
        "shape": "bash",
        "read_only": True,
        "os_sandbox": {
            "requested_profile": "read-only",
            "enforced_profile": "read-only",
        },
    }
    if worktree_path is not None:
        record["worktree_path"] = str(worktree_path)
    goalflight_ledger.write_record(record)


def record_finished_holder(
    dispatch_id: str,
    identity: dict | None = None,
    *,
    state: str = "complete",
    status_path: Path | None = None,
    lock_holder: str | None = None,
    project_root: Path | None = None,
) -> None:
    """Record an exited synthetic worker and its released seat identity."""
    identity = identity or {"pid": 2147483647, "start_token": "exited-test-worker"}
    assert goalflight_compat.process_identity_matches(
        identity["pid"], identity["start_token"]
    ) is False
    record = {
        "dispatch_id": dispatch_id,
        "state": state,
        "worker_pid": identity["pid"],
        "worker_identity": identity,
    }
    if status_path is not None:
        record["status_path"] = str(status_path)
    if lock_holder is not None:
        record["lock_holder"] = lock_holder
    previous = goalflight_ledger.read_record(dispatch_id) or {}
    goalflight_ledger.write_record(record)
    root_value = previous.get("project_root")
    repo = project_root or (
        Path(root_value) if isinstance(root_value, str) and root_value else Path.cwd()
    )
    raw_path = previous.get("worktree_path") or previous.get("worker_cwd")
    seat_names = [Path(raw_path).name] if isinstance(raw_path, str) and raw_path else []
    if not seat_names:
        try:
            seat_lock_root = goalflight_worktree_pool._seat_lock_root(repo)
            for lock_path in seat_lock_root.iterdir():
                if not lock_path.name.endswith(".lock"):
                    continue
                try:
                    payload = json.loads(lock_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if payload.get("dispatch_id") == dispatch_id:
                    seat_names.append(lock_path.name.removesuffix(".lock"))
        except OSError:
            pass
    for seat_name in seat_names:
        _rewrite_seat_holder_as_dead(repo, seat_name, dispatch_id)


def finish_seat_holder(lease: goalflight_worktree_pool.WorktreeSeatLease) -> None:
    lease.release()
    _rewrite_seat_holder_as_dead(
        lease.path.parent.parent, lease.path.name, lease.dispatch_id
    )
    record_finished_holder(lease.dispatch_id, project_root=lease.path.parent.parent)


def finish_seat_holder_at(
    lease: goalflight_worktree_pool.WorktreeSeatLease,
    *,
    state: str,
    ended_at: str,
) -> None:
    lease.release()
    _rewrite_seat_holder_as_dead(
        lease.path.parent.parent, lease.path.name, lease.dispatch_id
    )
    record_finished_holder(
        lease.dispatch_id, state=state, project_root=lease.path.parent.parent
    )
    record = goalflight_ledger.read_record(lease.dispatch_id)
    assert record
    record["ended_at"] = ended_at
    goalflight_ledger.write_record(record)


def test_large_reset_attribute_check_returns_blocker_under_watchdog() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        bulk = repo / "bulk"
        bulk.mkdir()
        for index in range(20_000):
            name = f"{index:05d}-{'x' * 100}.txt"
            (bulk / name).write_text("tracked\n", encoding="utf-8")
        git(repo, "add", "--", ".")
        git(repo, "commit", "-m", "many tracked paths")

        seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "large-seed")
        finish_seat_holder(seed)

        real_git = shutil.which("git")
        assert real_git is not None
        fake_git_dir = Path(td) / "fake-bin"
        fake_git_dir.mkdir()
        fake_git = fake_git_dir / "git"
        fake_git.write_text(
            "#!/usr/bin/env python3\n"
            "import os\n"
            "import sys\n"
            "import time\n"
            "if len(sys.argv) > 1 and sys.argv[1] == 'check-attr':\n"
            "    sys.stderr.buffer.write(b'x' * 1_000_000)\n"
            "    sys.stderr.flush()\n"
            "    time.sleep(60)\n"
            "os.execv(os.environ['B450_REAL_GIT'], [os.environ['B450_REAL_GIT'], *sys.argv[1:]])\n",
            encoding="utf-8",
        )
        fake_git.chmod(0o755)

        child_code = "\n".join(
            [
                "import sys",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "from pathlib import Path",
                "import goalflight_worktree_pool as pool",
                "setattr(pool, 'SEAT_RESET_GIT_TIMEOUT_S', 0.5)",
                "try:",
                "    pool.acquire_worktree_seat(Path(sys.argv[1]), 'large-reset')",
                "except pool.WorktreeSeatResetRefused as exc:",
                "    print('blocked: ' + str(exc), flush=True)",
                "else:",
                "    raise AssertionError('reset unexpectedly completed')",
            ]
        )
        child_env = os.environ.copy()
        child_env["B450_REAL_GIT"] = real_git
        child_env["PATH"] = f"{fake_git_dir}{os.pathsep}{child_env['PATH']}"
        child = subprocess.Popen(
            [sys.executable, "-c", child_code, str(repo)],
            cwd=str(repo),
            env=child_env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        try:
            stdout, stderr = child.communicate(timeout=30)
        except subprocess.TimeoutExpired as exc:
            with contextlib.suppress(OSError):
                os.killpg(child.pid, signal.SIGKILL)
            child.communicate()
            raise AssertionError(
                "reset-safety check did not return its bounded blocker under the watchdog"
            ) from exc
        result = subprocess.CompletedProcess(
            child.args, child.returncode, stdout=stdout, stderr=stderr
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert result.stdout.startswith("blocked: "), result.stdout
        assert "timed out" in result.stdout, result.stdout


def test_git_proc_uses_file_for_large_input() -> None:
    payload = "path-one\0path-two\n"
    observed: dict[str, object] = {}
    real_run = goalflight_worktree_pool.subprocess.run

    def capture_run(argv, **kwargs):
        observed.update(kwargs)
        assert "input" not in kwargs
        input_file = kwargs["stdin"]
        input_file.seek(0)
        assert input_file.read() == payload.encode("utf-8")
        return subprocess.CompletedProcess(argv, 0, "", "")

    goalflight_worktree_pool.subprocess.run = capture_run
    try:
        result = goalflight_worktree_pool._git_proc(
            Path("."), "check-attr", "--stdin", input_text=payload
        )
    finally:
        goalflight_worktree_pool.subprocess.run = real_run

    assert result is not None and result.returncode == 0
    assert observed["stdin"] is not None


def test_reset_safety_handles_refnames_larger_than_argv_limit() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo, base, covered, moving, detached = make_large_ref_repo(Path(td))
        moving_result = goalflight_worktree_pool.check_reset_preserves_commits(
            repo,
            start=moving,
            base_commit=base,
            moving_ref="refs/heads/moving",
        )
        assert moving_result["verdict"] == goalflight_worktree_pool.NO

        covered_result = goalflight_worktree_pool.check_reset_preserves_commits(
            repo,
            start=covered,
            base_commit=base,
            moving_ref="refs/heads/moving-covered",
        )
        assert covered_result["verdict"] == goalflight_worktree_pool.YES

        git(repo, "checkout", "-q", "--detach", detached)
        detached_result = goalflight_worktree_pool.check_reset_preserves_commits(
            repo,
            start=detached,
            base_commit=base,
            moving_ref=None,
        )
        assert detached_result["verdict"] == goalflight_worktree_pool.NO


def test_pin_unique_commits_handles_refnames_larger_than_argv_limit() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo, base, _covered, moving, _detached = make_large_ref_repo(Path(td))
        git(repo, "checkout", "-q", "moving")
        result = goalflight_worktree_pool.pin_unique_commits(
            repo,
            base_commit=base,
            moving_ref="refs/heads/moving",
            worktree_id="large-ref-pin",
        )
        assert result["verdict"] == goalflight_worktree_pool.YES
        keep_ref = result["keep_ref"]
        assert keep_ref
        assert git(repo, "rev-parse", "--verify", f"{keep_ref}^{{commit}}") == moving


@contextlib.contextmanager
def seat_limit(limit: int):
    name = goalflight_worktree_pool.WORKTREE_SEATS_ENV
    prior = os.environ.get(name)
    os.environ[name] = str(limit)
    try:
        yield
    finally:
        if prior is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = prior


def configure_pool_test_environment(monkeypatch, root: Path, config: Path) -> None:
    values = {
        "GOALFLIGHT_CAPACITY_CONF": str(config),
        "GOALFLIGHT_STATE_DIR": str(root / "state"),
        "GOALFLIGHT_DISPATCH_DIR": str(root / "state" / "dispatch"),
        "GOALFLIGHT_JOURNAL_DIR": str(root / "journal"),
        "GOALFLIGHT_WAKE_LEDGER": str(root / "wake-ledger"),
        "GOALFLIGHT_MESSAGES_DIR": str(root / "messages"),
        "GOALFLIGHT_TASK_STORE": str(root / "task-store"),
        "GOALFLIGHT_TASK_STORE_DIR": str(root / "task-store"),
        "GOALFLIGHT_PIDFILE_DIR": str(root / "pids"),
        "GOAL_FLIGHT_PIDFILE_DIR": str(root / "pids"),
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_remint_archive_slot_root",
        lambda project_root, worktree_path: (
            root
            / "remint-archive"
            / project_root.name
            / worktree_path.relative_to(project_root / "worktrees")
        ),
    )


def set_remint_cow_flag(
    monkeypatch: pytest.MonkeyPatch, root: Path, *, enabled: bool
) -> Path:
    home = root / "isolated-home"
    home.mkdir(exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    flag = home / ".goal-flight" / "remint-cow.flag"
    if enabled:
        flag.parent.mkdir(parents=True, exist_ok=True)
        flag.touch()
    return flag


def _plain_write_audit(source: str, filename: str):
    tree = ast.parse(source, filename=filename)
    parents = {
        child: parent
        for parent in ast.walk(tree)
        for child in ast.iter_child_nodes(parent)
    }
    sites = []
    violations = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        function_name = (
            node.func.id
            if isinstance(node.func, ast.Name)
            else node.func.attr
            if isinstance(node.func, ast.Attribute)
            else ""
        )
        # This helper only checks repository identity; it never executes Git.
        if function_name == "guard_worktree_mutation":
            continue
        arguments = [
            argument.value
            for argument in node.args
            if isinstance(argument, ast.Constant)
            and isinstance(argument.value, str)
        ]
        kind = None
        for index, argument in enumerate(arguments):
            following = arguments[index + 1 :]
            if argument == "checkout" and {"-f", "--force"} & set(following):
                kind = "checkout --force"
            elif (
                argument == "read-tree"
                and "--reset" in following
                and {"-u", "--update"} & set(following)
            ):
                kind = "read-tree --reset -u"
            elif (
                argument == "checkout-index"
                and "--force" in following
                and {"--all", "--stdin"} & set(following)
            ):
                kind = "checkout-index"
            elif (
                argument == "worktree"
                and index + 1 < len(arguments)
                and arguments[index + 1] == "add"
                and "--no-checkout" not in following
            ):
                kind = "worktree add with checkout"
        if kind is None:
            continue
        enclosing = node
        function_scope = "<module>"
        while enclosing in parents:
            enclosing = parents[enclosing]
            if isinstance(enclosing, (ast.FunctionDef, ast.AsyncFunctionDef)):
                function_scope = enclosing.name
                break
        site = (node.lineno, function_scope, kind)
        sites.append((site, node, parents))
        if (
            filename.endswith("goalflight_seat_cow.py")
            and function_scope == "_materialize_sparse_payload"
        ):
            continue
        statement = node
        while statement in parents and not isinstance(statement, ast.stmt):
            statement = parents[statement]
        owner = parents.get(statement)
        siblings = next(
            (
                getattr(owner, field)
                for field in ("body", "orelse", "finalbody")
                if isinstance(getattr(owner, field, None), list)
                and statement in getattr(owner, field)
            ),
            None,
        )
        previous = (
            siblings[siblings.index(statement) - 1]
            if siblings is not None and siblings.index(statement) > 0
            else None
        )
        guarded = (
            isinstance(previous, ast.Expr)
            and isinstance(previous.value, ast.Call)
            and (
                previous.value.func.id
                if isinstance(previous.value.func, ast.Name)
                else previous.value.func.attr
                if isinstance(previous.value.func, ast.Attribute)
                else ""
            )
            == "_plain_checkout_forbidden"
        )
        if not guarded:
            violations.append(site)
    return sites, violations


def add_ignored_seat_cache(seat: Path) -> Path:
    cache = seat / ".pytest_cache" / "remint-marker"
    cache.parent.mkdir(parents=True)
    cache.write_text("old seat cache\n", encoding="utf-8")
    exclude = goalflight_worktree_pool._git_common_dir(seat) / "info" / "exclude"
    old = exclude.read_text(encoding="utf-8") if exclude.exists() else ""
    exclude.write_text(old + "\n.pytest_cache/\n", encoding="utf-8")
    return cache


def _archive_manifest(project_root: Path, checkout: Path) -> dict[str, object]:
    return {
        "version": 1,
        "slot": checkout.name,
        "repo": str(project_root.resolve()),
        "checkout": str(checkout.resolve(strict=False)),
        "files": [],
    }


def _seed_archive(path: Path, project_root: Path, checkout: Path) -> None:
    path.mkdir(parents=True)
    (path / "manifest.json").write_text(
        json.dumps(_archive_manifest(project_root, checkout)), encoding="utf-8",
    )


@pytest.fixture(autouse=True)
def isolate_pool_test_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))


def make_sparse_repo(root: Path) -> tuple[Path, str, Path]:
    repo = make_repo(root)
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    excluded.mkdir(parents=True)
    (excluded / "evidence.txt").write_text("heavy evidence\n", encoding="utf-8")
    (repo / "included.txt").write_text("keep me\n", encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "sparse fixture")
    git(repo, "config", "extensions.worktreeConfig", "true")
    pattern = root / "seat-sparse.pattern"
    pattern.write_text("/*\n!/docs-private/build/remote-pytest/\n", encoding="utf-8")
    return repo, git(repo, "rev-parse", "HEAD"), pattern


def set_origin_default_head(repo: Path, commit: str) -> None:
    git(repo, "update-ref", "refs/remotes/origin/main", commit)
    git(repo, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")


def make_sparse_quarantine_repo(root: Path) -> tuple[Path, str, Path]:
    repo, _base, pattern = make_sparse_repo(root)
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    (excluded / "other.txt").write_text("untouched evidence\n", encoding="utf-8")
    (repo / ".gitattributes").write_text("* text=auto eol=lf\n", encoding="utf-8")
    git(repo, "add", "--", ".")
    git(repo, "commit", "-m", "sparse quarantine fixture")
    return repo, git(repo, "rev-parse", "HEAD"), pattern


def write_pool_config(
    root: Path, repo: Path, pattern: Path | None = None
) -> Path:
    payload = {
        "worktrees_per_repo": 1,
        "seat_cow_templates": {str(repo): False},
    }
    if pattern is not None:
        payload["seat_sparse_pattern_files"] = {str(repo): str(pattern)}
    config = root / "capacity.local.json"
    config.write_text(json.dumps(payload), encoding="utf-8")
    return config


def assert_clean_seat(seat: Path, base: str) -> None:
    assert git(seat, "rev-parse", "HEAD") == base
    assert git(seat, "status", "--porcelain") == ""


def test_configured_new_seat_uses_sparse_checkout(tmp_path: Path, monkeypatch) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-create")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "included.txt").is_file()
        assert not (lease.path / "docs-private" / "build" / "remote-pytest").exists()
        assert (repo / "docs-private" / "build" / "remote-pytest").is_dir()
        assert git(repo, "config", "--get", "core.bare") == "false"
    finally:
        lease.release()


def test_sparse_seat_is_recreated_at_capacity_for_dead_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "1")

    previous = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-previous")
    seat = previous.path
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat.name)
    finish_seat_holder(previous)
    occupancy_lock = goalflight_worktree_pool.worktree_path_lock_path(seat)
    git(repo, "worktree", "remove", "--force", str(seat))
    goalflight_worktree_pool.drop_one_stale_worktree_item(repo, occupancy_lock)

    with goalflight_worktree_pool.acquire_worktree_seat(
        repo, "sparse-recreated"
    ) as recreated:
        assert recreated.path == seat
    assert seat.is_dir()
    assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
        "sparse-recreated"
    )
    lock_root = goalflight_worktree_pool._seat_lock_root(repo)
    assert goalflight_worktree_pool._ring_state_path(lock_root).is_file()
    assert goalflight_worktree_pool._read_ring_hwm(lock_root) == 1

def test_cow_opt_in_uses_full_profile_without_sparse_config(
    tmp_path: Path, monkeypatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    seat = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-full-new", base=base
    )
    try:
        assert_clean_seat(seat.path, base)
        assert "S " not in git(seat.path, "ls-files", "-t")
        report = goalflight_seat_cow.read_seat_cow_report(seat.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "new"
    finally:
        seat.release()


def test_cow_full_profile_reuses_modes_for_current_umask(
    tmp_path: Path, monkeypatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["worktrees_per_repo"] = 2
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    previous = os.umask(0o022)
    try:
        goalflight_seat_cow.refresh_templates_to_head(repo)
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-full-mode-022", base=base
        )
        first_report = goalflight_seat_cow.read_seat_cow_report(first.path)
        assert first_report is not None and first_report["population"] == "cow"
    finally:
        os.umask(previous)

    previous = os.umask(0o077)
    try:
        goalflight_seat_cow.refresh_templates_to_head(repo)
        second = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-full-mode-077", base=base
        )
        try:
            assert_clean_seat(second.path, base)
            assert stat.S_IMODE((second.path / "tracked.txt").stat().st_mode) == 0o600
            assert stat.S_IMODE(second.path.stat().st_mode) == 0o700
            report = goalflight_seat_cow.read_seat_cow_report(second.path)
            assert report is not None and report["population"] == "cow"
            assert report["generation"] != first_report["generation"]
        finally:
            second.release()
    finally:
        first.release()
        os.umask(previous)


def test_cow_full_seat_reuse_without_worktree_config_stays_cow(
    tmp_path: Path, monkeypatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    previous = os.umask(0o022)
    try:
        goalflight_seat_cow.refresh_templates_to_head(repo)
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-no-worktree-config-022", base=base
        )
        first_path = first.path
        first_report = goalflight_seat_cow.read_seat_cow_report(first.path)
        assert first_report is not None and first_report["population"] == "cow"
        finish_seat_holder(first)
    finally:
        os.umask(previous)

    previous = os.umask(0o077)
    try:
        goalflight_seat_cow.refresh_templates_to_head(repo)
        second = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-no-worktree-config-077", base=base
        )
        try:
            assert second.path == first_path
            assert_clean_seat(second.path, base)
            assert stat.S_IMODE((second.path / "tracked.txt").stat().st_mode) == 0o600
            assert stat.S_IMODE(second.path.stat().st_mode) == 0o700
            report = goalflight_seat_cow.read_seat_cow_report(second.path)
            assert report is not None
            assert report["population"] == "cow"
            assert report["operation"] == "remint-on-reuse"
            assert report["generation"] != first_report["generation"]
        finally:
            finish_seat_holder(second)
    finally:
        os.umask(previous)


def test_cow_gitlink_commit_reuse_stays_cow(tmp_path: Path, monkeypatch) -> None:
    repo = make_repo(tmp_path)
    module = repo / "only-module" / "mod"
    module.mkdir(parents=True)
    gitlink_oid = git(repo, "rev-parse", "HEAD")
    git(repo, "update-index", "--add", "--cacheinfo", f"160000,{gitlink_oid},only-module/mod")
    git(repo, "commit", "-m", "add gitlink")
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-gitlink-first", base=base
    )
    first_path = first.path
    finish_seat_holder(first)
    second = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-gitlink-second", base=base
    )
    try:
        assert second.path == first_path
        report = goalflight_seat_cow.read_seat_cow_report(second.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "reuse"
        assert (second.path / "only-module" / "mod").is_dir()
    finally:
        finish_seat_holder(second)


def test_checkout_conversion_fails_closed_without_plain_reuse(
    tmp_path: Path, monkeypatch
) -> None:
    repo = make_repo(tmp_path)
    (repo / ".gitattributes").write_text("tracked.txt ident\n", encoding="utf-8")
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-m", "add ident checkout conversion")
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    commands, _clones = record_cow_population(monkeypatch)
    expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "ident-conversion", base=base
        )
    )
    assert_no_full_checkout(commands)


def test_shared_repository_modes_match_plain_new_and_reused_worktrees(
    tmp_path: Path, monkeypatch
) -> None:
    shared_modes = (None, "false", "umask")

    def configure_shared(repo: Path, shared_mode: str | None) -> None:
        if shared_mode is None:
            subprocess.run(
                ["git", "config", "--local", "--unset", "core.sharedRepository"],
                cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
        else:
            git(repo, "config", "core.sharedRepository", shared_mode)

    def setup_mode_repo(root: Path, enabled: bool) -> tuple[Path, str, Path]:
        root.mkdir()
        repo = make_repo(root)
        (repo / "nested").mkdir()
        (repo / "nested" / "tracked.txt").write_text("nested\n", encoding="utf-8")
        (repo / "linked.txt").symlink_to("tracked.txt")
        git(repo, "add", "nested/tracked.txt", "linked.txt")
        git(repo, "commit", "-m", "nested and symlink")
        base = git(repo, "rev-parse", "HEAD")
        config = write_pool_config(root, repo)
        payload = json.loads(config.read_text(encoding="utf-8"))
        if enabled:
            payload["seat_cow_templates"] = {str(repo): True}
        config.write_text(json.dumps(payload), encoding="utf-8")
        configure_pool_test_environment(monkeypatch, root, config)
        return repo, base, config

    def mode_snapshot(path: Path) -> dict[str, int]:
        entries = {
            "root": Path("."),
            "file": Path("tracked.txt"),
            "directory": Path("nested"),
            "nested-file": Path("nested/tracked.txt"),
            "symlink": Path("linked.txt"),
        }
        return {name: (path / entry).lstat().st_mode for name, entry in entries.items()}

    def assert_modes_match(cow_path: Path, plain_path: Path) -> None:
        cow_modes = mode_snapshot(cow_path)
        plain_modes = mode_snapshot(plain_path)
        assert cow_modes == plain_modes, {
            name: (oct(plain_modes[name]), oct(cow_modes[name]))
            for name in plain_modes
            if plain_modes[name] != cow_modes[name]
        }

    for shared_mode in shared_modes:
        for umask in (0o022, 0o077):
            case_name = shared_mode or "unset"
            new_root = tmp_path / f"new-{case_name}-{umask:o}"
            repo, base, _config = setup_mode_repo(new_root, enabled=True)
            previous = os.umask(umask)
            try:
                goalflight_seat_cow.refresh_templates_to_head(repo)
                configure_shared(repo, shared_mode)
                reference = new_root / "reference"
                plain = subprocess.run(
                    ["git", "worktree", "add", "--detach", str(reference), base],
                    cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
                assert plain.returncode == 0, plain.stderr.decode()
                first = goalflight_worktree_pool.acquire_worktree_seat(
                    repo, f"cow-new-{case_name}-{umask:o}", base=base
                )
                try:
                    assert_modes_match(first.path, reference)
                    report = goalflight_seat_cow.read_seat_cow_report(first.path)
                    assert report is not None and report["population"] == "cow"
                finally:
                    finish_seat_holder(first)
                subprocess.run(
                    ["git", "worktree", "remove", "--force", str(reference)],
                    cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
            finally:
                os.umask(previous)

            reuse_root = tmp_path / f"reuse-{case_name}-{umask:o}"
            repo, base, _config = setup_mode_repo(reuse_root, enabled=True)
            reference = reuse_root / "reference"
            previous = os.umask(umask)
            try:
                goalflight_seat_cow.refresh_templates_to_head(repo)
                configure_shared(repo, "umask")
                plain = subprocess.run(
                    ["git", "worktree", "add", "--detach", str(reference), base],
                    cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
                assert plain.returncode == 0, plain.stderr.decode()
                first = goalflight_worktree_pool.acquire_worktree_seat(
                    repo, f"cow-group-{case_name}-{umask:o}", base=base
                )
                first_path = first.path
                first_report = goalflight_seat_cow.read_seat_cow_report(first.path)
                assert first_report is not None and first_report["population"] == "cow"
                finish_seat_holder(first)
            finally:
                os.umask(previous)

            previous = os.umask(umask)
            try:
                configure_shared(repo, shared_mode)
                plain_checkout = subprocess.run(
                    [
                        "git", "-C", str(reference), "checkout",
                        "--no-overwrite-ignore", "-f", "-B",
                        f"worktree/plain-{case_name}-{umask:o}", base,
                    ],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
                assert plain_checkout.returncode == 0, plain_checkout.stderr.decode()
                second = goalflight_worktree_pool.acquire_worktree_seat(
                    repo, f"cow-reuse-{case_name}-{umask:o}", base=base
                )
                try:
                    assert second.path == first_path
                    assert_modes_match(second.path, reference)
                    report = goalflight_seat_cow.read_seat_cow_report(second.path)
                    assert report is not None and report["population"] == "cow"
                finally:
                    finish_seat_holder(second)
                subprocess.run(
                    ["git", "worktree", "remove", "--force", str(reference)],
                    cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
            finally:
                os.umask(previous)


def test_cow_sparse_degenerate_pattern_fails_without_full_checkout(
    tmp_path: Path, monkeypatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    pattern.write_text("/*\n!no-such-tracked-path\n", encoding="utf-8")
    config = write_pool_config(tmp_path, repo, pattern)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    commands, _clones = record_cow_population(monkeypatch)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-sparse-degenerate", base=base
        )
    )
    assert failure.reason == "cow_required"
    assert_no_full_checkout(commands)


def test_reused_cow_seat_keeps_missing_template_unpublished(
    tmp_path: Path, monkeypatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-reuse-first", base=base
    )
    first_path = first.path
    finish_seat_holder(first)
    shutil.rmtree(goalflight_seat_cow.templates_root(repo))
    assert not goalflight_seat_cow.templates_root(repo).exists()

    def no_remint(*_args, **_kwargs):
        pytest.fail("same-base CoW reuse must not create a replacement seat")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_create_seat_worktree", no_remint
    )
    second = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-reuse-second", base=base
    )
    try:
        assert second.path == first_path
        assert not goalflight_seat_cow.templates_root(repo).exists()
        assert_clean_seat(second.path, base)
        report = goalflight_seat_cow.read_seat_cow_report(second.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "reuse"
    finally:
        finish_seat_holder(second)


def _publish_test_template(repo: Path) -> None:
    # The remint flag also requires a template when the project setting is off.
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=git(repo, "rev-parse", "HEAD"),
        pattern=goalflight_worktree_pool._cow_profile_pattern(repo),
    ) is None


def _enable_seat_cow(config: Path, repo: Path) -> None:
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")


@pytest.mark.parametrize("sparse", (False, True), ids=("full", "sparse"))
def test_new_writable_cow_population_uses_separate_probe_budgets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sparse: bool
) -> None:
    if sparse:
        repo, base, pattern = make_sparse_repo(tmp_path)
        sparse_pattern = pattern.read_text(encoding="utf-8")
        config = write_pool_config(tmp_path, repo, pattern)
    else:
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        sparse_pattern = "/*\n"
        config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    dispatch_id = f"bounded-{('sparse' if sparse else 'full')}"
    branch = goalflight_worktree_pool.seat_branch_name(dispatch_id)
    git(repo, "branch", branch, base)
    real_prime = goalflight_seat_cow.prime_sparse_worktree
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern=sparse_pattern
    ) is None
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, sparse_pattern),
    )

    prime_deadlines: list[float] = []
    population_started = False
    prime_running = False

    def prime(
        _project_root: Path,
        _worktree_path: Path,
        *,
        deadline: float,
        operation: str,
        **_kwargs,
    ) -> dict:
        nonlocal population_started
        nonlocal prime_running
        population_started = True
        prime_running = True
        prime_deadlines.append(deadline)
        try:
            return real_prime(
                _project_root,
                _worktree_path,
                operation=operation,
                deadline=deadline,
                **_kwargs,
            )
        finally:
            prime_running = False

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", prime)
    real_pin = goalflight_worktree_pool._pin_existing_target_branch
    pin_deadlines: list[float | None] = []

    def observe_pin(*args, **kwargs):
        pin_deadlines.append(kwargs.get("deadline"))
        return real_pin(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_pin_existing_target_branch", observe_pin
    )
    real_git = goalflight_worktree_pool._git
    population_git_calls: list[tuple[tuple[str, ...], dict]] = []
    post_population_probes: dict[str, list[dict]] = {"head": [], "status": []}
    worktree_add_calls: list[dict] = []

    def observe_git(cwd: Path, *args: str, **kwargs):
        command = args
        while command[:1] == ("-c",):
            command = command[2:]
        if command[:2] == ("worktree", "add"):
            worktree_add_calls.append(dict(kwargs))
        if population_started and not prime_running and command[:2] == ("rev-parse", "HEAD"):
            post_population_probes["head"].append(dict(kwargs))
        elif population_started and not prime_running and command[:1] == ("status",):
            post_population_probes["status"].append(dict(kwargs))
        elif population_started and command[:1] in {
            ("checkout",),
            ("checkout-index",),
            ("read-tree",),
            ("sparse-checkout",),
            ("update-index",),
        }:
            population_git_calls.append((command, dict(kwargs)))
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", observe_git)
    real_git_nul = goalflight_worktree_pool._git_nul
    git_nul_probe_kwargs: list[dict] = []

    def observe_git_nul(cwd: Path, *args: str, **kwargs):
        if population_started and args[:1] == ("ls-files",):
            git_nul_probe_kwargs.append(dict(kwargs))
        return real_git_nul(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git_nul", observe_git_nul)
    real_normalize = goalflight_seat_cow.normalize_checkout_modes
    normalize_deadlines: list[float | None] = []

    def observe_normalize(worktree_path: Path, *args, **kwargs) -> None:
        normalize_deadlines.append(kwargs.get("deadline"))
        real_normalize(worktree_path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "normalize_checkout_modes", observe_normalize
    )

    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, dispatch_id, base=base
    )
    population_started = False
    try:
        assert_clean_seat(lease.path, base)
        assert len(prime_deadlines) == 1
        deadline = prime_deadlines[0]
        assert pin_deadlines == [deadline]
        assert normalize_deadlines == []
        assert len(worktree_add_calls) == 1
        assert worktree_add_calls[0].get("deadline") == deadline
        assert worktree_add_calls[0].get("population") is True
        assert not any(command[:1] == ("read-tree",) for command, _ in population_git_calls)
        for _command, kwargs in population_git_calls:
            assert kwargs.get("deadline") == deadline, (_command, kwargs)
            assert kwargs.get("population") is True, (_command, kwargs)
        if sparse:
            assert len(post_population_probes["head"]) == 1
            assert post_population_probes["head"][0].get("timeout") == 3.0
            assert post_population_probes["head"][0].get("deadline") is None
            assert len(post_population_probes["status"]) == 1
            assert post_population_probes["status"][0].get("timeout") == 60.0
            assert post_population_probes["status"][0].get("deadline") is None
            assert len(git_nul_probe_kwargs) == 1
            assert git_nul_probe_kwargs[0].get("timeout") == 3.0
            assert git_nul_probe_kwargs[0].get("deadline") is None
    finally:
        finish_seat_holder(lease)


def _plain_sparse_reference(
    repo: Path, path: Path, *, branch: str, base: str, pattern: Path
) -> None:
    git(repo, "worktree", "add", "--no-checkout", "-b", branch, str(path), base)
    git(path, "config", "--worktree", "core.sparseCheckout", "true")
    sparse = subprocess.run(
        ["git", "sparse-checkout", "set", "--no-cone", "--stdin"],
        cwd=path,
        input=pattern.read_text(encoding="utf-8"),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert sparse.returncode == 0, sparse.stderr
    git(
        path,
        "-c",
        "submodule.recurse=false",
        "checkout",
        "--no-overwrite-ignore",
        "-f",
        branch,
    )


def test_cow_seat_changed_base_keeps_dirty_checkout_when_template_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore local payload")
    initial_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-before", base=initial_base
    )
    seat = first.path
    (seat / "included.txt").write_text("unharvested edit\n", encoding="utf-8")
    (seat / "included.txt").chmod(0o444)
    (seat / "kept.ignored").write_bytes(b"ignored bytes\x00\xff\n")
    notes = seat / ".goal-flight" / "seat" / "resume.txt"
    notes.parent.mkdir(parents=True, exist_ok=True)
    notes.write_bytes(b"reserved untracked note\n")
    (notes.parent / "resume-link").symlink_to("resume.txt")
    finish_seat_holder(first)

    (repo / "included.txt").write_text("target version\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance dirty seat target")
    base = git(repo, "rev-parse", "HEAD")
    shutil.rmtree(goalflight_seat_cow.templates_root(repo), ignore_errors=True)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True,
            "shared-repository-mode-unsupported",
            pattern.read_text(encoding="utf-8"),
        ),
    )
    monkeypatch.setattr(
        goalflight_seat_cow,
        "prepare_for_new_seat",
        lambda *_args, **_kwargs: "template-build-failed: injected",
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_create_seat_worktree",
        lambda *_args, **_kwargs: pytest.fail("failed CoW preparation must stop before remint"),
    )
    commands, _clones = record_cow_population(monkeypatch)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-after", base=base
        )
    )

    assert failure.reason == "cow_required"
    assert git(seat, "rev-parse", "HEAD") == initial_base
    assert (seat / "included.txt").read_bytes() == b"unharvested edit\n"
    assert (seat / "kept.ignored").read_bytes() == b"ignored bytes\x00\xff\n"
    assert notes.read_bytes() == b"reserved untracked note\n"
    assert (notes.parent / "resume-link").is_symlink()
    assert os.readlink(notes.parent / "resume-link") == "resume.txt"
    report = goalflight_seat_cow.read_seat_cow_report(seat)
    assert report is not None and report["population"] == "cow"
    assert git(repo, "for-each-ref", "--format=%(refname)", "refs/heads/goalflight/quarantine/") == ""
    assert_no_full_checkout(commands)


def test_clean_legacy_plain_seat_remints_as_cow_when_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "legacy-plain-before", base=base
    )
    seat = first.path
    assert goalflight_seat_cow.read_seat_cow_report(seat) is None
    finish_seat_holder(first)
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    pin_calls: list[Path] = []
    real_pin = goalflight_worktree_pool.pin_worktree_head_before_remove

    def record_pin(project_root: Path, worktree_path: Path, **kwargs):
        pin_calls.append(Path(worktree_path))
        return real_pin(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "pin_worktree_head_before_remove", record_pin
    )
    commands, clones = record_cow_population(monkeypatch)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "legacy-plain-after", base=base
    )
    try:
        assert reused.path == seat
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "remint-on-reuse"
        assert pin_calls == [seat]
        assert any(destination == seat for _source, destination, _kind in clones)
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(reused)


def test_changed_base_cow_seat_remint_uses_clone_and_two_tree_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    (repo / "padding.bin").write_bytes(b"p" * 1_048_576)
    git(repo, "add", "padding.bin")
    git(repo, "commit", "-m", "add unchanged CoW remint payload")
    base_a = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-base-change-before", base=base_a
    )
    seat = first.path
    first_report = goalflight_seat_cow.read_seat_cow_report(seat)
    assert first_report is not None and first_report["population"] == "cow"
    (seat / "included.txt").write_text("dirty tracked delta\n", encoding="utf-8")
    git(seat, "add", "included.txt")
    exclude = goalflight_worktree_pool._git_dir(seat) / "info" / "exclude"
    with exclude.open("a", encoding="utf-8") as stream:
        stream.write("/archive.ignored\n")
    (seat / "archive.ignored").write_bytes(b"untracked archive payload\n")
    (seat / "untracked.txt").write_bytes(b"untracked file payload\n")
    finish_seat_holder(first)

    (repo / "included.txt").write_text("target base bytes\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance CoW seat base")
    base_b = git(repo, "rev-parse", "HEAD")

    commands, clones = record_cow_population(monkeypatch)
    retired: list[Path] = []
    retire = goalflight_worktree_pool._retire_seat_worktree

    def record_retire(project_root: Path, worktree_path: Path, **kwargs):
        retired.append(Path(worktree_path))
        return retire(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_retire_seat_worktree", record_retire
    )
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cow-base-change-after", base=base_b
    )
    try:
        assert reused.path == seat
        assert retired == [seat]
        assert git(seat, "rev-parse", "HEAD") == base_b
        assert_clean_seat(seat, base_b)
        assert not (seat / "untracked.txt").exists()
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "remint-on-reuse"

        template_file = goalflight_seat_cow.generation_payload(
            repo, report["profile_digest"], report["generation"]
        ) / "included.txt"
        template_padding = template_file.with_name("padding.bin")
        template_clone_id = goalflight_seat_cow._clone_id(template_file)
        padding_clone_id = goalflight_seat_cow._clone_id(template_padding)
        seat_clone_id = goalflight_seat_cow._clone_id(seat / "included.txt")
        seat_padding_clone_id = goalflight_seat_cow._clone_id(seat / "padding.bin")
        assert template_clone_id is not None and seat_clone_id is not None
        assert padding_clone_id is not None and seat_padding_clone_id is not None
        assert report["template_commit"] == base_a
        assert seat_clone_id != template_clone_id
        assert seat_padding_clone_id == padding_clone_id
        assert any(destination == seat for _source, destination, _kind in clones)
        assert any(
            "read-tree" in args and "-m" in args and "-u" in args
            and base_a in args and base_b in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)
        archives = list(
            goalflight_worktree_pool._remint_archive_slot_root(repo, seat).iterdir()
        )
        assert len(archives) == 1
        assert b"dirty tracked delta" in (archives[0] / "tracked.patch").read_bytes()
        manifest = json.loads((archives[0] / "manifest.json").read_text())
        assert manifest["files"] == []
        stash = _seat_payload_stash(seat, "cow-base-change-before")
        assert (stash / "payload" / "untracked.txt").read_bytes() == (
            b"untracked file payload\n"
        )
    finally:
        finish_seat_holder(reused)


def test_required_cow_remints_far_base_from_current(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "far-base-before", base=base_a
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_bytes(b"far-base\n" * 16_384)
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance far CoW base")
    base_b = git(repo, "rev-parse", "HEAD")
    diff = goalflight_seat_cow._tree_diff_bytes(
        repo, base_a, base_b, pattern.read_text(encoding="utf-8")
    )
    assert not goalflight_seat_cow._diff_within_refresh_fraction(
        diff, goalflight_seat_cow._template_refresh_fraction(repo)
    )

    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    reminted = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "far-base-after", base=base_b
    )
    try:
        assert reminted.path == seat
        assert_clean_seat(seat, base_b)
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "remint-on-reuse"
        assert report["template_commit"] == base_a
    finally:
        finish_seat_holder(reminted)


def test_concurrent_far_base_launches_share_origin_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_origin_default_head(repo, base_a)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    assert goalflight_seat_cow.refresh_templates_to_head(repo) == base_a

    profile = goalflight_seat_cow.profile_dir(
        repo, goalflight_seat_cow.profile_digest(pattern.read_text(encoding="utf-8"))
    )
    current_before = (profile / "current").read_text(encoding="utf-8").strip()
    generations_before = {
        child.name
        for child in (profile / "gens").iterdir()
        if child.is_dir()
    }
    assert generations_before == {current_before}

    git(repo, "switch", "-c", "unlanded-lane")
    (repo / "included.txt").write_bytes(b"base b\n" * 16_384)
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance first far base")
    base_b = git(repo, "rev-parse", "HEAD")
    (repo / "included.txt").write_bytes(b"base c\n" * 16_384)
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance second far base")
    base_c = git(repo, "rev-parse", "HEAD")
    for base in (base_b, base_c):
        diff = goalflight_seat_cow._tree_diff_bytes(
            repo, base_a, base, pattern.read_text(encoding="utf-8")
        )
        assert not goalflight_seat_cow._diff_within_refresh_fraction(
            diff, goalflight_seat_cow._template_refresh_fraction(repo)
        )

    config_payload = json.loads(config.read_text(encoding="utf-8"))
    config_payload["worktrees_per_repo"] = 2
    config.write_text(json.dumps(config_payload), encoding="utf-8")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    commands, clones = record_cow_population(monkeypatch)
    barrier = threading.Barrier(2)
    leases: dict[str, goalflight_worktree_pool.WorktreeSeatLease] = {}
    errors: list[BaseException] = []

    def launch(dispatch_id: str, base: str) -> None:
        try:
            barrier.wait(timeout=30)
            leases[dispatch_id] = goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )
        except BaseException as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=launch, args=("far-launch-b", base_b)),
        threading.Thread(target=launch, args=("far-launch-c", base_c)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=120)
    try:
        assert all(not thread.is_alive() for thread in threads)
        assert not errors, errors
        assert set(leases) == {"far-launch-b", "far-launch-c"}
        for dispatch_id, base in (("far-launch-b", base_b), ("far-launch-c", base_c)):
            lease = leases[dispatch_id]
            assert_clean_seat(lease.path, base)
            report = goalflight_seat_cow.read_seat_cow_report(lease.path)
            assert report is not None
            assert report["population"] == "cow"
            assert report["template_commit"] == base_a
        current_after = (profile / "current").read_text(encoding="utf-8").strip()
        assert current_after == current_before
        assert {p.name for p in (profile / "gens").iterdir()} == generations_before
    finally:
        for lease in leases.values():
            finish_seat_holder(lease)


def test_head_base_launch_reuses_explicit_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_origin_default_head(repo, base_a)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    assert goalflight_seat_cow.refresh_templates_to_head(repo) == base_a
    profile = goalflight_seat_cow.profile_dir(
        repo, goalflight_seat_cow.profile_digest(pattern.read_text(encoding="utf-8"))
    )
    current_before = (profile / "current").read_text(encoding="utf-8").strip()

    (repo / "included.txt").write_bytes(b"head base\n" * 16_384)
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance default template head")
    head = git(repo, "rev-parse", "HEAD")
    set_origin_default_head(repo, head)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    assert goalflight_seat_cow.refresh_templates_to_head(repo) == head
    refreshed = (profile / "current").read_text().strip()

    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "head-after-refresh", base=head
    )
    try:
        assert_clean_seat(lease.path, head)
        report = goalflight_seat_cow.read_seat_cow_report(lease.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["template_commit"] == head
        current_after = (profile / "current").read_text(encoding="utf-8").strip()
        assert current_after != current_before
        assert current_after == refreshed
        assert goalflight_seat_cow._read_meta(profile, current_after)["commit"] == head
    finally:
        finish_seat_holder(lease)


def test_read_only_far_base_uses_template_move_without_refreshing_template(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_origin_default_head(repo, base_a)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    assert goalflight_seat_cow.refresh_templates_to_head(repo) == base_a
    profile = goalflight_seat_cow.profile_dir(
        repo, goalflight_seat_cow.profile_digest(pattern.read_text(encoding="utf-8"))
    )
    current_before = (profile / "current").read_text(encoding="utf-8").strip()
    generations_before = {
        child.name
        for child in (profile / "gens").iterdir()
        if child.is_dir()
    }

    (repo / "included.txt").write_bytes(b"read-only far base\n" * 16_384)
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance read-only far base")
    far_base = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)

    path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=far_base, reap=False
    )
    report = goalflight_seat_cow.read_seat_cow_report(path)
    assert selected == far_base
    assert goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=far_base, reap=False
    ) == (path, far_base)
    assert report is not None
    assert report["population"] == "cow"
    assert report["template_commit"] == base_a
    assert report["base_commit"] == far_base
    assert git(path, "rev-parse", "HEAD^{commit}") == far_base
    assert git(path, "status", "--porcelain") == ""
    assert (path / "included.txt").read_text(encoding="utf-8") == (
        "read-only far base\n" * 16_384
    )
    assert (profile / "current").read_text(encoding="utf-8").strip() == current_before
    assert {
        child.name
        for child in (profile / "gens").iterdir()
        if child.is_dir()
    } == generations_before


def test_remint_cow_flag_absent_keeps_existing_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "flag-absent-before", base=base
    )
    seat = first.path
    finish_seat_holder(first)

    retired: list[Path] = []
    retire = goalflight_worktree_pool._retire_seat_worktree

    def record_retire(project_root: Path, worktree_path: Path, **kwargs):
        retired.append(Path(worktree_path))
        return retire(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_retire_seat_worktree", record_retire)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "flag-absent-after", base=base
    )
    try:
        assert reused.path == seat
        assert retired == []
        assert_clean_seat(seat, base)
    finally:
        finish_seat_holder(reused)


def test_every_plain_checkout_site_is_guarded_with_designed_red() -> None:
    modules = (
        ROOT / "scripts" / "goalflight_worktree_pool.py",
        ROOT / "scripts" / "goalflight_seat_cow.py",
    )
    sites = []
    for module in modules:
        source = module.read_text(encoding="utf-8")
        found, violations = _plain_write_audit(source, module.name)
        assert not violations, (
            f"unguarded plain-writing sites in {module.name}: {violations}"
        )
        sites.extend((module, source, site) for site, _node, _parents in found)

    pool_module, pool_source, _ = next(
        item
        for item in sites
        if item[0].name == "goalflight_worktree_pool.py"
        and item[2][1] == "_rematerialize_seat_checkout"
        and item[2][2] == "read-tree --reset -u"
    )
    original_guard = (
        '                _plain_checkout_forbidden(\n'
        '                    worktree_path, "read-tree --reset -u"\n'
        '                )\n'
    )
    assert original_guard in pool_source
    designed_red = pool_source.replace(original_guard, "                pass\n", 1)
    _red_sites, red_violations = _plain_write_audit(
        designed_red, pool_module.name
    )
    assert any(
        scope in {"_rematerialize_seat_checkout", "full_rewrite"}
        and kind == "read-tree --reset -u"
        for _line, scope, kind in red_violations
    ), "removing a read-tree guard must make the AST audit fail"


def test_rematerialize_restores_stale_bytes_without_rewriting_matches(
    tmp_path: Path,
) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    unchanged = repo / "unchanged.txt"
    unchanged.write_bytes(b"preserved\n")
    crlf_without_newline = repo / "crlf.txt"
    crlf_without_newline.write_bytes(b"no newline")
    (repo / ".gitattributes").write_text(
        "crlf.txt text eol=crlf\n", encoding="utf-8"
    )
    git(repo, "add", "unchanged.txt", "crlf.txt", ".gitattributes")
    git(repo, "commit", "-m", "add unchanged files")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), "HEAD")

    changed = seat / "tracked.txt"
    changed.write_bytes(b"evil\n")
    unchanged_before = (seat / "unchanged.txt").stat()
    birthtime_before = getattr(unchanged_before, "st_birthtime", None)
    crlf_before = (seat / "crlf.txt").stat()
    crlf_birthtime_before = getattr(crlf_before, "st_birthtime", None)
    previous_head = git(seat, "rev-parse", "HEAD")

    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=previous_head
    )

    assert changed.read_bytes() == b"base\n"
    assert git(seat, "diff-files", "--quiet") == ""
    unchanged_after = (seat / "unchanged.txt").stat()
    assert unchanged_after.st_ino == unchanged_before.st_ino
    if birthtime_before is not None:
        assert getattr(unchanged_after, "st_birthtime", None) == birthtime_before
    crlf_after = (seat / "crlf.txt").stat()
    assert crlf_after.st_ino == crlf_before.st_ino
    assert (seat / "crlf.txt").read_bytes() == b"no newline"
    if crlf_birthtime_before is not None:
        assert getattr(crlf_after, "st_birthtime", None) == crlf_birthtime_before


@pytest.mark.parametrize("conversion_side", ["old", "new"])
def test_rematerialize_attribute_change_gets_fresh_checkout_bytes(
    tmp_path: Path,
    conversion_side: str,
) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    tracked = repo / "tracked.txt"
    tracked.write_bytes(b"$Id$\n")
    git(repo, "add", "tracked.txt")
    git(repo, "commit", "-m", "add ident fixture")

    if conversion_side == "old":
        (repo / ".gitattributes").write_text(
            "tracked.txt ident\n", encoding="utf-8"
        )
        git(repo, "add", ".gitattributes")
        git(repo, "commit", "-m", "enable ident conversion")
        old_base = git(repo, "rev-parse", "HEAD")
        git(repo, "rm", ".gitattributes")
        git(repo, "commit", "-m", "disable ident conversion")
    else:
        old_base = git(repo, "rev-parse", "HEAD")
        (repo / ".gitattributes").write_text(
            "tracked.txt ident\n", encoding="utf-8"
        )
        git(repo, "add", ".gitattributes")
        git(repo, "commit", "-m", "enable ident conversion")
    target = git(repo, "rev-parse", "HEAD")
    assert git(repo, "rev-parse", f"{old_base}:tracked.txt") == git(
        repo, "rev-parse", f"{target}:tracked.txt"
    )

    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), old_base)
    old_checkout_bytes = (seat / "tracked.txt").read_bytes()
    git(seat, "checkout", "--detach", target)
    stale_bytes = old_checkout_bytes if conversion_side == "old" else b"$Id$\n"
    (seat / "tracked.txt").write_bytes(stale_bytes)
    stale_inode = (seat / "tracked.txt").stat().st_ino

    rendered = subprocess.run(
        [
            "git", "cat-file", "--filters", "--path=tracked.txt",
            f"{target}:tracked.txt",
        ],
        cwd=seat,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert rendered.returncode == 0, rendered.stderr.decode(errors="replace")
    assert rendered.stdout != stale_bytes

    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=old_base
    )

    assert (seat / "tracked.txt").read_bytes() == rendered.stdout
    assert (seat / "tracked.txt").stat().st_ino != stale_inode


def test_rematerialize_preserves_racy_index_mtime(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    git(repo, "config", "index.version", "2")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), "HEAD")

    tracked = seat / "tracked.txt"
    tracked.write_bytes(b"evil\n")
    timestamp_ns = (time.time_ns() // 1_000_000_000 - 2) * 1_000_000_000
    os.utime(tracked, ns=(timestamp_ns, timestamp_ns))
    tracked_stat = tracked.stat()
    index_path = Path(git(seat, "rev-parse", "--git-path", "index"))
    if not index_path.is_absolute():
        index_path = seat / index_path

    index = bytearray(index_path.read_bytes())
    version, entry_count = struct.unpack_from(">II", index, 4)
    assert version == 2
    assert entry_count == 1
    entry_start = 12
    name_end = index.index(0, entry_start + 62)
    assert bytes(index[entry_start + 62 : name_end]) == b"tracked.txt"
    stat_fields = (
        tracked_stat.st_ctime_ns // 1_000_000_000,
        tracked_stat.st_ctime_ns % 1_000_000_000,
        tracked_stat.st_mtime_ns // 1_000_000_000,
        tracked_stat.st_mtime_ns % 1_000_000_000,
        tracked_stat.st_dev,
        tracked_stat.st_ino,
        tracked_stat.st_mode,
        tracked_stat.st_uid,
        tracked_stat.st_gid,
        tracked_stat.st_size,
    )
    struct.pack_into(
        ">10I", index, entry_start,
        *(value & 0xFFFFFFFF for value in stat_fields),
    )
    index[-20:] = hashlib.sha1(index[:-20]).digest()
    index_path.write_bytes(index)
    os.utime(
        index_path,
        ns=(tracked_stat.st_mtime_ns, tracked_stat.st_mtime_ns),
    )
    assert index_path.stat().st_mtime_ns == tracked_stat.st_mtime_ns

    original_index_check = subprocess.run(
        ["git", "diff-files", "--quiet"],
        cwd=seat,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert original_index_check.returncode == 1

    bumped_index = tmp_path / "bumped-index"
    shutil.copyfile(index_path, bumped_index)
    bumped_timestamp_ns = tracked_stat.st_mtime_ns + 1_000_000_000
    os.utime(
        bumped_index,
        ns=(bumped_timestamp_ns, bumped_timestamp_ns),
    )
    bumped_env = os.environ.copy()
    bumped_env["GIT_INDEX_FILE"] = str(bumped_index)
    refresh = subprocess.run(
        ["git", "update-index", "-q", "--refresh"],
        cwd=seat,
        env=bumped_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert refresh.returncode in (0, 1), refresh.stderr.decode(errors="replace")
    reset = subprocess.run(
        ["git", "read-tree", "--reset", "-u", "HEAD"],
        cwd=seat,
        env=bumped_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert reset.returncode == 0, reset.stderr.decode(errors="replace")
    assert tracked.read_bytes() == b"evil\n"

    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=git(seat, "rev-parse", "HEAD")
    )

    assert tracked.read_bytes() == b"base\n"


def test_rematerialize_sparse_seat_uses_full_rewrite(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    (repo / "included.txt").write_text("included\n", encoding="utf-8")
    (repo / "excluded.txt").write_text("excluded\n", encoding="utf-8")
    git(repo, "add", "included.txt", "excluded.txt")
    git(repo, "commit", "-m", "add sparse files")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), "HEAD")
    git(seat, "sparse-checkout", "init", "--no-cone")
    git(seat, "sparse-checkout", "set", "--no-cone", "included.txt")
    included = seat / "included.txt"
    assert included.is_file()
    assert not (seat / "excluded.txt").exists()
    inode_before = included.stat().st_ino

    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=git(seat, "rev-parse", "HEAD")
    )

    assert included.is_file()
    assert included.stat().st_ino != inode_before
    assert not (seat / "excluded.txt").exists()


@pytest.mark.parametrize("expire_deadline", [False, True])
def test_rematerialize_default_error_falls_back_to_full_rewrite(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    expire_deadline: bool,
) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    (repo / "other.txt").write_text("other\n", encoding="utf-8")
    git(repo, "add", "other.txt")
    git(repo, "commit", "-m", "add other file")
    target = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    reference = tmp_path / "reference"
    git(repo, "worktree", "add", "--detach", str(seat), target)
    git(repo, "worktree", "add", "--detach", str(reference), target)
    (seat / "tracked.txt").write_text("stale\n", encoding="utf-8")
    untouched_inode = (seat / "other.txt").stat().st_ino

    real_git = goalflight_worktree_pool._git
    real_monotonic = time.monotonic
    original_deadline = (
        real_monotonic() + goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S
    )
    expired = False
    if expire_deadline:
        def monotonic_with_expiry() -> float:
            return real_monotonic() + (
                goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S + 1
                if expired else 0
            )

        monkeypatch.setattr(
            goalflight_worktree_pool.time, "monotonic", monotonic_with_expiry
        )
    default_error_injected = False
    full_rewrite_calls = 0

    def fail_after_default_write(cwd: Path, *args: str, **kwargs):
        nonlocal default_error_injected, full_rewrite_calls, expired
        env = kwargs.get("env") or {}
        index_name = Path(env.get("GIT_INDEX_FILE", "")).name
        is_read_tree = "read-tree" in args and "--reset" in args and "-u" in args
        if is_read_tree and index_name == "fresh-index":
            full_rewrite_calls += 1
            if expire_deadline:
                assert goalflight_worktree_pool.time.monotonic() > original_deadline
                assert kwargs["deadline"] > original_deadline
        result = real_git(cwd, *args, **kwargs)
        if is_read_tree and index_name == "existing-index" and not default_error_injected:
            default_error_injected = True
            if expire_deadline:
                expired = True
            raise goalflight_worktree_pool.WorktreeSeatError(
                "injected failure after default checkout writes"
            )
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_after_default_write)
    deadline_kwargs = (
        {
            "timeout": goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S,
            "deadline": original_deadline,
        }
        if expire_deadline else {}
    )
    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=target, **deadline_kwargs
    )

    assert default_error_injected
    assert full_rewrite_calls == 1
    assert (seat / "other.txt").stat().st_ino != untouched_inode
    for name in ("tracked.txt", "other.txt"):
        assert (seat / name).read_bytes() == (reference / name).read_bytes()


def test_rematerialize_default_path_preserves_3000_file_inodes(
    tmp_path: Path,
) -> None:
    repo = make_repo(tmp_path)
    configure_rematerialize_default_path(repo)
    payload = repo / "payload"
    payload.mkdir()
    for number in range(3000):
        (payload / f"file-{number:04d}.bin").write_bytes(b"payload\n")
    git(repo, "add", "payload")
    git(repo, "commit", "-m", "add fixture payload")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), "HEAD")
    payload = seat / "payload"
    before = {path.name: path.stat().st_ino for path in payload.iterdir()}

    goalflight_worktree_pool._rematerialize_seat_checkout(
        seat, previous_head=git(seat, "rev-parse", "HEAD")
    )

    assert {path.name: path.stat().st_ino for path in payload.iterdir()} == before


@pytest.mark.parametrize("cow_setting", [False, "invalid"])
def test_remint_cow_flag_creates_fresh_clone_and_reports_latency(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cow_setting: object,
    capsys,
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): cow_setting}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "flag-remint-before", base=base
    )
    seat = first.path
    cache = add_ignored_seat_cache(seat)
    finish_seat_holder(first)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _publish_test_template(repo)

    cpu_started = time.process_time()
    wall_started = time.perf_counter()
    reminted = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "flag-remint-after", base=base
    )
    cpu_seconds = time.process_time() - cpu_started
    wall_seconds = time.perf_counter() - wall_started
    try:
        assert reminted.path == seat
        assert cache.read_text(encoding="utf-8") == "old seat cache\n"
        assert_clean_seat(seat, base)
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "remint-on-reuse"
        assert report["template_commit"] == base
        template_file = goalflight_seat_cow.generation_payload(
            repo, report["profile_digest"], report["generation"]
        ) / "included.txt"
        assert goalflight_seat_cow._clone_id(seat / "included.txt") == (
            goalflight_seat_cow._clone_id(template_file)
        )
        with capsys.disabled():
            print(
                f"REMINT-COW-LATENCY cpu_s={cpu_seconds:.6f} "
                f"wall_s={wall_seconds:.6f}",
                flush=True,
            )
        payload = json.loads(config.read_text(encoding="utf-8"))
        payload["worktrees_per_repo"] = 2
        config.write_text(json.dumps(payload), encoding="utf-8")
        fresh = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "flag-new-seat", base=base
        )
        try:
            assert fresh.path != seat
            fresh_report = goalflight_seat_cow.read_seat_cow_report(fresh.path)
            assert fresh_report is not None
            assert fresh_report["population"] == "cow"
            assert fresh_report["template_commit"] == base
        finally:
            finish_seat_holder(fresh)
    finally:
        finish_seat_holder(reminted)


@pytest.mark.parametrize("cow_setting", [False, "invalid"])
def test_read_only_flag_forces_cow_when_setting_is_disabled_or_invalid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cow_setting: object,
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): cow_setting}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _publish_test_template(repo)

    path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    report = goalflight_seat_cow.read_seat_cow_report(path)
    assert selected == base
    assert report is not None
    assert report["population"] == "cow"
    assert report["template_commit"] == base
    assert goalflight_seat_cow._clone_id(path / "included.txt") == (
        goalflight_seat_cow._clone_id(
            goalflight_seat_cow.generation_payload(
                repo, report["profile_digest"], report["generation"]
            ) / "included.txt"
        )
    )


def test_read_only_flag_retires_existing_plain_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)

    path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    plain_report = goalflight_seat_cow.read_seat_cow_report(path)
    assert selected == base
    assert plain_report is not None
    assert plain_report["population"] == "plain"
    record_read_only_holder(
        "read-only-remint-ledger-seed", repo / "other-checkout", state="complete"
    )

    quarantined: list[Path] = []
    quarantine = goalflight_worktree_pool._quarantine_partial_read_only_worktree

    def record_quarantine(
        project_root: Path, root: Path, worktree_path: Path, **kwargs
    ):
        quarantined.append(Path(worktree_path))
        return quarantine(project_root, root, worktree_path, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_repair_cwd_snapshot",
        lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_quarantine_partial_read_only_worktree",
        record_quarantine,
    )
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _publish_test_template(repo)

    reminted, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    report = goalflight_seat_cow.read_seat_cow_report(reminted)
    assert reminted == path
    assert selected == base
    assert quarantined == [path]
    assert report is not None
    assert report["population"] == "cow"
    assert report["template_commit"] == base


def test_occupied_read_only_profile_conflict_is_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    configure_pool_test_environment(monkeypatch, tmp_path, write_pool_config(tmp_path, repo))
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    monkeypatch.setattr(goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **kw: [])
    previous = os.umask(0o022)
    try:
        _publish_test_template(repo)
        path, _ = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)
        record_read_only_holder("first-reader", path)
        report = goalflight_seat_cow.read_seat_cow_report(path)
        os.umask(0o077)
        _publish_test_template(repo)
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable, match="occupied") as caught:
            goalflight_worktree_pool.bind_read_only_worktree(repo, "second-reader", base=base, reap=False)
        assert caught.value.reason == "cow_required"
        assert goalflight_seat_cow.read_seat_cow_report(path) == report
    finally:
        os.umask(previous)


def test_flagged_missing_template_refuses_until_explicit_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _enable_seat_cow(config, repo)
    seat = repo / "worktrees" / "s-1"
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
        goalflight_worktree_pool.acquire_worktree_seat(repo, "template-miss", base=base)
    assert caught.value.reason == "cow_required"
    assert not seat.exists()
    assert not goalflight_seat_cow.templates_root(repo).exists()
    goalflight_seat_cow.refresh_templates_to_head(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "template-retry-first", base=base
    )
    try:
        assert first.path == seat
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["template_commit"] == base
    finally:
        finish_seat_holder(first)


def test_read_only_cross_base_clone_failure_is_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _publish_test_template(repo)
    base = git(repo, "rev-parse", "HEAD")
    goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)
    git(repo, "commit", "--allow-empty", "-m", "advance base")
    target = git(repo, "rev-parse", "HEAD")

    def fail_clone(src, dst, **kwargs):
        assert dst.name != "payload"
        raise OSError("seat clone failed")

    monkeypatch.setattr(goalflight_seat_cow, "clone_tree_payload", fail_clone)
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable, match="seat clone failed") as caught:
        goalflight_worktree_pool.bind_read_only_worktree(repo, "seed-failure", base=target, reap=False)
    assert goalflight_dispatch._is_cow_preparation_refusal(caught.value)


def test_read_only_flagged_clone_failure_removes_partial_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base, _pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    _publish_test_template(repo)

    def fail_clone(*_args, **_kwargs):
        raise goalflight_seat_cow.CowFallback("injected read-only clone failure")

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", fail_clone)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="CoW-only population failed",
    ) as failure:
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )
    assert failure.value.reason == "cow_required"
    assert not path.exists()
    assert path.resolve() not in {
        registered.resolve()
        for registered in goalflight_worktree_pool._registered_worktree_paths(repo)
    }


def test_remint_cow_flag_applies_small_delta_to_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload[goalflight_seat_cow.TEMPLATE_REFRESH_FRACTION_CONFIG] = {str(repo): 1.0}
    config.write_text(json.dumps(payload), encoding="utf-8")
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "exact-base-before", base=base_a
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("keep we\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "small base change")
    base_b = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    monkeypatch.setattr(
        goalflight_seat_cow,
        "_recent_template_build_failure",
        lambda *_args, **_kwargs: pytest.fail("flagged refresh must bypass cached failure"),
    )
    reminted = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "exact-base-after", base=base_b
    )
    try:
        assert reminted.path == seat
        assert_clean_seat(seat, base_b)
        assert (seat / "included.txt").read_text(encoding="utf-8") == "keep we\n"
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["operation"] == "remint-on-reuse"
        assert report["population"] == "cow"
        assert report["template_commit"] == base_a
    finally:
        finish_seat_holder(reminted)


@pytest.mark.parametrize("changed_base", [False, True])
def test_remint_cow_flag_ignores_template_cache_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changed_base: bool
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cache-template-before", base=base_a
    )
    seat = first.path
    first_report = goalflight_seat_cow.read_seat_cow_report(seat)
    assert first_report is not None
    finish_seat_holder(first)

    base = base_a
    if changed_base:
        template = goalflight_seat_cow.generation_payload(
            repo, first_report["profile_digest"], first_report["generation"]
        )
        for cache in ("__pycache__/x.pyc", ".pytest_cache/cache.bin"):
            artifact = template / cache
            artifact.parent.mkdir()
            artifact.write_bytes(b"cache")
        (repo / "included.txt").write_text("changed base\n", encoding="utf-8")
        git(repo, "add", "included.txt")
        git(repo, "commit", "-m", "change sparse base")
        base = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)

    reminted = goalflight_worktree_pool.acquire_worktree_seat(
        repo, f"cache-template-after-{changed_base}", base=base
    )
    try:
        assert reminted.path == seat
        assert git(seat, "rev-parse", "HEAD") == base
        status = git(
            seat, "status", "--porcelain", "--ignored", "--untracked-files=all"
        )
        assert status == ""
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["template_commit"] == base_a
        assert report["operation"] == "remint-on-reuse"
        assert report["generation"] == first_report["generation"]
        template_file = goalflight_seat_cow.generation_payload(
            repo, report["profile_digest"], report["generation"]
        ) / "tracked.txt"
        assert goalflight_seat_cow._clone_id(seat / "tracked.txt") == (
            goalflight_seat_cow._clone_id(template_file)
        )
    finally:
        finish_seat_holder(reminted)


def _prepare_flagged_template_for_seed_test(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, str, str, Path, Path]:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    pattern_text = pattern.read_text(encoding="utf-8")
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern=pattern_text, force_refresh=True,
    ) is None
    digest = goalflight_seat_cow.profile_digest(pattern_text)
    profile = goalflight_seat_cow.profile_dir(repo, digest)
    generation = (profile / "current").read_text(encoding="utf-8").strip()
    payload = goalflight_seat_cow.generation_payload(
        repo, digest, generation,
    )
    return repo, base, pattern_text, profile, payload


def _advance_sparse_base(repo: Path) -> str:
    (repo / "included.txt").write_text("advanced base\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance sparse template base")
    return git(repo, "rev-parse", "HEAD")


def test_flagged_build_reuses_exact_generation_after_lock(tmp_path: Path, monkeypatch) -> None:
    repo, base, pattern, profile, payload = _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern=pattern, force_refresh=True
    ) is None
    assert (profile / "current").read_text().strip() == payload.parent.name


def test_cross_device_seat_refuses_twice_without_rebuilding(tmp_path: Path, monkeypatch) -> None:
    from goalflight_dispatch import _is_cow_preparation_refusal

    cow = goalflight_seat_cow
    repo, base, pattern, profile, payload = _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    original_stat = Path.stat
    seat_parent = repo.resolve() / "worktrees"
    device = payload.stat().st_dev

    def other_volume(path, *args, **kwargs):
        result = original_stat(path, *args, **kwargs)
        if path == seat_parent:
            fields = list(result)
            fields[stat.ST_DEV] = device + 1
            return os.stat_result(fields)
        return result

    monkeypatch.setattr(Path, "stat", other_volume)
    for attempt in range(2):
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError, match="different volumes") as caught:
            goalflight_worktree_pool.acquire_worktree_seat(repo, f"cross-volume-{attempt}", base=base)
        assert _is_cow_preparation_refusal(caught.value)
        generation = cow.open_usable_generation(repo, base_commit=base, pattern=pattern)
        assert generation is not None
        try:
            assert generation.payload == payload
        finally:
            generation.release()


def test_failed_clone_marker_retires_generation(tmp_path: Path, monkeypatch) -> None:
    cow = goalflight_seat_cow
    repo, base, pattern, profile, payload = _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    original_touch = Path.touch

    def fail_marker(path, *args, **kwargs):
        if path.name == "clone-failed":
            raise PermissionError("cannot mark generation")
        return original_touch(path, *args, **kwargs)

    def fail_clone(src, dst, **kwargs):
        raise PermissionError(errno.EACCES, "cannot read source", str(src))

    with monkeypatch.context() as patch:
        patch.setattr(Path, "touch", fail_marker)
        patch.setattr(cow, "clone_tree_payload", fail_clone)
        with pytest.raises(cow.CowFallback, match="clonefile-failed"):
            cow._clone_generation(payload, tmp_path / "destination")
    assert cow.open_usable_generation(repo, base_commit=base, pattern=pattern) is None
    assert cow.prepare_for_new_seat(repo, base_commit=base, pattern=pattern) is None
    assert (profile / "current").read_text().strip() != payload.parent.name


def test_flagged_refresh_seeds_next_generation_from_current(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _base_a, pattern, profile, first_payload = (
        _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    )
    first_generation = (profile / "current").read_text(encoding="utf-8").strip()
    first_clone = goalflight_seat_cow._clone_id(first_payload / "tracked.txt")
    base_b = _advance_sparse_base(repo)

    seeded_from: list[Path] = []
    scratch_builds: list[str] = []
    checkout_index_calls: list[str] = []
    real_materialize = goalflight_seat_cow._materialize_sparse_payload
    real_git_ok = goalflight_seat_cow._git_ok

    def record_materialize(project_root, payload, private, commit, rules, **kwargs):
        source = kwargs.get("source_payload")
        if source is None:
            scratch_builds.append(commit)
        else:
            seeded_from.append(source)
        return real_materialize(
            project_root, payload, private, commit, rules, **kwargs
        )

    def record_git_ok(cwd, *args, **kwargs):
        if "checkout-index" in args and "--all" in args:
            checkout_index_calls.append(cwd.name)
        return real_git_ok(cwd, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "_materialize_sparse_payload", record_materialize
    )
    monkeypatch.setattr(goalflight_seat_cow, "_git_ok", record_git_ok)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base_b, pattern=pattern, force_refresh=True
    ) is None

    second_generation = (profile / "current").read_text(encoding="utf-8").strip()
    second_payload = goalflight_seat_cow.generation_payload(
        repo, goalflight_seat_cow.profile_digest(pattern), second_generation
    )
    assert second_generation != first_generation
    assert seeded_from == [first_payload]
    assert scratch_builds == []
    second_clone = goalflight_seat_cow._clone_id(second_payload / "tracked.txt")
    if first_clone is not None:
        assert second_clone == first_clone
    else:
        assert checkout_index_calls == []


def test_flagged_refresh_repairs_seeded_tracked_dirt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _base_a, pattern, profile, first_payload = (
        _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    )
    first_generation = (profile / "current").read_text(encoding="utf-8").strip()
    (first_payload / "tracked.txt").write_text("stale payload dirt\n", encoding="utf-8")
    base_b = _advance_sparse_base(repo)

    seeded_from: list[Path] = []
    checkout_index_calls: list[str] = []
    real_materialize = goalflight_seat_cow._materialize_sparse_payload
    real_git_ok = goalflight_seat_cow._git_ok

    def record_materialize(project_root, payload, private, commit, rules, **kwargs):
        source = kwargs.get("source_payload")
        if source is not None:
            seeded_from.append(source)
        return real_materialize(
            project_root, payload, private, commit, rules, **kwargs
        )

    def record_git_ok(cwd, *args, **kwargs):
        if "checkout-index" in args and "--all" in args:
            checkout_index_calls.append(cwd.name)
        return real_git_ok(cwd, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "_materialize_sparse_payload", record_materialize
    )
    monkeypatch.setattr(goalflight_seat_cow, "_git_ok", record_git_ok)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base_b, pattern=pattern, force_refresh=True
    ) is None

    second_generation = (profile / "current").read_text(encoding="utf-8").strip()
    second_payload = goalflight_seat_cow.generation_payload(
        repo, goalflight_seat_cow.profile_digest(pattern), second_generation
    )
    assert second_generation != first_generation
    assert seeded_from == [first_payload]
    assert checkout_index_calls == []
    assert (second_payload / "tracked.txt").read_text(encoding="utf-8") == (
        git(repo, "show", f"{base_b}:tracked.txt") + "\n"
    )
    meta = json.loads(
        (profile / "gens" / second_generation / "meta.json").read_text(
            encoding="utf-8"
        )
    )
    assert meta["seed_source"] == {
        "generation_id": first_generation,
        "commit": _base_a,
    }


def test_flagged_refresh_repairs_mode_dirt_with_filemode_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _base_a, pattern, profile, first_payload = (
        _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    )
    first_generation = (profile / "current").read_text(encoding="utf-8").strip()
    git(repo, "config", "core.filemode", "false")
    os.chmod(first_payload / "tracked.txt", 0o755)
    base_b = _advance_sparse_base(repo)

    checkout_index_calls: list[str] = []
    real_git_ok = goalflight_seat_cow._git_ok

    def record_git_ok(cwd, *args, **kwargs):
        if "checkout-index" in args and "--all" in args:
            checkout_index_calls.append(cwd.name)
        return real_git_ok(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "_git_ok", record_git_ok)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base_b, pattern=pattern, force_refresh=True
    ) is None

    second_generation = (profile / "current").read_text(encoding="utf-8").strip()
    second_payload = goalflight_seat_cow.generation_payload(
        repo, goalflight_seat_cow.profile_digest(pattern), second_generation
    )
    assert second_generation != first_generation
    assert checkout_index_calls == []
    assert stat.S_IMODE((second_payload / "tracked.txt").stat().st_mode) == 0o644
    meta = json.loads(
        (profile / "gens" / second_generation / "meta.json").read_text(
            encoding="utf-8"
        )
    )
    assert meta["seed_source"]["generation_id"] == first_generation


def test_flagged_refresh_drops_untracked_cache_while_seeding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _base_a, pattern, profile, first_payload = (
        _prepare_flagged_template_for_seed_test(tmp_path, monkeypatch)
    )
    first_generation = (profile / "current").read_text(encoding="utf-8").strip()
    cache = first_payload / "__pycache__" / "x.pyc"
    cache.parent.mkdir()
    cache.write_bytes(b"generated cache")
    base_b = _advance_sparse_base(repo)

    seeded_from: list[Path] = []
    checkout_index_calls: list[str] = []
    real_materialize = goalflight_seat_cow._materialize_sparse_payload
    real_git_ok = goalflight_seat_cow._git_ok

    def record_materialize(project_root, payload, private, commit, rules, **kwargs):
        source = kwargs.get("source_payload")
        if source is not None:
            seeded_from.append(source)
        return real_materialize(
            project_root, payload, private, commit, rules, **kwargs
        )

    def record_git_ok(cwd, *args, **kwargs):
        if "checkout-index" in args and "--all" in args:
            checkout_index_calls.append(cwd.name)
        return real_git_ok(cwd, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "_materialize_sparse_payload", record_materialize
    )
    monkeypatch.setattr(goalflight_seat_cow, "_git_ok", record_git_ok)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base_b, pattern=pattern, force_refresh=True
    ) is None

    generation = (profile / "current").read_text(encoding="utf-8").strip()
    payload = goalflight_seat_cow.generation_payload(
        repo, goalflight_seat_cow.profile_digest(pattern), generation
    )
    assert generation != first_generation
    assert seeded_from == [first_payload]
    assert checkout_index_calls == []
    assert not (payload / "__pycache__").exists()


def test_flagged_read_only_build_keeps_sized_budget_after_caller_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    real_publish = goalflight_seat_cow._publish_generation
    builder_budget_remaining: list[float] = []

    def slow_publish(*args, **kwargs):
        time.sleep(0.05)
        deadline = kwargs["deadline"]
        builder_budget_remaining.append(deadline - time.monotonic())
        return real_publish(*args, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "_publish_generation", slow_publish)
    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern="/*\n", deadline=time.monotonic() + 0.05,
    ) is None
    path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert selected == base
    assert builder_budget_remaining
    assert builder_budget_remaining[0] >= 590.0
    report = goalflight_seat_cow.read_seat_cow_report(path)
    assert report is not None
    assert report["population"] == "cow"
    assert report["template_commit"] == base


def test_flagged_unstarted_build_deadline_does_not_back_off_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    pattern = "/*\n"
    digest = goalflight_seat_cow.profile_digest(pattern)
    profile = goalflight_seat_cow.profile_dir(repo, digest)
    failure_path = goalflight_seat_cow._template_build_failure_path(profile, base)
    real_publish = goalflight_seat_cow._publish_generation
    calls = 0

    def expire_before_git_start(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError(
                "git rev-parse --git-common-dir not started: its shared deadline "
                "expired before the repository identity check; caller-supplied "
                "operation work exhausted the remaining budget"
            )
        return real_publish(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "_publish_generation", expire_before_git_start
    )
    reason = goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern=pattern, force_refresh=True
    )
    assert reason is not None and "not started" in reason
    assert not failure_path.exists()

    assert goalflight_seat_cow.prepare_for_new_seat(
        repo, base_commit=base, pattern=pattern, force_refresh=False
    ) is None
    assert calls == 2
    generation = (profile / "current").read_text(encoding="utf-8").strip()
    assert goalflight_seat_cow._read_meta(profile, generation)["commit"] == base


def test_flagged_template_lock_wait_gets_build_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    monkeypatch.setattr(
        goalflight_seat_cow,
        "templates_root",
        lambda *args, **kwargs: tmp_path / "templates",
    )
    received_budget: list[float] = []

    def blocked_lock(path, operation, *, create, deadline=None):
        assert path.name.endswith(".build")
        assert deadline is not None
        received_budget.append(deadline - time.monotonic())
        raise TimeoutError("template lock deadline expired")

    monkeypatch.setattr(goalflight_seat_cow, "_lock", blocked_lock)
    reason = goalflight_seat_cow.prepare_for_new_seat(
        repo,
        base_commit=base,
        pattern="/*\n",
        force_refresh=True,
        deadline=time.monotonic() + 0.05,
    )

    assert reason is not None and "template lock deadline expired" in reason
    assert received_budget
    assert received_budget[0] >= 599.0


def test_remint_cow_flag_applies_attribute_change_to_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.delenv("GIT_ATTR_SOURCE", raising=False)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "attribute-base-before", base=base_a
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / ".gitattributes").write_text(
        "included.txt text eol=crlf\n", encoding="utf-8"
    )
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-m", "change checkout attributes")
    base_b = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    reminted = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "attribute-base-after", base=base_b
    )
    try:
        assert reminted.path == seat
        assert_clean_seat(seat, base_b)
        assert (seat / "included.txt").read_bytes() == b"keep me\r\n"
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["template_commit"] == base_a
    finally:
        finish_seat_holder(reminted)


def test_remint_cow_missing_template_fails_loudly_and_preserves_checkout_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "clone-failure-before", base=base
    )
    seat = first.path
    with (repo / ".git" / "info" / "exclude").open("a", encoding="utf-8") as exclude:
        exclude.write("/payload.ignored\n")
    (seat / "payload.ignored").write_bytes(b"ignored payload\n")
    (seat / "included.txt").write_bytes(b"staged change\n")
    git(seat, "add", "included.txt")
    (seat / "untracked.txt").write_bytes(b"untracked change\n")
    occupancy_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
    finish_seat_holder(first)
    (repo / "new-base.txt").write_text("new base\n", encoding="utf-8")
    git(repo, "add", "new-base.txt")
    git(repo, "commit", "-m", "advance the replacement base")
    replacement_base = git(repo, "rev-parse", "HEAD")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text()),
    )
    monkeypatch.setattr(
        goalflight_seat_cow, "clonefile_support",
        lambda *_args, **_kwargs: (True, None, "test"),
    )
    monkeypatch.setattr(
        goalflight_seat_cow, "open_usable_generation", lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        goalflight_seat_cow,
        "prepare_for_new_seat",
        lambda *_args, **_kwargs: "template-build-failed: injected",
    )
    commands, _clones = record_cow_population(monkeypatch)
    with goalflight_worktree_pool.try_acquire_worktree_path_lock(
        seat, "clone-failure-after"
    ) as occupancy:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="retryable CoW remint failed",
        ) as caught:
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "clone-failure-after", base=replacement_base, branch=first.branch,
                _preclaimed_occupancy_lock=occupancy,
            )
        assert caught.value.reason == "cow_remint_failed"
        assert os.fstat(occupancy.fileno()).st_ino == occupancy_path.stat().st_ino
        assert git(seat, "rev-parse", "HEAD") == base
        assert (seat / "payload.ignored").read_bytes() == b"ignored payload\n"
        assert (seat / "included.txt").read_bytes() == b"staged change\n"
        assert (seat / "untracked.txt").read_bytes() == b"untracked change\n"
        assert git(seat, "branch", "--show-current") == first.branch
        assert not goalflight_worktree_pool._remint_stash_root(seat).exists()
    assert_no_full_checkout(commands)


def test_resume_with_remint_cow_flag_leaves_seat_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-flag-before")
    seat = first.path
    (seat / "RESULT.md").write_text("in progress\n", encoding="utf-8")
    branch = git(seat, "rev-parse", "--abbrev-ref", "HEAD")
    head = git(seat, "rev-parse", "HEAD")
    finish_seat_holder(first)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)

    resumed = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "resume-flag-after", reset=False, occupy_path=seat
    )
    try:
        assert resumed.path == seat
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == branch
        assert git(seat, "rev-parse", "HEAD") == head
        assert (seat / "RESULT.md").read_text(encoding="utf-8") == "in progress\n"
    finally:
        resumed.release()


def test_release_seat_with_flag_leaves_dirty_checkout_for_next_remint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")
    monkeypatch.setenv(goalflight_worktree_pool.WORKTREE_SEATS_ENV, "1")
    dispatch_id = "release-remint-flag"
    repo = make_repo(tmp_path)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat = first.path
    first.release()
    _rewrite_seat_holder_as_dead(repo, seat.name, dispatch_id)
    journal = goalflight_journal.open_or_create_journal(repo)
    prepared = journal.prepare_attempt(
        dispatch_id,
        owner_controller_label="owner",
        owner_session_nonce="release-remint-test",
    )
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="complete",
        observation={"state": "complete"},
    )
    assert terminal.committed
    identity = {"pid": 2147483647, "start_token": "exited-test-worker"}
    goalflight_ledger.write_record(
        {
            "schema": goalflight_ledger.SCHEMA,
            "dispatch_id": dispatch_id,
            "agent": "codex",
            "engine": "codex",
            "state": "complete",
            "terminal_state": "complete",
            "controller_label": "owner",
            "worker_pid": identity["pid"],
            "worker_identity": identity,
            "project_root": str(repo),
            "worker_cwd": str(seat),
            "worktree_id": seat.name,
            "worktree_path": str(seat),
            "worktree_branch": git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
            "worktree_head": git(seat, "rev-parse", "HEAD"),
        }
    )
    goalflight_dispatch._queue_entry_path(dispatch_id).parent.mkdir(
        parents=True, exist_ok=True
    )
    lock_path = goalflight_worktree_pool._seat_lock_root(repo) / f"{seat.name}.lock"
    (seat / "tracked.txt").write_text("dirty for quarantine\n", encoding="utf-8")
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)

    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = goalflight_dispatch.main(
            [
                "release-seat",
                dispatch_id,
                "--controller-label",
                "owner",
                "--json",
            ]
        )
    result = json.loads(output.getvalue())

    assert code == 0 and result["status"] == "released", result
    quarantine_ref = result["quarantine_ref"]
    assert git(repo, "show", f"{quarantine_ref}:tracked.txt") == (
        "dirty for quarantine"
    )
    assert (seat / "tracked.txt").read_text(encoding="utf-8") == (
        "dirty for quarantine\n"
    )
    assert git(seat, "status", "--porcelain")
    assert lock_path.read_text(encoding="utf-8") == ""

    next_lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "release-remint-flag-next"
    )
    try:
        assert next_lease.path == seat
        assert (seat / "tracked.txt").read_text(encoding="utf-8") == "base\n"
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["operation"] == "remint-on-reuse"
        assert goalflight_seat_cow._clone_id(seat / "tracked.txt") == (
            goalflight_seat_cow._clone_id(
                goalflight_seat_cow.generation_payload(
                    repo, report["profile_digest"], report["generation"]
                )
                / "tracked.txt"
            )
        )
    finally:
        finish_seat_holder(next_lease)


@pytest.mark.parametrize(
    "failure_point",
    ("branch_verification", "after_occupant", "during_remint_status"),
)
def test_failed_remint_preserves_checkout_without_forcing_prior_head(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_point: str,
) -> None:
    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-failure-before", base=base_a
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("remint failure target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance remint failure target")
    base_b = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True,
            None,
            pattern.read_text(encoding="utf-8"),
        ),
    )
    monkeypatch.setattr(
        goalflight_seat_cow, "_attributes_changed", lambda *_args, **_kwargs: False
    )
    remint_finished = False
    failure_started = False
    fresh_clone_exists = False
    forced_checkouts: list[tuple[str, ...]] = []
    commands: list[tuple[Path, tuple[str, ...]]] = []
    real_remint = goalflight_worktree_pool._remint_reused_seat
    real_verify = goalflight_worktree_pool._assert_seat_on_named_branch
    real_git = goalflight_worktree_pool._git

    def mark_remint_finished(*args, **kwargs):
        nonlocal remint_finished
        result = real_remint(*args, **kwargs)
        remint_finished = True
        return result

    def fail_branch_verification(path: Path, **kwargs) -> str:
        nonlocal failure_started
        if failure_point == "branch_verification" and remint_finished:
            failure_started = True
            raise goalflight_worktree_pool.WorktreeSeatError(
                "injected post-remint branch verification failure"
            )
        return real_verify(path, **kwargs)

    def observe_git(path: Path, *args: str, **kwargs):
        nonlocal failure_started
        commands.append((Path(path), tuple(args)))
        if (
            failure_started
            and Path(path).resolve() == seat.resolve()
            and args[:1] == ("checkout",)
            and "--force" in args
        ):
            forced_checkouts.append(args)
        return real_git(path, *args, **kwargs)

    real_git_bytes = goalflight_seat_cow._git_bytes

    def fail_status(path: Path, *args, **kwargs):
        nonlocal failure_started, fresh_clone_exists
        if (
            failure_point == "during_remint_status" and not failure_started
            and path.resolve() == seat.resolve() and "status" in args
            and "--untracked-files=no" in args
        ):
            fresh_clone_exists = (path / "included.txt").is_file()
            failure_started = True
            raise OSError("injected remint status failure")
        return real_git_bytes(path, *args, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "_git_bytes", fail_status)

    def fail_after_occupant(_path: Path) -> None:
        nonlocal failure_started
        assert remint_finished
        failure_started = True
        raise goalflight_worktree_pool.WorktreeSeatError(
            "injected post-remint occupant callback failure"
        )

    monkeypatch.setattr(
        goalflight_worktree_pool, "_remint_reused_seat", mark_remint_finished
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_assert_seat_on_named_branch",
        fail_branch_verification,
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_git", observe_git)
    callback = (
        {"after_occupant": fail_after_occupant}
        if failure_point == "after_occupant"
        else {}
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError, match="injected"
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-failure-after", base=base_b, **callback
        )

    assert remint_finished is (failure_point != "during_remint_status")
    if failure_point == "during_remint_status":
        assert fresh_clone_exists
    assert forced_checkouts == []
    assert_no_full_checkout(commands)
    assert git(seat, "rev-parse", "HEAD") == (
        base_a if failure_point == "during_remint_status" else base_b
    )
    occupant = json.loads(
        goalflight_worktree_pool.worktree_seat_lock_path(
            repo, seat.name
        ).read_text(encoding="utf-8")
    )
    if failure_point == "during_remint_status":
        assert occupant["dispatch_id"] == first.dispatch_id
    else:
        assert occupant["reconciliation_required"] is True


def test_disabled_project_reuses_clean_plain_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    assert goalflight_worktree_pool.seat_cow_enabled(repo) is False
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "disabled-plain-before", base=base
    )
    seat = first.path
    finish_seat_holder(first)

    def no_remint(*_args, **_kwargs):
        pytest.fail("disabled CoW must reuse the plain checkout")

    monkeypatch.setattr(goalflight_worktree_pool, "_create_seat_worktree", no_remint)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "disabled-plain-after", base=base
    )
    try:
        assert reused.path == seat
        assert goalflight_seat_cow.read_seat_cow_report(seat) is None
    finally:
        finish_seat_holder(reused)


def test_ignored_python_cache_under_newly_tracked_directory_survives_remint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("__pycache__/\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore Python cache directories")
    initial_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cache-remint-before", base=initial_base
    )
    seat = first.path
    cache = seat / "new-package" / "__pycache__" / "module.cpython-313.pyc"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(b"stale bytecode")
    ignored = subprocess.run(
        ["git", "check-ignore", "-q", str(cache.relative_to(seat))],
        cwd=seat,
        check=False,
    )
    assert ignored.returncode == 0
    finish_seat_holder(first)

    tracked = repo / "new-package" / "module.py"
    tracked.parent.mkdir()
    tracked.write_text("tracked source\n", encoding="utf-8")
    git(repo, "add", "new-package/module.py")
    git(repo, "commit", "-m", "track source under cached package")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    retired: list[Path] = []
    retire = goalflight_worktree_pool._retire_seat_worktree

    def record_retire(project_root: Path, worktree_path: Path, **kwargs):
        retired.append(Path(worktree_path))
        return retire(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_retire_seat_worktree", record_retire)

    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "cache-remint-after", base=base
    )
    try:
        assert reused.path == seat
        assert retired == [seat]
        assert_clean_seat(seat, base)
        assert (seat / "new-package" / "module.py").is_file()
        stash = _seat_payload_stash(seat, "cache-remint-before")
        assert (
            stash / "payload" / "new-package" / "__pycache__" / "module.cpython-313.pyc"
        ).read_bytes() == b"stale bytecode"
        assert not (seat / "new-package" / "__pycache__").exists()
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["operation"] == "remint-on-reuse"
    finally:
        finish_seat_holder(reused)


def test_cow_remint_hands_off_preclaimed_occupancy_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-lock-before", base=initial_base
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("lock target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance occupancy remint target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text(encoding="utf-8")),
    )
    dispatch_id = "remint-lock-after"
    preclaimed = goalflight_worktree_pool.try_acquire_worktree_path_lock(
        seat, dispatch_id
    )
    published_fd = preclaimed.fileno()
    monkeypatch.setenv(
        goalflight_worktree_pool.OCCUPANCY_LOCK_FD_ENV, str(published_fd)
    )
    retired: list[Path] = []
    retire = goalflight_worktree_pool._retire_seat_worktree

    def record_retire(project_root: Path, worktree_path: Path, **kwargs):
        retired.append(Path(worktree_path))
        return retire(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_retire_seat_worktree", record_retire)
    commands, _clones = record_cow_population(monkeypatch)
    reused = None
    try:
        reused = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            dispatch_id,
            base=base,
            _preclaimed_occupancy_lock=preclaimed,
        )
        assert reused.path == seat
        assert retired == [seat]
        assert_clean_seat(seat, base)
        assert git(seat, "rev-parse", "HEAD") == base
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None and report["population"] == "cow"
        assert preclaimed.fileno() == published_fd
        assert os.get_inheritable(published_fd)
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
        assert os.fstat(published_fd).st_ino == lock_path.stat().st_ino
        with pytest.raises(goalflight_worktree_pool.WorktreePathLockBusy):
            goalflight_worktree_pool.try_acquire_worktree_path_lock(seat, "competitor")
        assert not any(
            "read-tree" in args and "-m" in args and "-u" in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)
    finally:
        if reused is not None:
            finish_seat_holder(reused)
        preclaimed.release()


def test_fifty_cow_same_base_reuses_never_remove_the_existing_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo, base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("*.cache\n", encoding="utf-8")
    tracked_dir = repo / "tracked-dir"
    tracked_dir.mkdir()
    (tracked_dir / "file.txt").write_text("tracked directory\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "add", "tracked-dir")
    git(repo, "commit", "-m", "ignore local cache payload")
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = pool.acquire_worktree_seat(repo, "reuse-seed", base=base)
    seat = first.path
    finish_seat_holder(first)
    _enable_seat_cow(config, repo)
    monkeypatch.setattr(goalflight_seat_cow, "clonefile_support", lambda _path: (True, None, "apfs"))
    monkeypatch.setattr(
        pool, "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text(encoding="utf-8")),
    )

    def fake_prime(
        _project_root: Path, seat_path: Path, *, base_commit: str,
        operation: str, pattern: str, deadline: float, **_kwargs,
    ) -> dict:
        return {
            "version": goalflight_seat_cow.REPORT_VERSION,
            "population": "cow", "clone": "clonefile", "reason": None,
            "generation": "test-generation", "template_commit": base_commit,
            "profile_digest": goalflight_seat_cow.profile_digest(pattern),
            "behind": 0, "filesystem": "apfs", "operation": operation,
            "_checkout_config": goalflight_seat_cow._checkout_config(
                seat_path, deadline=deadline,
            ),
        }

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", fake_prime)
    # This fixture simulates a populated CoW seat. A fake prime does not
    # configure a fresh sparse checkout during a real remint.
    seed_report = fake_prime(
        repo, seat, base_commit=base, operation="new",
        pattern=pattern.read_text(encoding="utf-8"),
        deadline=time.monotonic() + pool.SEAT_PREPARATION_PROBE_TIMEOUT_S,
    )
    seed_report.pop("_checkout_config")
    goalflight_seat_cow.write_seat_cow_report(seat, seed_report)
    tracked_dirs = {seat, seat / "tracked-dir"}
    protected_ids = {
        (path.stat().st_dev, path.stat().st_ino) for path in tracked_dirs
    }
    protected_removals: list[tuple[str, str]] = []
    real_unlink, real_rmdir = os.unlink, os.rmdir
    real_stat = os.stat

    def record_path_removal(operation: str, function, path, *args, **kwargs):
        try:
            info = real_stat(
                path, dir_fd=kwargs.get("dir_fd"), follow_symlinks=False,
            )
        except (OSError, TypeError, ValueError):
            info = None
        if info is not None and stat.S_ISDIR(info.st_mode) and (
            info.st_dev, info.st_ino
        ) in protected_ids:
            protected_removals.append((operation, os.fsdecode(path)))
        return function(path, *args, **kwargs)

    monkeypatch.setattr(
        os, "unlink",
        lambda path, *args, **kwargs: record_path_removal(
            "unlink", real_unlink, path, *args, **kwargs
        ),
    )
    monkeypatch.setattr(
        os, "rmdir",
        lambda path, *args, **kwargs: record_path_removal(
            "rmdir", real_rmdir, path, *args, **kwargs
        ),
    )
    worktree_removals: list[tuple[str, ...]] = []
    real_git = pool._git

    def record_worktree_remove(cwd: Path, *args: str, **kwargs):
        if args[:2] == ("worktree", "remove"):
            worktree_removals.append(args)
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git", record_worktree_remove)

    for index in range(50):
        kind = index % 10
        if kind in {3, 5, 7}:
            previous_base = base
            if kind == 3:
                goalflight_seat_cow.write_seat_cow_report(seat, {
                    "version": goalflight_seat_cow.REPORT_VERSION,
                    "population": "cow", "template_commit": previous_base,
                    "generation": "removed-template", "operation": "reuse",
                })
            elif kind == 5:
                (seat / "worker.cache").write_bytes(b"keep cache")
                goalflight_seat_cow.write_seat_cow_report(seat, {
                    "version": goalflight_seat_cow.REPORT_VERSION,
                    "population": "cow", "template_commit": previous_base,
                    "generation": "preserve-cache", "operation": "reuse",
                })

        if kind == 4:
            payload_path = seat / ".goal-flight" / "seat" / "resume.txt"
            payload_path.parent.mkdir(parents=True, exist_ok=True)
            payload_path.write_text("pending payload\n", encoding="utf-8")
            paths = pool._checkout_payload_paths(seat)
            stash = pool._write_remint_manifest(repo, seat, paths)
            payload = stash / "payload"
            pool._mkdir_and_fsync_parents(payload)
            pool._move_checkout_payload(seat, payload, paths)
        lease = pool.acquire_worktree_seat(
            repo, f"reuse-{index}", base=base, before_reset=lambda *_args: False,
        )
        try:
            assert lease.path == seat
            assert git(seat, "rev-parse", "HEAD") == base
            assert git(seat, "status", "--porcelain", "--untracked-files=no") == ""
            if kind == 4:
                assert (seat / ".goal-flight" / "seat" / "resume.txt").read_text() == "pending payload\n"
            if kind == 5:
                stash = _seat_payload_stash(seat, "reuse-4")
                assert (stash / "payload" / "worker.cache").read_bytes() == b"keep cache"
                assert not (seat / "worker.cache").exists()
        finally:
            finish_seat_holder(lease)

    assert worktree_removals == []
    assert protected_removals == []


def test_payload_restore_preflights_every_collision_before_moving(
    tmp_path: Path,
) -> None:
    stash_payload = tmp_path / "stash" / "payload"
    target = tmp_path / "checkout"
    stash_payload.mkdir(parents=True)
    target.mkdir()
    (stash_payload / "a-first.txt").write_text("first\n", encoding="utf-8")
    (stash_payload / "z-collision.txt").write_text("stashed\n", encoding="utf-8")
    (target / "z-collision.txt").write_text("tracked\n", encoding="utf-8")

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatPayloadMoveRefused):
        goalflight_worktree_pool._move_checkout_payload(
            stash_payload, target, ["a-first.txt", "z-collision.txt"]
        )

    assert (stash_payload / "a-first.txt").read_text(encoding="utf-8") == "first\n"
    assert (stash_payload / "z-collision.txt").read_text(encoding="utf-8") == "stashed\n"
    assert not (target / "a-first.txt").exists()
    assert (target / "z-collision.txt").read_text(encoding="utf-8") == "tracked\n"


def test_payload_move_rolls_back_when_rename_fails_partway(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "stash" / "payload"
    target = tmp_path / "checkout"
    source.mkdir(parents=True)
    target.mkdir()
    (source / "a-first.txt").write_text("first\n", encoding="utf-8")
    (source / "b-second.txt").write_text("second\n", encoding="utf-8")
    real_rename = os.rename

    def fail_second(source_path, target_path, *args, **kwargs):
        if Path(target_path) == target / "b-second.txt":
            raise OSError("simulated restore rename failure")
        return real_rename(source_path, target_path, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool.os, "rename", fail_second)
    with pytest.raises(goalflight_worktree_pool.WorktreeSeatPayloadMoveRefused):
        goalflight_worktree_pool._move_checkout_payload(
            source, target, ["a-first.txt", "b-second.txt"]
        )

    assert (source / "a-first.txt").read_text(encoding="utf-8") == "first\n"
    assert (source / "b-second.txt").read_text(encoding="utf-8") == "second\n"
    assert not (target / "a-first.txt").exists()
    assert not (target / "b-second.txt").exists()


def test_cow_reuse_with_target_branch_elsewhere_keeps_existing_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = pool.acquire_worktree_seat(repo, "branch-before", base=base)
    seat = first.path
    finish_seat_holder(first)
    _enable_seat_cow(config, repo)
    monkeypatch.setattr(
        pool, "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text(encoding="utf-8")),
    )
    goalflight_seat_cow.write_plain_report(
        seat, reason="template-build-timeout", pattern="/*\n",
        operation="reuse", retryable=True,
    )
    dispatch_id = "branch-already-owned"
    branch = pool.seat_branch_name(dispatch_id)
    other = repo / "other-worktree"
    git(repo, "worktree", "add", "-b", branch, str(other), base)
    removals: list[tuple[str, ...]] = []
    real_git = pool._git

    def record_remove(cwd: Path, *args: str, **kwargs):
        if args[:2] == ("worktree", "remove"):
            removals.append(args)
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git", record_remove)
    with pytest.raises(pool.WorktreeSeatError, match="branch"):
        pool.acquire_worktree_seat(
            repo, dispatch_id, base=base, before_reset=lambda *_args: False,
        )
    assert seat.is_dir()
    assert git(seat, "rev-parse", "HEAD") == base
    assert removals == []


def test_occupancy_failure_probe_gets_a_fresh_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    seat = repo / "worktrees" / "s-1"
    git(
        repo,
        "worktree",
        "add",
        "-b",
        pool.seat_branch_name("probe-before"),
        str(seat),
        base,
    )
    deadlines: list[float | None] = []

    def fail_lock_acquisition(*_args, **_kwargs):
        raise pool.WorktreePathLockUnknown("injected occupancy identity failure")

    def record_probe(_path: Path, *, deadline: float | None = None) -> str:
        deadlines.append(deadline)
        return "occupancy_unknown"

    monkeypatch.setattr(pool, "_try_acquire_worktree_path_lock", fail_lock_acquisition)
    monkeypatch.setattr(pool, "_present_occupancy_skip_reason", record_probe)
    with pytest.raises(
        pool.WorktreeSeatUnavailable,
        match="injected occupancy identity failure",
    ):
        pool._install_created_occupancy_lock(seat, "probe-after")

    assert len(deadlines) == 1
    assert deadlines[0] is not None and deadlines[0] > time.monotonic()


def test_payload_move_and_restore_fsync_new_nested_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seat = tmp_path / "s-1"
    source = seat / "nested" / "deep" / "payload.ignored"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"nested payload")
    stash_root = tmp_path / "stash"
    stash_root.mkdir()
    stash_payload = stash_root / "payload"
    stash_payload.mkdir()

    synced: list[Path] = []
    real_fsync_directory = goalflight_worktree_pool._fsync_directory

    def record_fsync(path: Path) -> None:
        synced.append(path)
        real_fsync_directory(path)

    monkeypatch.setattr(goalflight_worktree_pool, "_fsync_directory", record_fsync)
    goalflight_worktree_pool._move_checkout_payload(
        seat, stash_payload, ["nested/deep/payload.ignored"]
    )

    fresh_seat = tmp_path / "fresh-s-1"
    fresh_seat.mkdir()
    goalflight_worktree_pool._restore_checkout_payload(
        fresh_seat, stash_payload, ["nested/deep/payload.ignored"]
    )

    for created in (
        stash_payload / "nested",
        stash_payload / "nested" / "deep",
        fresh_seat / "nested",
        fresh_seat / "nested" / "deep",
    ):
        assert created in synced
        assert created.parent in synced
    assert (fresh_seat / "nested" / "deep" / "payload.ignored").read_bytes() == (
        b"nested payload"
    )
    assert (stash_payload / "nested" / "deep" / "payload.ignored").read_bytes() == (
        b"nested payload"
    )


def test_remint_archive_moves_only_unignored_work_and_notes(tmp_path: Path) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    seat = repo / "worktrees" / "s-1"
    git(repo, "worktree", "add", "-b", "before", str(seat), base)
    with (repo / ".git/info/exclude").open("a") as exclude:
        exclude.write("/review-out/\n/.goal-flight/\n")
    (seat / "review-out").mkdir()
    (seat / "review-out/bulk").write_bytes(b"ignored")
    notes = seat / ".goal-flight/seat"
    notes.mkdir(parents=True)
    (notes / "memo").write_bytes(b"reserved")
    work = seat / "result.bin"
    work.write_bytes(b"work\x00\xff")
    inode = work.stat().st_ino
    occupancy = pool._install_created_occupancy_lock(seat, "before")
    try:
        pool._remint_reused_seat(
            repo, seat, branch=pool.seat_branch_name("after"), base_commit=base,
            keep_id="after", cow_plan=(False, None, None), occupancy_lock=occupancy,
        )
    finally:
        occupancy.release()
    snapshot, = pool._remint_archive_slot_root(repo, seat).iterdir()
    payload = snapshot / "payload"
    assert not (payload / "review-out").exists()
    assert not (payload / "tracked.txt").exists()
    assert (payload / ".goal-flight/seat/memo").read_bytes() == b"reserved"
    assert (payload / "result.bin").read_bytes() == b"work\x00\xff"
    assert (payload / "result.bin").stat().st_ino == inode


def test_remint_manifest_retry_after_interrupted_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    seat = repo / "worktrees" / "s-1"
    stash = pool._write_remint_manifest(repo, seat, ["bulk", "note"])
    manifest = json.loads((stash / "manifest.json").read_text())
    manifest["files"] = ["note"]

    def interrupt_replace(source, target):
        raise OSError("interrupted before replace")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", interrupt_replace)
        with pytest.raises(pool.WorktreeSeatResetRefused, match="recovery for s-1"):
            pool._store_remint_manifest(stash, manifest)
    assert (stash / "manifest.json.tmp").exists()
    assert pool._read_remint_manifest(repo, seat) == (stash, ["bulk", "note"])
    pool._store_remint_manifest(stash, manifest)
    assert pool._read_remint_manifest(repo, seat) == (stash, ["note"])
    assert not (stash / "manifest.json.tmp").exists()


def test_remint_archive_keeps_newest_and_prunes_redundant_snapshots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    seat = repo / "worktrees" / "s-1"
    stash_root = goalflight_worktree_pool._remint_stash_root(seat)
    stash_payload = stash_root / "payload"
    stash_payload.mkdir(parents=True)
    (stash_root / "manifest.json").write_text(
        json.dumps({**_archive_manifest(repo, seat), "files": ["keep.ignored"]}),
        encoding="utf-8",
    )
    (stash_payload / "keep.ignored").write_bytes(b"archive payload")
    archive_slot = goalflight_worktree_pool._remint_archive_slot_root(repo, seat)
    recent_redundant = archive_slot / (
        (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)).strftime(
            "%Y%m%dT%H%M%S.%fZ"
        )
    )
    _seed_archive(recent_redundant, repo, seat)
    (recent_redundant / "payload").write_text("redundant", encoding="utf-8")

    archived = goalflight_worktree_pool._archive_remint_stash(
        repo, seat, stash_root
    )
    assert not stash_root.exists()
    assert not recent_redundant.exists(), "production archive hook prunes recent redundant copies"
    assert (archived / "manifest.json").is_file()
    assert (archived / "payload" / "keep.ignored").read_bytes() == b"archive payload"

    old_time = time.time() - 8 * 24 * 60 * 60
    os.utime(archived, (old_time, old_time))
    expired = archive_slot / "20000101T000000.000000Z"
    _seed_archive(expired, repo, seat)
    (expired / "payload").write_text("expired", encoding="utf-8")
    recent_old = archive_slot / (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=1)
    ).strftime("%Y%m%dT%H%M%S.%fZ")
    _seed_archive(recent_old, repo, seat)
    keep_time = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)
    explicit_keep = archive_slot / (
        keep_time.strftime("%Y%m%dT%H%M%S.%fZ") + ".keep-sample-seatkb"
    )
    explicit_keep.mkdir()
    unparseable = archive_slot / "operator-note"
    unparseable.mkdir()
    missing_payload = archive_slot / "20000102T000000.000000Z"
    missing_payload.mkdir()
    (missing_payload / "manifest.json").write_text(
        json.dumps({"files": ["payload/source-ops/tmp"]}), encoding="utf-8"
    )
    invalid_timestamp = archive_slot / "99999999T999999.999999Z"
    invalid_timestamp.mkdir()
    goalflight_worktree_pool._prune_remint_archives(
        archive_slot, project_root=repo,
    )
    assert not expired.exists()
    assert not recent_old.exists()
    assert missing_payload.is_dir(), "an archive without a valid identity is retained"
    assert invalid_timestamp.exists()
    assert explicit_keep.is_dir()
    assert unparseable.is_dir()
    assert archived.is_dir()
    assert (archived / "payload" / "keep.ignored").read_bytes() == b"archive payload"


def test_legacy_rings_prune_independent_archives_during_interleaved_remints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: tmp_path))
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_remint_archive_slot_root",
        _REAL_REMINT_ARCHIVE_SLOT_ROOT,
    )
    repo = tmp_path / "repo"
    repo.mkdir()
    old_timestamp = "20000101T000000.000000Z"
    seats = [
        repo / "worktrees" / ring / "s-1"
        for ring in ("controller-a", "controller-b")
    ]
    repo_key = (
        f"{repo.resolve().name}-"
        f"{hashlib.sha256(os.fsencode(str(repo.resolve()))).hexdigest()[:12]}"
    )
    stash_roots = []
    archive_roots = []
    for ring, seat in zip(("controller-a", "controller-b"), seats):
        stash = goalflight_worktree_pool._remint_stash_root(seat)
        payload = stash / "payload"
        payload.mkdir(parents=True)
        (stash / "manifest.json").write_text(
            json.dumps({**_archive_manifest(repo, seat), "files": ["payload/source"]}),
            encoding="utf-8",
        )
        (payload / "source").write_text(seat.parent.name, encoding="utf-8")
        stash_roots.append(stash)
        archive_root = goalflight_worktree_pool._remint_archive_slot_root(repo, seat)
        expected_archive_root = (
            tmp_path / ".goal-flight" / "remint-archive" / repo_key / ring / "s-1"
        )
        assert archive_root == expected_archive_root
        _seed_archive(archive_root / old_timestamp, repo, seat)
        archive_roots.append(archive_root)

    assert archive_roots[0] != archive_roots[1]

    # Exercise two publication-complete remints entering pruning together.
    # The barrier fixes the interleaving point after both archives are durable.
    barrier = threading.Barrier(2)
    real_prune = goalflight_worktree_pool._prune_remint_archives

    def interleaved_prune(archive_slot_root: Path, **kwargs) -> int:
        barrier.wait(timeout=5)
        return real_prune(archive_slot_root, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_prune_remint_archives", interleaved_prune,
    )
    results: list[Path | BaseException] = []

    def archive(index: int) -> None:
        try:
            results.append(
                goalflight_worktree_pool._archive_remint_stash(
                    repo, seats[index], stash_roots[index],
                )
            )
        except BaseException as exc:
            results.append(exc)

    workers = [threading.Thread(target=archive, args=(index,)) for index in range(2)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)

    assert all(not worker.is_alive() for worker in workers)
    assert len(results) == 2 and all(isinstance(result, Path) for result in results)
    archived_paths = [result for result in results if isinstance(result, Path)]
    assert {path.parent for path in archived_paths} == set(archive_roots)
    assert all(path.is_dir() for path in archived_paths)
    assert all(not (root / old_timestamp).exists() for root in archive_roots)

    survivor = archive_roots[0] / "20000102T000000.000000Z"
    _seed_archive(survivor, repo, seats[0])
    removed = real_prune(
        archive_roots[0], project_root=repo, ring_label="controller-a",
        keep_archive=archive_roots[0] / "missing-archive",
    )
    assert removed == 0
    assert survivor.is_dir(), "a missing remint archive must not prune another slot's data"


def test_direct_remint_keeps_other_checkout_from_shared_flat_archive_directory(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    direct_seat = repo / "worktrees" / "s-1"
    ring_seat = repo / "worktrees" / "controller-a" / "s-1"
    archive_slot = goalflight_worktree_pool._remint_archive_slot_root(repo, direct_seat)
    ring_only = archive_slot / "20000101T000000.000000Z"
    direct_old = archive_slot / "20000102T000000.000000Z"
    _seed_archive(ring_only, repo, ring_seat)
    _seed_archive(direct_old, repo, direct_seat)
    ambiguous = archive_slot / "20000103T000000.000000Z"
    ambiguous.mkdir()
    (ambiguous / "payload.bin").write_bytes(b"ambiguous copy")

    stash_root = goalflight_worktree_pool._remint_stash_root(direct_seat)
    payload = stash_root / "payload"
    payload.mkdir(parents=True)
    (payload / "source").write_bytes(b"direct seat payload")
    (stash_root / "manifest.json").write_text(
        json.dumps({
            **_archive_manifest(repo, direct_seat),
            "files": ["payload/source"],
        }),
        encoding="utf-8",
    )

    archived = goalflight_worktree_pool._archive_remint_stash(
        repo, direct_seat, stash_root,
    )

    assert not direct_old.exists(), "the direct slot's prior archive is redundant"
    assert ring_only.is_dir(), "direct-slot pruning must retain the ring's only copy"
    assert ambiguous.is_dir(), "an archive without a validated identity is retained"
    assert archived.is_dir()


def test_remint_archive_accepts_legacy_wt_seat_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Path, "home", classmethod(lambda _cls: tmp_path))
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_remint_archive_slot_root",
        _REAL_REMINT_ARCHIVE_SLOT_ROOT,
    )
    repo = tmp_path / "repo"
    repo.mkdir()
    seat = repo / "worktrees" / "wt-1"
    repo_key = (
        f"{repo.resolve().name}-"
        f"{hashlib.sha256(os.fsencode(str(repo.resolve()))).hexdigest()[:12]}"
    )

    archive_slot = goalflight_worktree_pool._remint_archive_slot_root(repo, seat)

    assert archive_slot == (
        tmp_path / ".goal-flight" / "remint-archive" / repo_key / "wt-1"
    )


def test_cow_changed_base_remints_with_occupancy_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-handoff-before", base=initial_base
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("handoff target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance handoff target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    handoffs: list[bool] = []
    install_created = goalflight_worktree_pool._install_created_occupancy_lock

    def record_registration(*args, **kwargs):
        handoffs.append(True)
        return install_created(*args, **kwargs)

    real_git = goalflight_worktree_pool._git
    checkouts: list[bool] = []
    commands: list[tuple[Path, tuple[str, ...]]] = []

    def record_git(path: Path, *args, **kwargs):
        commands.append((Path(path), tuple(args)))
        if path == seat and "checkout" in args:
            checkouts.append(True)
        return real_git(path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_install_created_occupancy_lock",
        record_registration,
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_git", record_git)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "reuse-without-handoff", base=base
    )
    try:
        assert reused.path == seat
        assert checkouts == []
        assert_clean_seat(seat, base)
        assert git(seat, "rev-parse", "HEAD") == base
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None and report["population"] == "cow"
        assert not any(
            "read-tree" in args and "-m" in args and "-u" in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(reused)
    assert handoffs == [True]


def test_pending_remint_manifest_recovers_during_changed_base_remint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _initial_base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore crash recovery payload")
    initial_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-crash-before", base=initial_base
    )
    seat = first.path
    payload = b"survive abrupt exit\x00\xff\n"
    (seat / "crash.ignored").write_bytes(payload)
    finish_seat_holder(first)

    paths = goalflight_worktree_pool._checkout_payload_paths(seat)
    assert paths == ["crash.ignored"]
    stash = goalflight_worktree_pool._write_remint_manifest(repo, seat, paths)
    stash_payload = stash / "payload"
    goalflight_worktree_pool._mkdir_and_fsync_parents(stash_payload)
    goalflight_worktree_pool._move_checkout_payload(seat, stash_payload, paths)
    assert not (seat / "crash.ignored").exists()

    (repo / "included.txt").write_text("crash recovery target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance crash recovery target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    created_operations: list[str | None] = []
    create = goalflight_worktree_pool._create_seat_worktree

    def record_create(*args, **kwargs):
        created_operations.append(kwargs.get("cow_operation"))
        return create(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_create_seat_worktree", record_create)
    moved_paths: list[str] = []
    move = goalflight_worktree_pool._move_checkout_payload

    def record_move(worktree_path: Path, stash_payload: Path, paths: list[str]):
        moved_paths.extend(paths)
        return move(worktree_path, stash_payload, paths)

    monkeypatch.setattr(goalflight_worktree_pool, "_move_checkout_payload", record_move)
    recovered = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "pending-payload-recovery", base=base
    )
    try:
        assert recovered.path == seat
        assert created_operations == ["remint-on-reuse"]
        assert moved_paths == []
        archive = goalflight_worktree_pool._remint_archive_slot_root(repo, seat)
        assert not list(archive.glob("*/payload/crash.ignored"))
        assert not (seat / "crash.ignored").exists()
        assert_clean_seat(seat, base)
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["operation"] == "remint-on-reuse"
        assert goalflight_worktree_pool._read_remint_manifest(repo, seat) is None
    finally:
        finish_seat_holder(recovered)


def test_absent_remint_recovery_refuses_external_symlink_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    (repo / ".gitignore").write_text("local/*.ignored\n", encoding="utf-8")
    local = repo / "local"
    local.mkdir()
    (local / "tracked.txt").write_text("old tree\n", encoding="utf-8")
    git(repo, "add", ".gitignore", "local/tracked.txt")
    git(repo, "commit", "-m", "create remint recovery fixture")
    old_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-symlink-before", base=old_base
    )
    seat = first.path
    finish_seat_holder(first)
    stash_root = goalflight_worktree_pool._write_remint_manifest(
        repo, seat, ["local/data.ignored"]
    )
    saved = stash_root / "payload" / "local" / "data.ignored"
    saved.parent.mkdir(parents=True)
    saved.write_bytes(b"must stay in the stash")
    shutil.rmtree(seat)

    external = tmp_path / "external"
    external.mkdir()
    shutil.rmtree(local)
    local.symlink_to(external, target_is_directory=True)
    git(repo, "add", "-A")
    git(repo, "commit", "-m", "replace directory with external symlink")
    new_base = git(repo, "rev-parse", "HEAD")

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="ignored path .*local/data[.]ignored.*refusing reset",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-symlink-recovery", base=new_base
        )
    assert not (external / "data.ignored").exists()
    assert saved.read_bytes() == b"must stay in the stash"
    assert (stash_root / "manifest.json").is_file()


def test_payload_restore_rejects_symlink_ancestor(
    tmp_path: Path,
) -> None:
    seat = tmp_path / "seat"
    seat.mkdir()
    external = tmp_path / "external"
    external.mkdir()
    (seat / "local").symlink_to(external, target_is_directory=True)
    stash_payload = tmp_path / "stash" / "payload"
    saved = stash_payload / "local" / "data.ignored"
    saved.parent.mkdir(parents=True)
    saved.write_bytes(b"saved payload")

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="not a real directory",
    ):
        goalflight_worktree_pool._restore_checkout_payload(
            seat, stash_payload, ["local/data.ignored"]
        )
    assert saved.read_bytes() == b"saved payload"
    assert not (external / "data.ignored").exists()


def test_remint_recovery_keeps_stash_when_target_cannot_be_verified(
    tmp_path: Path,
) -> None:
    repo = make_repo(tmp_path)
    seat = repo / "worktrees" / "s-1"
    stash_root = goalflight_worktree_pool._write_remint_manifest(
        repo, seat, ["ignored.bin"]
    )
    seat.mkdir(parents=True)
    (seat / "ignored.bin").write_bytes(b"fresh checkout content")

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="payload remains preserved",
    ):
        goalflight_worktree_pool._reconcile_remint_payload(repo, seat)
    assert (stash_root / "manifest.json").is_file()


@pytest.mark.parametrize("checkout_state", ["absent", "already-at-new-base"])
def test_remint_recovery_restores_after_clean_when_excludes_change(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    checkout_state: str,
) -> None:
    repo = make_repo(tmp_path)
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore recovery payload")
    old_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-excludes-before", base=old_base
    )
    seat = first.path
    branch = first.branch
    payload = b"preserve across changed excludes\x00\xff\n"
    (seat / "keep.ignored").write_bytes(payload)
    finish_seat_holder(first)
    stash_root = goalflight_worktree_pool._write_remint_manifest(
        repo, seat, ["keep.ignored"]
    )
    saved = stash_root / "payload" / "keep.ignored"
    saved.parent.mkdir(parents=True, exist_ok=True)
    os.rename(seat / "keep.ignored", saved)
    old_time = time.time() - 8 * 24 * 60 * 60
    os.utime(stash_root, (old_time, old_time))

    (repo / ".gitignore").write_text("*.other\n", encoding="utf-8")
    (repo / "new-base.txt").write_text("new base\n", encoding="utf-8")
    git(repo, "add", ".gitignore", "new-base.txt")
    git(repo, "commit", "-m", "stop ignoring remint payload")
    new_base = git(repo, "rev-parse", "HEAD")

    if checkout_state == "absent":
        shutil.rmtree(seat)
    else:
        git(seat, "checkout", "-f", "-B", branch, new_base)

    archive_slot = goalflight_worktree_pool._remint_archive_slot_root(repo, seat)
    lease = None
    try:
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-excludes-after", base=new_base
        )
    except goalflight_worktree_pool.WorktreeSeatError:
        pass
    finally:
        if lease is not None:
            finish_seat_holder(lease)
    assert lease is None, "product dirt after recovery must refuse the slot"

    restored = seat / "keep.ignored"
    archived = list(archive_slot.glob("*/payload/keep.ignored"))
    assert archived and all(path.read_bytes() == payload for path in archived)
    assert (
        restored.is_file() and restored.read_bytes() == payload
    ) or saved.exists() or any(path.read_bytes() == payload for path in archived), (
        "recovery may refuse, but the stash, archive, or checkout must retain the bytes"
    )

    retry = None
    try:
        retry = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-excludes-retry", base=new_base
        )
    except goalflight_worktree_pool.WorktreeSeatError:
        pass
    finally:
        if retry is not None:
            finish_seat_holder(retry)
    assert retry is None, "retry must continue refusing the dirty slot"
    archived = list(archive_slot.glob("*/payload/keep.ignored"))
    assert archived and all(path.read_bytes() == payload for path in archived)
    assert (
        (seat / "keep.ignored").is_file()
        and (seat / "keep.ignored").read_bytes() == payload
    ) or saved.exists() or any(path.read_bytes() == payload for path in archived), (
        "a retry must keep the payload in the checkout, stash, or archive"
    )


def test_interrupted_remint_recovery_at_newer_base_preserves_every_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, _initial_base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore interrupted remint payload")
    initial_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    archive_slot = tmp_path / "remint-archive" / repo.name / "s-1"
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_remint_archive_slot_root",
        lambda _project_root, _worktree_path: archive_slot,
        raising=False,
    )

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "remint-interrupted-before", base=initial_base
    )
    seat = first.path
    ignored_payload = b"ignored payload survives every retry\x00\xff\n"
    note_payload = b"partially restored note survives every retry\n"
    (seat / "keep.ignored").write_bytes(ignored_payload)
    note = seat / ".goal-flight" / "seat" / "memory.md"
    note.parent.mkdir(parents=True)
    note.write_bytes(note_payload)
    finish_seat_holder(first)

    (repo / "base-one.txt").write_text("first remint base\n", encoding="utf-8")
    git(repo, "add", "base-one.txt")
    git(repo, "commit", "-m", "advance first remint base")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    payload_paths = [".goal-flight", "keep.ignored"]
    stash_root = goalflight_worktree_pool._write_remint_manifest(
        repo, seat, payload_paths
    )
    stash_payload = stash_root / "payload"
    goalflight_worktree_pool._mkdir_and_fsync_parents(stash_payload)
    goalflight_worktree_pool._move_checkout_payload(
        seat, stash_payload, payload_paths
    )
    # Model a crash after the old rename-based restore moved the first entry:
    # the checkout has the note, while the second entry remains pending.
    os.rename(stash_payload / ".goal-flight", seat / ".goal-flight")
    assert (stash_payload / "keep.ignored").read_bytes() == ignored_payload
    stash_root = goalflight_worktree_pool._remint_stash_root(seat)
    pending = goalflight_worktree_pool._read_remint_manifest(repo, seat)
    assert pending is not None
    assert pending[1] == [".goal-flight", "keep.ignored"]
    assert (seat / ".goal-flight" / "seat" / "memory.md").read_bytes() == note_payload
    assert (stash_root / "payload" / "keep.ignored").read_bytes() == ignored_payload

    (repo / "base-two.txt").write_text("second remint base\n", encoding="utf-8")
    git(repo, "add", "base-two.txt")
    git(repo, "commit", "-m", "advance second remint base")
    second_base = git(repo, "rev-parse", "HEAD")

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, "remint-interrupted-retry", base=second_base
        )
    seat_stash = _seat_payload_stash(seat, "remint-interrupted-before")
    assert (
        seat_stash / "payload" / ".goal-flight" / "seat" / "memory.md"
    ).read_bytes() == note_payload
    assert not note.exists()
    assert (stash_root / "payload" / "keep.ignored").read_bytes() == ignored_payload
    assert goalflight_worktree_pool._read_remint_manifest(repo, seat)[1] == [
        ".goal-flight",
        "keep.ignored",
    ]
    assert not archive_slot.exists()


def test_absent_seat_acquisition_prunes_its_orphan_admin_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "orphan-admin-before", base=base
    )
    seat = first.path
    admin_dir = goalflight_worktree_pool.worktree_path_lock_path(seat).parent
    finish_seat_holder(first)
    shutil.rmtree(seat)
    assert admin_dir.is_dir()
    removed_admins: list[Path] = []
    remove_admins = goalflight_worktree_pool._remove_admin_dirs_naming_checkout

    def record_pruned_admins(repo: Path, checkout: Path, **kwargs) -> list[Path]:
        removed = remove_admins(repo, checkout, **kwargs)
        removed_admins.extend(removed)
        return removed

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_remove_admin_dirs_naming_checkout",
        record_pruned_admins,
    )

    recovered = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "orphan-admin-after", base=base
    )
    try:
        assert recovered.path == seat
        assert seat.is_dir()
        assert removed_admins == [admin_dir]
        assert admin_dir.is_dir()
        assert_clean_seat(seat, base)
    finally:
        finish_seat_holder(recovered)


def test_admin_directory_removal_shares_one_cleanup_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    common = Path(goalflight_worktree_pool._git_common_dir(repo))
    admin_root = common / "worktrees"
    admin_root.mkdir(exist_ok=True)
    checkout = repo / "worktrees" / "s-absent"
    admins = [admin_root / "stale-one", admin_root / "stale-two"]
    for admin in admins:
        admin.mkdir()
        (admin / "gitdir").write_text(
            str(checkout / ".git") + "\n", encoding="utf-8"
        )

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_git_common_dir",
        lambda _repo, **_kwargs: common,
    )
    deadlines: list[float | None] = []

    def record_removal(args, *, deadline=None, **kwargs):
        deadlines.append(deadline)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(
        goalflight_subprocess, "run_with_deadline", record_removal
    )
    removed = goalflight_worktree_pool._remove_admin_dirs_naming_checkout(
        repo, checkout, timeout=5.0
    )

    assert set(removed) == set(admins)
    assert len(deadlines) == 2
    assert deadlines[0] == deadlines[1]
    assert deadlines[0] is not None and deadlines[0] > time.monotonic()


def test_cow_changed_base_primes_target_template_after_remint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "fallback-before", base=initial_base
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("fallback target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance fallback target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text(encoding="utf-8")),
    )

    prime_targets: list[Path] = []
    prime = goalflight_seat_cow.prime_sparse_worktree

    def record_prime(project_root: Path, worktree_path: Path, **kwargs):
        prime_targets.append(Path(worktree_path))
        return prime(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", record_prime)
    normalize_modes = goalflight_seat_cow.normalize_checkout_modes
    normalized: list[Path] = []

    def observe_normalization(worktree_path: Path, *git_prefix: str, **kwargs) -> None:
        normalized.append(worktree_path)
        normalize_modes(worktree_path, *git_prefix, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "normalize_checkout_modes", observe_normalization
    )
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "fallback-after", base=base
    )
    try:
        assert reused.path == seat
        assert_clean_seat(seat, base)
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["operation"] == "remint-on-reuse"
        assert prime_targets == [seat]
        assert report["population"] == "cow"
        assert normalized == []
        assert not (seat / "docs-private" / "build" / "remote-pytest").exists()
    finally:
        finish_seat_holder(reused)


def test_cow_template_preparation_failure_preserves_existing_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "template-fallback-before", base=initial_base
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("template fallback target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance template fallback target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True,
            "template-build-failed: injected",
            pattern.read_text(encoding="utf-8"),
        ),
    )
    monkeypatch.setattr(
        goalflight_seat_cow,
        "prepare_for_new_seat",
        lambda *_args, **_kwargs: "template-build-failed: injected",
    )

    def no_remint(*_args, **_kwargs):
        pytest.fail("a failed CoW plan must stop before creating a replacement seat")

    monkeypatch.setattr(goalflight_worktree_pool, "_create_seat_worktree", no_remint)
    commands, _clones = record_cow_population(monkeypatch)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "template-fallback-after", base=base
        )
    )
    assert failure.reason == "cow_required"
    assert "template-build-failed: injected" in str(failure)
    assert git(seat, "rev-parse", "HEAD") == initial_base
    assert_clean_seat(seat, initial_base)
    assert_no_full_checkout(commands)


def test_transient_template_timeout_is_retryable_without_plain_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.setattr(goalflight_seat_cow, "_TEMPLATE_BUILD_BASE_TIMEOUT_S", 30.0)
    monkeypatch.setattr(goalflight_seat_cow, "_TEMPLATE_BUILD_MAX_TIMEOUT_S", 30.0)

    real_publish = goalflight_seat_cow._publish_generation
    timeout_budgets: list[float] = []

    def timeout_once(*args, deadline: float, **kwargs):
        remaining = max(0.0, deadline - time.monotonic())
        timeout_budgets.append(remaining)
        raise subprocess.TimeoutExpired(["git", "checkout-index"], remaining)

    monkeypatch.setattr(goalflight_seat_cow, "_publish_generation", timeout_once)
    commands, _clones = record_cow_population(monkeypatch)
    with pytest.raises(goalflight_seat_cow.CowFallback, match="timed out"):
        goalflight_seat_cow.refresh_templates_to_head(repo)
    assert timeout_budgets and 0.0 < timeout_budgets[0] <= 30.0
    assert_no_full_checkout(commands)

    # Explicit refresh retries publication after the transient failure.
    monkeypatch.setattr(goalflight_seat_cow, "_publish_generation", real_publish)
    monkeypatch.setattr(
        goalflight_seat_cow, "_recent_template_build_failure", lambda *_args, **_kwargs: None
    )
    goalflight_seat_cow.refresh_templates_to_head(repo)
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "retryable-template-timeout-retry", base=base
    )
    try:
        report = goalflight_seat_cow.read_seat_cow_report(lease.path)
        assert report is not None and report["population"] == "cow"
        assert_clean_seat(lease.path, base)
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(lease)


def test_unknown_text_attribute_value_in_repo_rules_still_mints_cow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, _base, pattern = make_sparse_repo(tmp_path)
    attributes = (ROOT / ".gitattributes").read_text(encoding="utf-8")
    (repo / ".gitattributes").write_text(
        attributes + "\nincluded.txt text=custom\n", encoding="utf-8"
    )
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-m", "add custom text attribute")
    base = git(repo, "rev-parse", "HEAD")

    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "custom-text-attribute", base=base
    )
    try:
        assert_clean_seat(lease.path, base)
        report = goalflight_seat_cow.read_seat_cow_report(lease.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["reason"] is None
    finally:
        finish_seat_holder(lease)


def test_conversion_failure_is_loud_and_later_eligible_base_uses_cow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, _base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    attributes = repo / ".gitattributes"
    attributes.write_text("included.txt ident\n", encoding="utf-8")
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-m", "block copy-on-write conversion")
    base_a = git(repo, "rev-parse", "HEAD")
    commands, _clones = record_cow_population(monkeypatch)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "conversion-blocked", base=base_a
        )
    )
    assert failure.reason == "cow_required"
    assert "conversion:ident" in str(failure)
    retry = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "conversion-still-blocked", base=base_a
        )
    )
    assert retry.reason == "cow_required"
    assert "conversion:ident" in str(retry)
    assert_no_full_checkout(commands)

    git(repo, "rm", ".gitattributes")
    git(repo, "commit", "-m", "remove copy-on-write conversion block")
    base_b = git(repo, "rev-parse", "HEAD")
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "conversion-eligible-after", base=base_b
    )
    try:
        assert_clean_seat(reused.path, base_b)
        report = goalflight_seat_cow.read_seat_cow_report(reused.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["base_commit"] == base_b
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(reused)


def test_changed_base_attribute_rematerialization_matches_fresh_checkout_with_cow_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.delenv("GIT_ATTR_SOURCE", raising=False)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "attribute-rematerialize-before", base=base_a
    )
    seat = first.path
    first_report = goalflight_seat_cow.read_seat_cow_report(seat)
    assert first_report is not None and first_report["population"] == "cow"
    finish_seat_holder(first)

    (repo / ".gitattributes").write_text(
        "included.txt text eol=crlf\n", encoding="utf-8"
    )
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-m", "change checkout attributes")
    base_b = git(repo, "rev-parse", "HEAD")
    (repo / "default-only.txt").write_text("advance default template\n", encoding="utf-8")
    git(repo, "add", "default-only.txt")
    git(repo, "commit", "-m", "advance default template")
    default_head = git(repo, "rev-parse", "HEAD")
    assert base_b != default_head
    fresh = tmp_path / "fresh-checkout"
    git(repo, "worktree", "add", "--detach", str(fresh), base_b)
    fresh_bytes = (fresh / "included.txt").read_bytes()
    assert fresh_bytes == b"keep me\r\n"

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True,
            None,
            pattern.read_text(encoding="utf-8"),
        ),
    )
    commands, clones = record_cow_population(monkeypatch)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "attribute-rematerialize-after", base=base_b
    )
    try:
        assert reused.path == seat
        assert (seat / "included.txt").read_bytes() == fresh_bytes
        assert_clean_seat(seat, base_b)
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] == "cow"
        assert report["base_commit"] == base_b
        assert report["template_commit"] == base_a
        assert report["generation"] == first_report["generation"]
        assert any(destination == seat for _source, destination, _kind in clones)
        assert any(
            "read-tree" in args and "-m" in args and "-u" in args
            and base_a in args and base_b in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(reused)


def test_rename_between_template_and_base_stays_cow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    with seat_limit(1):
        repo, template_base, pattern = make_sparse_repo(tmp_path)
        config = write_pool_config(tmp_path, repo, pattern)
        _enable_seat_cow(config, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        goalflight_seat_cow.refresh_templates_to_head(repo)
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "rename-template-source", base=template_base
        )
        seat = first.path
        try:
            source_report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert source_report is not None and source_report["population"] == "cow"
        finally:
            finish_seat_holder(first)

        git(repo, "mv", "included.txt", "renamed.txt")
        git(repo, "commit", "-m", "rename a tracked path")
        renamed_base = git(repo, "rev-parse", "HEAD")
        (repo / "default-only.txt").write_text("advance default template\n", encoding="utf-8")
        git(repo, "add", "default-only.txt")
        git(repo, "commit", "-m", "advance default template")
        assert renamed_base != git(repo, "rev-parse", "HEAD")

        reused = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "rename-template-target", base=renamed_base
        )
        try:
            assert reused.path == seat
            assert_clean_seat(seat, renamed_base)
            assert not (seat / "included.txt").exists()
            assert (seat / "renamed.txt").read_text(encoding="utf-8") == "keep me\n"
            report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert report is not None
            assert report["population"] != "plain"
            assert report["population"] == "cow"
            assert report["operation"] == "remint-on-reuse"
            assert report["template_commit"] == template_base
        finally:
            finish_seat_holder(reused)


def test_reacquiring_cow_seat_at_same_base_skips_older_template_overlay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    with seat_limit(1):
        repo, template_base, pattern = make_sparse_repo(tmp_path)
        config = write_pool_config(tmp_path, repo, pattern)
        _enable_seat_cow(config, repo)
        payload = json.loads(config.read_text(encoding="utf-8"))
        payload["seat_cow_template_refresh_fraction"] = {str(repo): 1.0}
        config.write_text(json.dumps(payload), encoding="utf-8")
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        goalflight_seat_cow.refresh_templates_to_head(repo)
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "same-base-template-source", base=template_base
        )
        seat = first.path
        try:
            source_report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert source_report is not None and source_report["population"] == "cow"
        finally:
            finish_seat_holder(first)

        added = repo / "added-in-requested-base.txt"
        added.write_text("requested base content\n", encoding="utf-8")
        git(repo, "add", "added-in-requested-base.txt")
        git(repo, "commit", "-m", "add path at requested base")
        requested_base = git(repo, "rev-parse", "HEAD")
        (repo / "default-only.txt").write_text("advance default template\n", encoding="utf-8")
        git(repo, "add", "default-only.txt")
        git(repo, "commit", "-m", "advance default template")
        assert requested_base != git(repo, "rev-parse", "HEAD")

        changed = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "same-base-template-target", base=requested_base
        )
        try:
            assert changed.path == seat
            assert_clean_seat(seat, requested_base)
            assert (seat / added.name).read_text(encoding="utf-8") == "requested base content\n"
            changed_report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert changed_report is not None and changed_report["population"] == "cow"
            assert changed_report["template_commit"] == template_base
        finally:
            finish_seat_holder(changed)

        def fail_if_overlaid(*_args, **_kwargs):
            pytest.fail("same-base clean CoW reuse must not overlay an older template")

        monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", fail_if_overlaid)
        same_base = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "same-base-template-reacquire", base=requested_base
        )
        try:
            assert same_base.path == seat
            assert_clean_seat(seat, requested_base)
            assert (seat / added.name).read_text(encoding="utf-8") == "requested base content\n"
            report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert report is not None
            assert report["population"] != "plain"
            assert report["population"] == "cow"
            assert report["operation"] == "reuse"
        finally:
            finish_seat_holder(same_base)


def test_reused_cow_seat_remints_when_template_has_deleted_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    with seat_limit(1):
        repo, _base, pattern = make_sparse_repo(tmp_path)
        (repo / "padding.bin").write_bytes(b"p" * 1_048_576)
        (repo / "template-extra.txt").write_text("template path\n", encoding="utf-8")
        git(repo, "add", "padding.bin", "template-extra.txt")
        git(repo, "commit", "-m", "add template path")
        template_base = git(repo, "rev-parse", "HEAD")
        config = write_pool_config(tmp_path, repo, pattern)
        _enable_seat_cow(config, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        goalflight_seat_cow.refresh_templates_to_head(repo)

        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "delete-template-source", base=template_base
        )
        seat = first.path
        source_report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert source_report is not None and source_report["population"] == "cow"
        finish_seat_holder(first)

        git(repo, "rm", "template-extra.txt")
        git(repo, "commit", "-m", "delete template path")
        deleted_base = git(repo, "rev-parse", "HEAD")
        commands, _clones = record_cow_population(monkeypatch)
        reused = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "delete-template-first-reuse", base=deleted_base
        )
        try:
            assert reused.path == seat
            assert_clean_seat(seat, deleted_base)
            assert not (seat / "template-extra.txt").exists()
            report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert report is not None
            assert report["population"] != "plain"
            assert report["population"] == "cow"
            assert report["operation"] == "remint-on-reuse"
            assert report["template_commit"] == template_base
            assert any(
                "read-tree" in args and "-m" in args and "-u" in args
                and template_base in args and deleted_base in args
                for _cwd, args in commands
            )
            assert_no_full_checkout(commands)
        finally:
            finish_seat_holder(reused)


def test_template_extra_at_target_path_is_rejected_before_forced_reset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, _base, pattern = make_sparse_repo(tmp_path)
    (repo / "padding.bin").write_bytes(b"p" * 1_048_576)
    git(repo, "add", "padding.bin")
    git(repo, "commit", "-m", "add template padding")
    base_a = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "template-collision-source", base=base_a
    )
    seat = first.path
    source_report = goalflight_seat_cow.read_seat_cow_report(seat)
    assert source_report is not None and source_report["population"] == "cow"
    payload = goalflight_seat_cow.generation_payload(
        repo, source_report["profile_digest"], source_report["generation"]
    )
    finish_seat_holder(first)

    new_tracked = repo / "new-tracked.txt"
    new_tracked.write_text("target content\n", encoding="utf-8")
    git(repo, "add", "new-tracked.txt")
    git(repo, "commit", "-m", "track previously extra template path")
    target = git(repo, "rev-parse", "HEAD")
    (payload / "new-tracked.txt").write_text("contaminated template\n", encoding="utf-8")

    commands, _clones = record_cow_population(monkeypatch)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "template-collision-target", base=target
        )
    )
    assert "new-tracked.txt" in str(failure)
    assert (payload / "new-tracked.txt").read_text(encoding="utf-8") == (
        "contaminated template\n"
    )
    assert_no_full_checkout(commands)


def test_cow_only_refuses_disappearing_template(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    with seat_limit(1):
        repo, template_base, pattern = make_sparse_repo(tmp_path)
        config = write_pool_config(tmp_path, repo, pattern)
        _enable_seat_cow(config, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
        goalflight_seat_cow.refresh_templates_to_head(repo)
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "publication-race-source", base=template_base
        )
        seat = first.path
        try:
            first_report = goalflight_seat_cow.read_seat_cow_report(seat)
            assert first_report is not None and first_report["population"] == "cow"
        finally:
            finish_seat_holder(first)

        (repo / "publication-target.txt").write_text("target only\n", encoding="utf-8")
        git(repo, "add", "publication-target.txt")
        git(repo, "commit", "-m", "advance publication target")
        target = git(repo, "rev-parse", "HEAD")
        set_remint_cow_flag(monkeypatch, tmp_path, enabled=True)
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_cow_prepare_outside_locks",
            lambda *_args, **_kwargs: (
                True,
                None,
                pattern.read_text(encoding="utf-8"),
            ),
        )
        opened_bases = []

        def missing_generation(_repo, *, base_commit, **kwargs):
            opened_bases.append(base_commit)
            return None

        monkeypatch.setattr(
            goalflight_seat_cow, "open_usable_generation", missing_generation
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="retryable CoW",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "publication-race-target", base=target
            )

        assert opened_bases == [target]
        assert_clean_seat(seat, template_base)
        assert git(seat, "rev-parse", "HEAD") == template_base
        assert not (seat / "publication-target.txt").exists()
        report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert report is not None
        assert report["population"] != "plain"
        assert report["population"] == "cow"


def test_template_build_over_ceiling_falls_back_without_blocking_dispatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    common_dir = Path(
        git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_git_common_dir",
        lambda *_args, **_kwargs: common_dir,
    )
    monkeypatch.setattr(
        goalflight_seat_cow,
        "clonefile_support",
        lambda _path: (True, None, "apfs"),
    )
    monkeypatch.setattr(goalflight_seat_cow, "_TEMPLATE_BUILD_BASE_TIMEOUT_S", 0.05)
    monkeypatch.setattr(goalflight_seat_cow, "_TEMPLATE_BUILD_MAX_TIMEOUT_S", 0.05)
    monkeypatch.setattr(
        goalflight_seat_cow, "_TEMPLATE_BUILD_PATH_PROBE_TIMEOUT_S", 0.25
    )
    real_git_bytes = goalflight_seat_cow._git_bytes
    real_git_out = goalflight_seat_cow._git_out
    timeout_stage_budgets: list[float] = []

    def fast_size_probe(cwd: Path, *args: str, **kwargs):
        if args and args[0] == "ls-tree":
            return subprocess.CompletedProcess(
                ["git", *args], 0, b"tracked.txt\0", b""
            )
        return real_git_bytes(cwd, *args, **kwargs)

    def slow_checkout(cwd: Path, *args: str, deadline=None, **kwargs):
        if "checkout-index" in args:
            assert deadline is not None
            remaining = max(0.0, deadline - time.monotonic())
            timeout_stage_budgets.append(remaining)
            time.sleep(max(0.0, deadline - time.monotonic()))
            raise subprocess.TimeoutExpired(["git", *args], remaining)
        if "read-tree" in args or "sparse-checkout" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "", "")
        return real_git_out(cwd, *args, deadline=deadline, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "_git_bytes", fast_size_probe)
    monkeypatch.setattr(goalflight_seat_cow, "_checkout_context", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(goalflight_seat_cow, "_git_out", slow_checkout)
    with pytest.raises(goalflight_seat_cow.CowFallback, match="timed out"):
        goalflight_seat_cow.refresh_templates_to_head(repo)
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "template-ceiling", base=base
    )
    try:
        report = goalflight_seat_cow.read_seat_cow_report(lease.path)
        assert len(timeout_stage_budgets) == 1
        assert 0.0 <= timeout_stage_budgets[0] <= 0.05
        assert report is not None
        assert report["population"] == "plain"
        assert report["retryable"] is True
        assert report["reason"].startswith("no-template")
    finally:
        finish_seat_holder(lease)


def test_non_cow_changed_base_reuse_does_not_create_a_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "plain-before", base=initial_base
    )
    seat = first.path
    finish_seat_holder(first)

    (repo / "included.txt").write_text("plain target\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance plain target")
    base = git(repo, "rev-parse", "HEAD")

    def no_remint(*_args, **_kwargs):
        pytest.fail("non-CoW reuse must retain the existing checkout")

    monkeypatch.setattr(goalflight_worktree_pool, "_create_seat_worktree", no_remint)
    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "plain-after", base=base
    )
    try:
        assert reused.path == seat
        assert_clean_seat(seat, base)
        assert goalflight_seat_cow.read_seat_cow_report(seat) is None
    finally:
        finish_seat_holder(reused)


def test_fresh_reset_stashes_ignored_collision_with_new_tracked_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _initial_base, pattern = make_sparse_repo(tmp_path)
    (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "ignore collision fixture")
    initial_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "collision-before", base=initial_base
    )
    seat = first.path
    assert goalflight_worktree_pool.seat_cow_enabled(repo) is False
    assert goalflight_seat_cow.read_seat_cow_report(seat) is None
    (seat / "collision.ignored").write_text("preserve ignored bytes\n")
    finish_seat_holder(first)

    (repo / "collision.ignored").write_text("tracked target\n")
    git(repo, "add", "-f", "collision.ignored")
    git(repo, "commit", "-m", "add ignored collision target")
    base = git(repo, "rev-parse", "HEAD")
    _enable_seat_cow(config, repo)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, pattern.read_text(encoding="utf-8")),
    )

    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "collision-after", base=base
    )
    try:
        assert reused.path == seat
        stash = _seat_payload_stash(seat, "collision-before")
        assert (stash / "payload" / "collision.ignored").read_text() == (
            "preserve ignored bytes\n"
        )
        assert (seat / "collision.ignored").read_text() == "tracked target\n"
        assert git(seat, "rev-parse", "HEAD") == base
    finally:
        finish_seat_holder(reused)


def test_dirty_sparse_seat_is_quarantined_and_stays_sparse(
    tmp_path: Path, monkeypatch
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-old")
    (abandoned.path / "included.txt").write_text("abandoned edit\n", encoding="utf-8")
    finish_seat_holder(abandoned)

    with goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-next") as reused:
        assert reused.path.name == "s-1"
        assert_clean_seat(reused.path, base)
        assert (reused.path / "included.txt").read_text(encoding="utf-8") == "keep me\n"
        assert not (reused.path / "docs-private" / "build" / "remote-pytest").exists()
        assert (
            git(reused.path, "config", "--worktree", "--bool", "--get", "core.sparseCheckout")
            == "true"
        )
        branches = git(
            repo,
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/goalflight/quarantine/",
        ).splitlines()
        assert len(branches) == 1
        assert git(repo, "show", f"{branches[0]}:included.txt") == "abandoned edit"


def test_sparse_excluded_tracked_edit_is_preserved_in_quarantine(
    tmp_path: Path, monkeypatch
) -> None:
    repo, base, pattern = make_sparse_quarantine_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-hidden")
    hidden = abandoned.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt"
    hidden.parent.mkdir(parents=True, exist_ok=True)
    hidden.write_text("hidden edit\n", encoding="utf-8")
    (abandoned.path / "included.txt").write_text("ordinary edit\n", encoding="utf-8")
    finish_seat_holder(abandoned)

    with goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-hidden-next") as reused:
        assert_clean_seat(reused.path, base)
        assert not hidden.exists()
        branches = git(
            repo,
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/goalflight/quarantine/",
        ).splitlines()
        assert len(branches) == 1
        branch = branches[0]
        assert git(repo, "show", f"{branch}:docs-private/build/remote-pytest/evidence.txt") == (
            "hidden edit"
        )
        assert git(repo, "show", f"{branch}:docs-private/build/remote-pytest/other.txt") == (
            "untouched evidence"
        )
        assert git(repo, "show", f"{branch}:included.txt") == "ordinary edit"


def test_sparse_excluded_untracked_file_is_quarantined(
    tmp_path: Path, monkeypatch
) -> None:
    repo, base, pattern = make_sparse_quarantine_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-untracked")
    artifact = abandoned.path / "docs-private" / "build" / "remote-pytest" / "new-artifact.txt"
    artifact.parent.mkdir(parents=True, exist_ok=True)
    artifact.write_text("new artifact\n", encoding="utf-8")
    finish_seat_holder(abandoned)

    with goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-untracked-next") as reused:
        assert_clean_seat(reused.path, base)
        assert not artifact.exists()
        assert reused.quarantine_branch is None
        stash = _seat_payload_stash(reused.path, "sparse-untracked")
        assert (stash / "payload" / "docs-private" / "build" / "remote-pytest" / "new-artifact.txt").read_text(
            encoding="utf-8"
        ) == (
            "new artifact\n"
        )


def test_sparse_quarantine_content_mismatch_retains_seat(
    tmp_path: Path, monkeypatch
) -> None:
    repo, _base, pattern = make_sparse_quarantine_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-mismatch")
    edited = abandoned.path / "included.txt"
    edited.write_text("before staging\n", encoding="utf-8")
    finish_seat_holder(abandoned)
    real_git = goalflight_worktree_pool._git

    def inject_mismatch(cwd: Path, *args: str, **kwargs: object) -> str:
        result = real_git(cwd, *args, **kwargs)
        if cwd.resolve() == abandoned.path.resolve() and args == (
            "add",
            "--sparse",
            "-A",
            "--",
            ".",
        ):
            edited.write_text("after staging\n", encoding="utf-8")
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", inject_mismatch)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="does not match worktree path",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-mismatch-next")
    assert edited.read_text(encoding="utf-8") == "after staging\n"
    assert git(
        repo,
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/goalflight/quarantine/",
    ) == ""


def test_sparse_quarantine_recreated_deleted_path_retains_seat(
    tmp_path: Path, monkeypatch
) -> None:
    repo, _base, pattern = make_sparse_quarantine_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-recreated")
    edited = abandoned.path / "included.txt"
    edited.unlink()
    finish_seat_holder(abandoned)
    real_git = goalflight_worktree_pool._git

    def inject_recreated_path(cwd: Path, *args: str, **kwargs: object) -> str:
        result = real_git(cwd, *args, **kwargs)
        if cwd.resolve() == abandoned.path.resolve() and args == (
            "add",
            "--sparse",
            "-A",
            "--",
            ".",
        ):
            edited.write_text("recreated edit\n", encoding="utf-8")
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", inject_recreated_path)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="does not match worktree path",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-recreated-next")
    assert edited.read_text(encoding="utf-8") == "recreated edit\n"
    assert git(
        repo,
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/goalflight/quarantine/",
    ) == ""


def test_sparse_quarantine_recreated_rename_source_retains_seat(
    tmp_path: Path, monkeypatch
) -> None:
    repo, _base, pattern = make_sparse_quarantine_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-rename")
    original = abandoned.path / "included.txt"
    renamed = abandoned.path / "renamed.txt"
    git(abandoned.path, "mv", "included.txt", "renamed.txt")
    finish_seat_holder(abandoned)
    real_git = goalflight_worktree_pool._git

    def inject_rename_source(cwd: Path, *args: str, **kwargs: object) -> str:
        result = real_git(cwd, *args, **kwargs)
        if cwd.resolve() == abandoned.path.resolve() and args == (
            "add",
            "--sparse",
            "-A",
            "--",
            ".",
        ):
            original.write_text("recreated source\n", encoding="utf-8")
        return result

    monkeypatch.setattr(goalflight_worktree_pool, "_git", inject_rename_source)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match="does not match worktree path",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-rename-next")
    assert original.read_text(encoding="utf-8") == "recreated source\n"
    assert renamed.read_text(encoding="utf-8") == "keep me\n"
    assert git(
        repo,
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/goalflight/quarantine/",
    ) == ""


def test_sparse_skip_worktree_path_present_retains_seat(
    tmp_path: Path, monkeypatch
) -> None:
    repo, _base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-present")
    hidden = abandoned.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt"
    hidden.parent.mkdir(parents=True, exist_ok=True)
    hidden.write_text("hidden edit\n", encoding="utf-8")
    (abandoned.path / "included.txt").write_text("ordinary edit\n", encoding="utf-8")
    real_git_nul = goalflight_worktree_pool._git_nul

    def preserve_present_skip_worktree(cwd: Path, *args: str, **kwargs: object) -> str:
        listing = real_git_nul(cwd, *args, **kwargs)
        if args[:3] != ("ls-files", "-v", "-z"):
            return listing
        normal = "H docs-private/build/remote-pytest/evidence.txt\0"
        assert normal in listing
        return listing.replace(normal, "S docs-private/build/remote-pytest/evidence.txt\0", 1)

    monkeypatch.setattr(goalflight_worktree_pool, "_git_nul", preserve_present_skip_worktree)
    finish_seat_holder(abandoned)

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatResetRefused, match="hidden index entry"):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-present-next")
    assert hidden.read_text(encoding="utf-8") == "hidden edit\n"


def test_sparse_lowercase_index_tag_retains_seat(tmp_path: Path, monkeypatch) -> None:
    repo, _base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-lowercase")
    (abandoned.path / "included.txt").write_text("hidden edit\n", encoding="utf-8")
    git(abandoned.path, "update-index", "--assume-unchanged", "included.txt")
    (abandoned.path / "tracked.txt").write_text("ordinary edit\n", encoding="utf-8")
    finish_seat_holder(abandoned)

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatResetRefused, match="hidden index entry"):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-lowercase-next")


def test_sparse_skip_worktree_without_sparse_config_retains_seat(
    tmp_path: Path, monkeypatch
) -> None:
    repo, _base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-disabled")
    git(abandoned.path, "config", "--worktree", "core.sparseCheckout", "false")
    (abandoned.path / "included.txt").write_text("ordinary edit\n", encoding="utf-8")
    finish_seat_holder(abandoned)

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatResetRefused, match="hidden index entry"):
        goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-disabled-next")


def test_unconfigured_repo_keeps_full_new_seat(tmp_path: Path, monkeypatch) -> None:
    repo, base, _pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "full-create")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt").is_file()
    finally:
        lease.release()


@pytest.mark.parametrize(
    "precondition", ["worktree_config_false", "core_worktree", "core_bare_true"]
)
def test_sparse_precondition_falls_back_without_shared_config_change(
    tmp_path: Path, monkeypatch, precondition: str
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    if precondition == "worktree_config_false":
        git(repo, "config", "extensions.worktreeConfig", "false")
    elif precondition == "core_worktree":
        git(repo, "config", "core.worktree", str(repo))
    common_dir = Path(git(repo, "rev-parse", "--git-common-dir"))
    common_config = (common_dir if common_dir.is_absolute() else repo / common_dir) / "config"
    before = common_config.read_bytes()
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    if precondition == "core_bare_true":
        real_git_proc = goalflight_worktree_pool._git_proc

        def report_bare_true(
            cwd: Path, *args: str, **kwargs: object
        ) -> subprocess.CompletedProcess[str] | None:
            if args == (
                "config",
                "--file",
                str(common_config),
                "--bool",
                "--get",
                "core.bare",
            ):
                return subprocess.CompletedProcess(["git", *args], 0, "true\n", "")
            return real_git_proc(cwd, *args, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", report_bare_true)

    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, f"precondition-{precondition}")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt").is_file()
    finally:
        lease.release()
    assert common_config.read_bytes() == before


def test_sparse_setup_failure_restores_full_clean_seat(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    real_git = goalflight_worktree_pool._git

    def fail_sparse_setup(cwd: Path, *args: str, **kwargs):
        if args[:3] == ("sparse-checkout", "set", "--no-cone"):
            raise goalflight_worktree_pool.WorktreeSeatError("injected sparse failure")
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_sparse_setup)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-failure")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt").is_file()
    finally:
        lease.release()
    assert "restored full seat" in capsys.readouterr().err


@pytest.mark.parametrize(
    "pattern_text",
    [
        "",
        "/*\n!tracked.txt\n!included.txt\n!/docs-private/\n",
    ],
)
def test_sparse_degenerate_pattern_falls_back_to_full_seat(
    tmp_path: Path, monkeypatch, pattern_text: str
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    pattern.write_text(pattern_text, encoding="utf-8")
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)

    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-degenerate")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "tracked.txt").is_file()
        assert (lease.path / "included.txt").is_file()
        assert (lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt").is_file()
    finally:
        lease.release()


def test_sparse_rollback_ignores_stale_cleanup_error_after_full_verification(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    repo, base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    real_git = goalflight_worktree_pool._git
    real_git_proc = goalflight_worktree_pool._git_proc
    failed_sparse_checkout = False

    def fail_sparse_checkout(cwd: Path, *args: str, **kwargs: object) -> str:
        nonlocal failed_sparse_checkout
        if (
            not failed_sparse_checkout
            and args[:3] == ("-c", "submodule.recurse=false", "checkout")
        ):
            failed_sparse_checkout = True
            disabled = real_git_proc(cwd, "sparse-checkout", "disable")
            assert disabled is not None and disabled.returncode == 0
            raise goalflight_worktree_pool.WorktreeSeatError("injected checkout failure")
        return real_git(cwd, *args, **kwargs)

    def fail_sparse_cleanup(
        cwd: Path, *args: str, **kwargs: object
    ) -> subprocess.CompletedProcess[str] | None:
        if args[:2] == ("sparse-checkout", "disable"):
            return subprocess.CompletedProcess(["git", *args], 1, "", "disable failed")
        if args[:4] == ("config", "--worktree", "--unset", "core.sparseCheckout"):
            return subprocess.CompletedProcess(["git", *args], 1, "", "unset failed")
        return real_git_proc(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_sparse_checkout)
    monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", fail_sparse_cleanup)
    lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "sparse-rollback")
    try:
        assert_clean_seat(lease.path, base)
        assert (lease.path / "docs-private" / "build" / "remote-pytest" / "evidence.txt").is_file()
    finally:
        lease.release()
    assert "restored full seat" in capsys.readouterr().err


def pooled_worktrees(repo: Path) -> list[Path]:
    root = repo.resolve() / "worktrees"
    if not root.is_dir():
        return []
    return sorted(
        path
        for path in root.rglob("*")
        if path.is_dir() and goalflight_worktree_pool.is_pool_seat_path(path)
    )


def start_seat_holder(repo: Path, dispatch_id: str) -> tuple[subprocess.Popen[str], Path]:
    child_code = "\n".join(
        [
            "import signal, sys",
            f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
            "from pathlib import Path",
            "import goalflight_worktree_pool as pool",
            "lease = pool.acquire_worktree_seat(Path(sys.argv[1]), sys.argv[2])",
            "print(lease.path, flush=True)",
            "signal.pause()",
        ]
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(repo), dispatch_id],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=os.environ.copy(),
    )
    assert proc.stdout is not None
    held_path_text = proc.stdout.readline().strip()
    if not held_path_text:
        assert proc.stderr is not None
        raise AssertionError(
            f"holder {dispatch_id} failed before acquire: {proc.stderr.read()}"
        )
    return proc, Path(held_path_text)


def test_hard_ceiling_is_lazy_and_reuses_seats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_COMPLETE_RETENTION_GRACE_S", "0")
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))

        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "dispatch-one")
        assert_true("first seat name", first.path.name == "s-1")
        assert_true("one lazy checkout", [p.name for p in pooled_worktrees(repo)] == ["s-1"])

        second = goalflight_worktree_pool.acquire_worktree_seat(repo, "dispatch-two")
        assert_true("second seat name", second.path.name == "s-2")
        assert_true("distinct concurrent seats", first.path != second.path)
        assert_true(
            "pool grows with concurrency",
            [p.name for p in pooled_worktrees(repo)] == ["s-1", "s-2"],
        )

        try:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "dispatch-three")
        except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
            message = str(exc)
            assert_true(
                "ceiling names first occupant",
                "s-1" in message and "dispatch-one" in message,
            )
            assert_true(
                "ceiling names second occupant",
                "s-2" in message and "dispatch-two" in message,
            )
        else:
            raise AssertionError("third concurrent dispatch exceeded a two-seat ceiling")
        assert_true(
            "no seat N+1",
            not any(path.name == "s-3" for path in pooled_worktrees(repo)),
        )

        finish_seat_holder(first)
        finish_seat_holder(second)

        # Acceptance property: task count is unbounded but checkout count is not.
        # Three times N sequential dispatches must reuse the existing range.
        for index in range(6):
            lease = goalflight_worktree_pool.acquire_worktree_seat(
                repo, f"sequential-{index}"
            )
            assert_true("sequential reuse chooses existing seat", lease.path.name == "s-1")
            finish_seat_holder(lease)
            assert_true("sequential count stays bounded", len(pooled_worktrees(repo)) <= 2)
        assert_true(
            "ceiling remains exact",
            not any(path.name == "s-3" for path in pooled_worktrees(repo)),
        )


def test_process_concurrency_gets_distinct_seats_and_names_all_occupants() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        holders: list[subprocess.Popen[str]] = []
        try:
            first, first_path = start_seat_holder(repo, "process-one")
            holders.append(first)
            second, second_path = start_seat_holder(repo, "process-two")
            holders.append(second)
            assert_true("processes receive distinct seats", first_path != second_path)
            assert_true(
                "process concurrency fills exact range",
                {first_path.name, second_path.name} == {"s-1", "s-2"},
            )
            try:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "process-three")
            except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
                detail = str(exc)
                assert_true(
                    "failure names process one",
                    "s-1" in detail and "process-one" in detail,
                )
                assert_true(
                    "failure names process two",
                    "s-2" in detail and "process-two" in detail,
                )
            else:
                raise AssertionError("third process exceeded a two-seat ceiling")
            assert_true(
                "process pressure creates no s-3",
                not any(path.name == "s-3" for path in pooled_worktrees(repo)),
            )
        finally:
            for proc in holders:
                if proc.poll() is None:
                    os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)


def test_ledger_record_persists_lock_holder(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    dispatch_id = "ledger-lock-holder"
    args = SimpleNamespace(
        dispatch_id=dispatch_id,
        prompt_id=None,
        prompt_path=None,
        agent="codex",
        engine="codex",
        shape="bash",
        account="default",
        transport="dispatch",
        project_root=str(repo),
        controller_pid=None,
        controller_session_id=None,
        controller_label=None,
        claimant_pid=None,
        worker_pid=None,
        acp_session_id=None,
        logical_session_id=dispatch_id,
        lease_id=None,
        stdout_path=None,
        stderr_path=None,
        status_path=None,
        os_sandbox_json=None,
        state="complete",
        lock_holder="native",
        json=True,
    )

    with contextlib.redirect_stdout(io.StringIO()):
        assert goalflight_ledger.cmd_record(args) == 0

    assert goalflight_ledger.read_record(dispatch_id)["lock_holder"] == "native"


def test_more_concurrent_launchers_than_seats_claims_capacity_without_lock_stacking(
    tmp_path: Path,
) -> None:
    with seat_limit(2):
        repo = make_repo(tmp_path)
        # Serialize first creation of the shared admission and mutation locks;
        # this regression is about concurrent seat claims, not legacy lock
        # registry initialization.
        lock_root = goalflight_worktree_pool._seat_lock_root(repo)
        lock_root.mkdir(parents=True, exist_ok=True)
        for lock_name in ("allocation.lock", "worktree-mutation.lock"):
            lock_path = lock_root / lock_name
            fd = goalflight_worktree_pool._open_registered_lock(
                lock_path,
                goalflight_worktree_pool._lock_open_flags(),
                registry_root=goalflight_worktree_pool._git_common_dir(repo),
                allow_create=True,
                allow_unregistered=True,
            )
            os.close(fd)
        gate = tmp_path / "start-launchers"
        release = tmp_path / "release-launchers"
        workers: list[subprocess.Popen[str]] = []
        result_paths = [tmp_path / f"launcher-{index}.json" for index in range(3)]
        script = "\n".join(
            [
                "import fcntl, json, os, sys, time",
                "from pathlib import Path",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "import goalflight_worktree_pool as pool",
                f"gate = Path({str(gate)!r})",
                f"release = Path({str(release)!r})",
                "tracked = {}",
                "held = set()",
                "peak = 0",
                "real_open = pool._open_registered_lock",
                "real_fdopen = os.fdopen",
                "real_flock = fcntl.flock",
                "def open_registered(path, *args, **kwargs):",
                "    fd = real_open(path, *args, **kwargs)",
                "    path = Path(path)",
                "    if path.name.startswith('s-') and path.name.endswith('.lock'):",
                "        tracked[fd] = str(path)",
                "    return fd",
                "class TrackedFile:",
                "    def __init__(self, file, fd): self.file, self.fd = file, fd",
                "    def close(self):",
                "        try: self.file.close()",
                "        finally: held.discard(self.fd); tracked.pop(self.fd, None)",
                "    def __enter__(self): return self",
                "    def __exit__(self, *args): self.close()",
                "    def __getattr__(self, name): return getattr(self.file, name)",
                "def tracked_fdopen(fd, *args, **kwargs):",
                "    file = real_fdopen(fd, *args, **kwargs)",
                "    return TrackedFile(file, fd) if fd in tracked else file",
                "def tracked_flock(fd, operation):",
                "    global peak",
                "    result = real_flock(fd, operation)",
                "    if fd in tracked and operation & fcntl.LOCK_UN:",
                "        held.discard(fd)",
                "    elif fd in tracked and operation & fcntl.LOCK_EX:",
                "        held.add(fd)",
                "        peak = max(peak, len(held))",
                "    return result",
                "pool._open_registered_lock = open_registered",
                "pool.os.fdopen = tracked_fdopen",
                "pool.fcntl.flock = tracked_flock",
                "while not gate.exists(): time.sleep(0.01)",
                "try:",
                "    lease = pool.acquire_worktree_seat(Path(sys.argv[1]), sys.argv[2])",
                "    result = {'seat': lease.path.name, 'peak': peak}",
                "except pool.WorktreeSeatUnavailable as exc:",
                "    lease = None",
                "    result = {'error': str(exc), 'peak': peak}",
                "except BaseException as exc:",
                "    lease = None",
                "    result = {'exception': f'{type(exc).__name__}: {exc}', 'peak': peak}",
                "Path(sys.argv[3]).write_text(json.dumps(result), encoding='utf-8')",
                "if lease is not None:",
                "    while not release.exists(): time.sleep(0.01)",
                "    lease.release()",
            ]
        )
        try:
            for index, result_path in enumerate(result_paths):
                workers.append(
                    subprocess.Popen(
                        [
                            sys.executable,
                            "-c",
                            script,
                            str(repo),
                            f"parallel-launcher-{index}",
                            str(result_path),
                        ],
                        text=True,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        env=os.environ.copy(),
                    )
                )
            gate.touch()
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and not all(
                result_path.exists() for result_path in result_paths
            ):
                time.sleep(0.02)
            assert all(path.exists() for path in result_paths), "launchers did not finish admission"
            outcomes = [json.loads(path.read_text(encoding="utf-8")) for path in result_paths]
            assert all("exception" not in item for item in outcomes), outcomes
            assert sum("seat" in item for item in outcomes) == 2, outcomes
            assert {item["seat"] for item in outcomes if "seat" in item} == {"s-1", "s-2"}
            assert all(item["peak"] <= 1 for item in outcomes), outcomes
            release.touch()
            for proc in workers:
                proc.wait(timeout=30)
        finally:
            release.touch()
            for proc in workers:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=10)


def test_allocation_lock_is_free_during_capacity_census(tmp_path: Path) -> None:
    with seat_limit(2):
        repo = make_repo(tmp_path)
        entered = tmp_path / "census-entered"
        release = tmp_path / "release-census"
        result_path = tmp_path / "census-result.json"
        script = "\n".join(
            [
                "import json, sys, time",
                "from pathlib import Path",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "import goalflight_worktree_pool as pool",
                "original = pool._repo_clean_report",
                f"entered = Path({str(entered)!r})",
                f"release = Path({str(release)!r})",
                "def paused_clean_report(root):",
                "    entered.touch()",
                "    deadline = time.monotonic() + 20",
                "    while not release.exists() and time.monotonic() < deadline:",
                "        time.sleep(0.01)",
                "    return original(root)",
                "pool._repo_clean_report = paused_clean_report",
                "lease = pool.acquire_worktree_seat(Path(sys.argv[1]), sys.argv[2])",
                "Path(sys.argv[3]).write_text(json.dumps({'seat': lease.path.name}))",
                "lease.release()",
            ]
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", script, str(repo), "census-holder", str(result_path)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=os.environ.copy(),
        )
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and not entered.exists():
                if proc.poll() is not None:
                    break
                time.sleep(0.01)
            assert entered.exists(), "launcher did not enter the capacity census"

            allocation_path = goalflight_worktree_pool._seat_lock_root(repo) / "allocation.lock"
            with allocation_path.open("r+", encoding="utf-8") as handle:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    allocation_available = False
                else:
                    allocation_available = True
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            assert allocation_available, "capacity census still holds allocation.lock"
        finally:
            release.touch()
            if proc.poll() is None:
                try:
                    stdout, stderr = proc.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    stdout, stderr = proc.communicate(timeout=10)
                    raise AssertionError(
                        f"launcher did not leave the capacity census: {stdout}\n{stderr}"
                    )
            else:
                stdout, stderr = proc.communicate(timeout=10)
        assert proc.returncode == 0, f"{stdout}\n{stderr}"
        assert json.loads(result_path.read_text(encoding="utf-8")) == {"seat": "s-1"}


def test_allocation_lock_is_free_while_capacity_is_exhausted(tmp_path: Path) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "capacity-holder")
        entered = tmp_path / "capacity-report-entered"
        release = tmp_path / "release-capacity-report"
        result_path = tmp_path / "capacity-result.json"
        script = "\n".join(
            [
                "import json, sys, time",
                "from pathlib import Path",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "import goalflight_worktree_pool as pool",
                "original = pool._busy_worktree_message",
                f"entered = Path({str(entered)!r})",
                f"release = Path({str(release)!r})",
                "def paused_busy_message(*args, **kwargs):",
                "    entered.touch()",
                "    deadline = time.monotonic() + 20",
                "    while not release.exists() and time.monotonic() < deadline:",
                "        time.sleep(0.01)",
                "    return original(*args, **kwargs)",
                "pool._busy_worktree_message = paused_busy_message",
                "try:",
                "    pool.acquire_worktree_seat(Path(sys.argv[1]), sys.argv[2])",
                "except pool.WorktreeSeatUnavailable as exc:",
                "    result = {'error': str(exc)}",
                "else:",
                "    result = {'error': 'unexpected admission'}",
                "Path(sys.argv[3]).write_text(json.dumps(result), encoding='utf-8')",
            ]
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", script, str(repo), "capacity-waiter", str(result_path)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=os.environ.copy(),
        )
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and not entered.exists():
                if proc.poll() is not None:
                    break
                time.sleep(0.01)
            assert entered.exists(), "launcher did not reach the exhausted-capacity path"

            allocation_path = goalflight_worktree_pool._seat_lock_root(repo) / "allocation.lock"
            with allocation_path.open("r+", encoding="utf-8") as handle:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    allocation_available = False
                else:
                    allocation_available = True
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            assert allocation_available, "capacity exhaustion still holds allocation.lock"
        finally:
            release.touch()
            if proc.poll() is None:
                try:
                    stdout, stderr = proc.communicate(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    stdout, stderr = proc.communicate(timeout=10)
                    raise AssertionError(
                        f"launcher did not leave capacity reporting: {stdout}\n{stderr}"
                    )
            else:
                stdout, stderr = proc.communicate(timeout=10)
            holder.release()
        assert proc.returncode == 0, f"{stdout}\n{stderr}"
        result = json.loads(result_path.read_text(encoding="utf-8"))
        assert "1/1 worktrees busy" in result["error"], result


def test_mutation_lock_wait_holds_no_candidate_seat_lock(tmp_path: Path) -> None:
    with seat_limit(2):
        repo = make_repo(tmp_path)
        seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "mutation-seed")
        seat_path = seed.path
        occupancy_path = goalflight_worktree_pool.worktree_path_lock_path(seat_path)
        seed.release()
        record_finished_holder("mutation-seed", project_root=repo)
        git(repo, "worktree", "remove", "--force", str(seat_path))
        goalflight_worktree_pool._drop_occupancy_registration(
            occupancy_path,
            registry_root=goalflight_worktree_pool._git_common_dir(repo),
        )
        entered = tmp_path / "mutation-wait-entered"
        result_path = tmp_path / "mutation-result.json"
        script = "\n".join(
            [
                "import json, sys",
                "from contextlib import contextmanager",
                "from pathlib import Path",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "import goalflight_worktree_pool as pool",
                "real_hold = pool._hold_worktree_mutation_lock",
                f"entered = Path({str(entered)!r})",
                "@contextmanager",
                "def signal_then_hold(root, **kwargs):",
                "    entered.touch()",
                "    with real_hold(root, **kwargs) as release: yield release",
                "pool._hold_worktree_mutation_lock = signal_then_hold",
                "lease = pool.acquire_worktree_seat(Path(sys.argv[1]), sys.argv[2])",
                "Path(sys.argv[3]).write_text(json.dumps({'seat': lease.path.name}))",
                "lease.release()",
            ]
        )
        proc = None
        try:
            with goalflight_worktree_pool._hold_worktree_mutation_lock(repo):
                proc = subprocess.Popen(
                    [sys.executable, "-c", script, str(repo), "mutation-waiter", str(result_path)],
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=os.environ.copy(),
                )
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline and not entered.exists():
                    if proc.poll() is not None:
                        break
                    time.sleep(0.01)
                assert entered.exists(), "launcher did not reach the mutation-lock wait"

                seat_lock = goalflight_worktree_pool._seat_lock_root(repo) / "s-1.lock"
                with seat_lock.open("r+", encoding="utf-8") as handle:
                    try:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        candidate_available = False
                    else:
                        candidate_available = True
                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                assert candidate_available, (
                    "launcher holds s-1.lock while waiting for mutation.lock"
                )
            assert proc is not None
            stdout, stderr = proc.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            assert proc is not None
            proc.kill()
            stdout, stderr = proc.communicate(timeout=10)
            raise AssertionError(f"launcher did not finish admission: {stdout}\n{stderr}")
        finally:
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=10)
        assert proc is not None and proc.returncode == 0, f"{stdout}\n{stderr}"
        assert json.loads(result_path.read_text(encoding="utf-8")) == {"seat": "s-2"}


def test_dirty_seat_is_quarantined_then_reset_on_acquire() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "abandoned")
        (abandoned.path / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")
        (abandoned.path / "abandoned.txt").write_text("preserve me\n", encoding="utf-8")
        abandoned.release()
        _rewrite_seat_holder_as_dead(repo, abandoned.path.name, abandoned.dispatch_id)
        dead_identity = {"pid": 2147483647, "start_token": "exited-test-worker"}
        goalflight_ledger.write_record(
            {
                "dispatch_id": abandoned.dispatch_id,
                "state": "complete",
                "terminal_state": "complete",
                "worker_pid": dead_identity["pid"],
                "worker_identity": dead_identity,
                "worker_cwd": str(abandoned.path),
                "worktree_path": str(abandoned.path),
                "lock_holder": "native",
            }
        )
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(
                goalflight_worktree_pool,
                "_process_cwd_snapshot",
                lambda *, timeout_s: [],
            )
            reused = goalflight_worktree_pool.acquire_worktree_seat(repo, "next")
            try:
                assert_true("same seat reused", reused.path.name == "s-1")
                assert_true(
                    "tracked file reset to base",
                    (reused.path / "tracked.txt").read_text(encoding="utf-8") == "base\n",
                )
                assert_true("untracked file cleaned", not (reused.path / "abandoned.txt").exists())
                assert_true("seat clean after acquire", git(reused.path, "status", "--porcelain") == "")
                branches = git(
                    repo,
                    "for-each-ref",
                    "--format=%(refname:short)",
                    "refs/heads/goalflight/quarantine/",
                ).splitlines()
                assert_true("one visible quarantine branch", len(branches) == 1)
                branch = branches[0]
                assert_true("branch names seat", "s-1" in branch)
                assert "abandoned.txt" not in _tree_names(repo, branch)
                stash = _seat_payload_stash(reused.path, "abandoned")
                assert (stash / "payload" / "abandoned.txt").read_text(
                    encoding="utf-8"
                ) == "preserve me\n"
                assert_true(
                    "quarantine diff non-empty",
                    bool(git(repo, "diff", "--name-only", f"main..{branch}")),
                )
                assert_true(
                    "tracked edit preserved",
                    git(repo, "show", f"{branch}:tracked.txt") == "abandoned edit",
                )
            finally:
                reused.release()


def test_sigkill_releases_kernel_lease_without_cleanup() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        child_code = "\n".join(
            [
                "import os, signal, sys, time",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "from pathlib import Path",
                "import goalflight_worktree_pool as pool",
                "lease = pool.acquire_worktree_seat(Path(sys.argv[1]), 'killed-worker')",
                "print(lease.path, flush=True)",
                "signal.pause()",
            ]
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code, str(repo)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=os.environ.copy(),
        )
        try:
            assert proc.stdout is not None
            held_path = Path(proc.stdout.readline().strip())
            assert_true("child acquired seat", held_path.name == "s-1")
            try:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "blocked-worker")
            except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
                assert_true("live occupant diagnosed", "killed-worker" in str(exc))
            else:
                raise AssertionError("live child did not hold the kernel lease")

            identity = goalflight_compat.process_start_identity(proc.pid)
            assert identity is not None
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)

            record_finished_holder(
                "killed-worker", identity, state="worker_dead", project_root=repo
            )

            replacement = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "replacement-worker"
            )
            try:
                assert_true("killed worker frees same seat", replacement.path == held_path)
            finally:
                replacement.release()
        finally:
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)


def test_missing_status_file_uses_dead_ledger_identity_to_reuse_seat(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "missing-status-dead"
        )
        held_path = holder.path
        holder.release()
        status_path = tmp_path / "missing-status-dead.status.json"
        record_finished_holder(
            holder.dispatch_id,
            status_path=status_path,
            lock_holder="native",
            project_root=repo,
        )

        assert not status_path.exists()
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-missing-status-dead"
        )
        try:
            assert replacement.path == held_path
        finally:
            replacement.release()


def test_terminal_dead_observation_without_worker_identity_reuses_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "terminal-no-worker-identity"
        )
        held_path = holder.path
        holder.release()
        goalflight_ledger.write_record(
            {
                "dispatch_id": holder.dispatch_id,
                "state": "complete",
                "worker_still_alive": False,
            }
        )
        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
        )
        monkeypatch.setattr(
            goalflight_worktree_pool, "_seat_cwd_snapshot", lambda _path: []
        )

        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "reuse-terminal-no-worker-identity"
        )
        try:
            assert replacement.path == held_path
            assert replacement.reclaimed_dispatch_id == holder.dispatch_id
        finally:
            replacement.release()


def _seed_rowless_terminal_seat(
    root: Path,
    dispatch_id: str,
    *,
    start_token: str,
    acquired_at: str,
    pid: int | None = None,
) -> tuple[Path, Path]:
    repo = make_repo(root)
    holder = goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
    seat_path = holder.path
    (seat_path / "preserve-on-reclaim.txt").write_text("old work\n", encoding="utf-8")
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
        repo, seat_path.name
    )
    holder.release()
    with lock_path.open("r+", encoding="utf-8") as lock_file:
        metadata = goalflight_worktree_pool._lock_metadata(lock_file)
        metadata.update(pid=pid, start_token=start_token, acquired_at=acquired_at)
        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(json.dumps(metadata, sort_keys=True) + "\n")

    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(
        dispatch_id,
        owner_controller_label=metadata.get("controller_label"),
    )
    assert prepared.committed and prepared.value is not None
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="complete",
        observation={"terminal_state": "complete"},
    )
    assert terminal.committed
    assert goalflight_ledger.read_record(dispatch_id) is None
    return repo, seat_path


def test_preboot_terminal_journal_without_ledger_row_reclaims_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "_current_boot_time",
            lambda: 1_000.0,
        )
        repo, seat_path = _seed_rowless_terminal_seat(
            tmp_path,
            "preboot-terminal-rowless",
            start_token="darwin:900:10000",
            acquired_at=dt.datetime.fromtimestamp(
                900, tz=dt.timezone.utc
            ).isoformat(),
        )
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "preboot-terminal-replacement"
        )
        try:
            assert replacement.path == seat_path
            assert replacement.reclaimed_dispatch_id == "preboot-terminal-rowless"
            assert replacement.keep_ref
            assert replacement.quarantine_branch is None
            stash = _seat_payload_stash(seat_path, "preboot-terminal-rowless")
            assert (stash / "payload" / "preserve-on-reclaim.txt").read_text(
                encoding="utf-8"
            ) == "old work\n"
        finally:
            replacement.release()


@pytest.mark.parametrize(
    ("start_token", "acquired_at"),
    [
        (
            "darwin:1100:0",
            dt.datetime.fromtimestamp(900, tz=dt.timezone.utc).isoformat(),
        ),
        ("not-a-process-token", "not-a-timestamp"),
    ],
)
def test_rowless_terminal_holder_without_preboot_identity_stays_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    start_token: str,
    acquired_at: str,
) -> None:
    with seat_limit(1):
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "_current_boot_time",
            lambda: 1_000.0,
        )
        repo, seat_path = _seed_rowless_terminal_seat(
            tmp_path,
            "unknown-terminal-rowless",
            start_token=start_token,
            acquired_at=acquired_at,
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="identity_unknown",
        ) as exc:
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "unknown-terminal-replacement"
            )
        assert "identity_unknown" in str(exc.value)
        assert seat_path.exists()


def test_rowless_terminal_identity_within_clock_margin_stays_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "_current_boot_time",
            lambda: 1_000.0,
        )
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "process_identity_matches",
            lambda _pid, _token: None,
        )
        repo, seat_path = _seed_rowless_terminal_seat(
            tmp_path,
            "near-boot-terminal-rowless",
            start_token="darwin:970:0",
            acquired_at=dt.datetime.fromtimestamp(
                970, tz=dt.timezone.utc
            ).isoformat(),
            pid=2147483647,
        )

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="identity_unknown",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "near-boot-terminal-replacement"
            )
        assert seat_path.exists()


def test_preboot_rowless_lock_without_checkout_is_reclaimed_at_capacity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(2):
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "_current_boot_time",
            lambda: 1_000.0,
        )
        assert goalflight_compat.process_identity_matches(
            2147483647, "darwin:900:0"
        ) is False
        # Exercise the boot-time proof even though this synthetic PID is dead.
        monkeypatch.setattr(
            goalflight_worktree_pool.goalflight_compat,
            "process_identity_matches",
            lambda _pid, _token: None,
        )
        repo = make_repo(tmp_path)
        dispatch_id = "preboot-lock-only-terminal"
        lock_root = goalflight_worktree_pool._seat_lock_root(repo)
        lock_root.mkdir(parents=True)
        goalflight_worktree_pool._write_ring_hwm(lock_root, 1)
        lock_path = lock_root / "s-1.lock"
        lock_path.write_text(
            json.dumps(
                {
                    "seat": "s-1",
                    "worktree_id": "s-1",
                    "dispatch_id": dispatch_id,
                    "pid": 2147483647,
                    "start_token": "darwin:900:0",
                    "controller_label": None,
                    "acquired_at": dt.datetime.fromtimestamp(
                        900, tz=dt.timezone.utc
                    ).isoformat(),
                },
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
        journal = goalflight_journal.Journal.create(repo)
        prepared = journal.prepare_attempt(
            dispatch_id, owner_controller_label=None
        )
        assert prepared.committed and prepared.value is not None
        terminal = journal.commit_terminal(
            prepared.value.attempt_id,
            terminal_state="complete",
            observation={"terminal_state": "complete"},
        )
        assert terminal.committed

        filler = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "capacity-filler"
        )
        try:
            assert filler.path.name == "s-2"
            common_dir = goalflight_worktree_pool._git_common_dir(repo)
            seat_path = goalflight_worktree_pool.repository_worktree_root(repo) / "s-1"
            assert not seat_path.exists()
            assert not (common_dir / "worktrees" / "s-1").exists()
            assert goalflight_ledger.read_record(dispatch_id) is None
            assert lock_path == common_dir / "goalflight-worktree-seat-locks" / "s-1.lock"
            assert lock_path.is_file()

            replacement = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "preboot-lock-only-replacement"
            )
            try:
                assert replacement.path.name == "s-1"
                assert replacement.reclaimed_dispatch_id == dispatch_id
            finally:
                replacement.release()
        finally:
            filler.release()


@pytest.mark.parametrize(
    ("lock_identity_live", "use_current_identity", "worker_probe_unknown", "expected_reason"),
    [
        (False, False, False, "identity_unknown"),
        (True, True, False, "identity_live"),
        (None, False, False, "identity_unknown"),
        (False, False, True, "identity_unknown"),
    ],
)
def test_absent_seat_with_missing_ledger_needs_journal_owner_match(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lock_identity_live: bool | None,
    use_current_identity: bool,
    worker_probe_unknown: bool,
    expected_reason: str,
) -> None:
    """A terminal journal without a matching owner label cannot free an absent seat."""
    with seat_limit(1):
        repo = make_repo(tmp_path)
        dispatch_id = "prior-seat-holder"
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, dispatch_id
        )
        seat_path = holder.path
        holder.release()
        if use_current_identity:
            identity = goalflight_compat.process_start_identity(os.getpid())
            assert identity and identity.get("start_token")
        else:
            identity = {"pid": 2**30, "start_token": "prior-seat-generation"}

        seat_lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
            repo, seat_path.name
        )
        with seat_lock_path.open("r+", encoding="utf-8") as lock_file:
            metadata = goalflight_worktree_pool._lock_metadata(lock_file)
            metadata.update(pid=identity["pid"], start_token=identity["start_token"])
            lock_file.seek(0)
            lock_file.truncate()
            lock_file.write(json.dumps(metadata, sort_keys=True) + "\n")
        shutil.rmtree(seat_path)
        journal = goalflight_journal.Journal.create(repo)
        attempt = journal.prepare_attempt(
            dispatch_id,
            owner_controller_label=metadata.get("controller_label"),
        )
        assert attempt.committed and attempt.value is not None
        terminal = journal.commit_terminal(
            attempt.value.attempt_id,
            terminal_state="complete",
            observation={"terminal_state": "complete"},
        )
        assert terminal.committed
        assert goalflight_ledger.read_record(dispatch_id) is None
        assert not seat_path.exists()
        if not worker_probe_unknown:
            state, journal_owner, worker_liveness = (
                goalflight_worktree_pool._bounded_journal_attempt_evidence(
                    repo, dispatch_id
                )
            )
            assert state == goalflight_journal.ATTEMPT_TERMINAL
            assert journal_owner == metadata.get("controller_label")
            assert worker_liveness is None

        real_probe = goalflight_compat.process_identity_matches

        def probe(pid: int, token: str) -> bool | None:
            if pid == identity["pid"] and token == identity["start_token"]:
                return lock_identity_live
            return real_probe(pid, token)

        monkeypatch.setattr(
            goalflight_compat, "process_identity_matches", probe
        )
        if worker_probe_unknown:
            monkeypatch.setattr(
                goalflight_worktree_pool,
                "_bounded_journal_attempt_evidence",
                lambda *_args, **_kwargs: (
                    goalflight_journal.ATTEMPT_TERMINAL,
                    metadata.get("controller_label"),
                    "probe_unknown",
                    {},
                    None,
                ),
            )

        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_process_cwd_snapshot",
            lambda **_kwargs: [],
        )
        assert goalflight_worktree_holder_diagnostic.diagnose(repo) == 0
        diagnostic_rows = [
            json.loads(line)
            for line in capsys.readouterr().out.splitlines()
            if line.strip()
        ]
        assert len(diagnostic_rows) == 1
        diagnostic = diagnostic_rows[0]
        assert diagnostic["checkout_presence"] == "absent"
        assert diagnostic["cwd_census"] == "clear"
        assert diagnostic["proven_dead_owner_inputs"][
            "allow_missing_worker_identity"
        ] is True
        assert diagnostic["proven_dead_owner_inputs"]["journal_label"] is None
        assert diagnostic["proven_dead"] is False, (
            expected_reason,
            {
                key: diagnostic["proven_dead_owner_inputs"][key]
                for key in (
                    "lock_identity_live",
                    "journal_state",
                    "worker_identity_live",
                    "lock_label",
                    "journal_label",
                )
            },
        )
        assert diagnostic["reason"] == expected_reason
        assert diagnostic["full_rule_accepted"] is False
        if worker_probe_unknown:
            assert diagnostic["worker_identity_evidence"]["attribution"] == "probe_failed"
        else:
            assert diagnostic["worker_identity_evidence"]["attribution"] == "missing"

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match=expected_reason,
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "replacement-seat-holder"
            )
        assert not seat_path.exists()


def test_terminal_journal_worker_probe_error_is_not_missing_attribution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    dispatch_id = "terminal-worker-probe-error"
    journal = goalflight_journal.Journal.create(repo)
    prepared = journal.prepare_attempt(dispatch_id)
    assert prepared.committed and prepared.value is not None
    started = journal.start_attempt(
        prepared.value.attempt_id, prepared.value.launch_token
    )
    assert started.committed and started.value is not None
    running = journal.mark_attempt_running(
        prepared.value.attempt_id,
        prepared.value.launch_token,
        launch_epoch=started.value.launch_epoch,
        worker_instance={"pid": 12345, "start_token": "recorded-worker"},
    )
    assert running.committed
    terminal = journal.commit_terminal(
        prepared.value.attempt_id,
        terminal_state="failed",
        observation={"terminal_state": "failed"},
    )
    assert terminal.committed
    monkeypatch.setattr(
        goalflight_compat, "process_identity_matches", lambda *_args: None
    )

    state, _owner, worker_liveness = (
        goalflight_worktree_pool._bounded_journal_attempt_evidence(repo, dispatch_id)
    )
    assert state == goalflight_journal.ATTEMPT_TERMINAL
    assert worker_liveness == "probe_unknown"
    assert not goalflight_worktree_pool.proven_dead_owner(
        dispatch_id=dispatch_id,
        lock_dispatch_id=dispatch_id,
        journal_dispatch_id=dispatch_id,
        lock_identity_live=False,
        journal_state=state,
        worker_identity_live=worker_liveness,
        lock_label=None,
        journal_label=None,
        allow_missing_worker_identity=True,
    )


def test_missing_status_file_probes_and_blocks_live_ledger_identity(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "missing-status-live"
        )
        holder.release()
        identity = goalflight_compat.process_start_identity(os.getpid())
        assert identity and identity.get("start_token")
        status_path = tmp_path / "missing-status-live.status.json"
        goalflight_ledger.write_record(
            {
                "dispatch_id": holder.dispatch_id,
                "state": "complete",
                "worker_pid": os.getpid(),
                "worker_identity": identity,
                "status_path": str(status_path),
            }
        )

        _record, live = goalflight_worktree_pool._holder_record(holder.dispatch_id)
        assert live is True
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match=rf"worker_pid={os.getpid()}",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "must-not-reuse-live-holder"
            )


def test_malformed_status_file_terminal_unknown_identity_retains_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "malformed-status-holder"
        )
        holder.release()
        status_path = tmp_path / "malformed-status-holder.status.json"
        status_path.write_text("{malformed", encoding="utf-8")
        record_finished_holder(
            holder.dispatch_id,
            status_path=status_path,
            lock_holder="native",
            project_root=repo,
        )

        _record, live = goalflight_worktree_pool._holder_record(holder.dispatch_id)
        assert live is None
        census_calls = []

        def empty_census(**_kwargs):
            census_calls.append(True)
            return []

        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", empty_census
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "retain-malformed-status-holder"
            )
        assert census_calls == []
        assert git(holder.path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{holder.dispatch_id}"
        )


def test_terminal_unknown_identity_is_retained_when_seat_lock_is_free(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "terminal-unknown-free-lock"
        )
        held_path = holder.path
        holder.release()
        goalflight_ledger.write_record(
            {
                "dispatch_id": holder.dispatch_id,
                "state": "complete",
                "lock_holder": "native",
            }
        )

        census_calls = []

        def empty_census(**_kwargs):
            census_calls.append(True)
            return []

        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", empty_census
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "retain-terminal-unknown-free-lock"
            )
        assert census_calls == []
        assert git(held_path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{holder.dispatch_id}"
        )


def test_terminal_unknown_identity_is_retained_when_seat_lock_is_held(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "terminal-unknown-held-lock"
        )
        goalflight_ledger.write_record(
            {"dispatch_id": holder.dispatch_id, "state": "complete"}
        )

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="terminal-unknown-held-lock",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "retain-terminal-unknown-held-lock"
            )
        holder.release()


@pytest.mark.parametrize("lock_holder", ["wrapper", None, "unrecognized"])
def test_terminal_unknown_identity_legacy_holder_retains_without_cwd_census(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lock_holder: str | None,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"terminal-unknown-{lock_holder or 'missing'}"
        )
        held_path = holder.path
        holder.release()
        record = {"dispatch_id": holder.dispatch_id, "state": "complete"}
        if lock_holder is not None:
            record["lock_holder"] = lock_holder
        goalflight_ledger.write_record(record)

        census_calls = []

        def empty_census(**_kwargs):
            census_calls.append(True)
            return []

        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", empty_census
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "retain-legacy-unknown-lifetime-lock-holder"
            )
        assert census_calls == []
        assert git(held_path, "rev-parse", "--abbrev-ref", "HEAD") == (
            f"worktree/{holder.dispatch_id}"
        )


def test_pool_reclaims_unknown_holder_with_worker_exit_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "exited-group")
        finish_seat_holder(holder)
        goalflight_ledger.write_record({
            "dispatch_id": holder.dispatch_id,
            "state": "complete",
            "worker_identity": {"pid": 2147483647, "start_token": "exited-test-worker"},
            "worker_pgid": 2147483647,
        })
        monkeypatch.setattr(
            goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
        )
        monkeypatch.setattr(
            goalflight_worktree_pool, "_seat_cwd_snapshot", lambda _path: []
        )

        replacement = goalflight_worktree_pool.acquire_worktree_seat(repo, "group-reclaimer")
        try:
            assert replacement.path == holder.path
            assert replacement.reclaimed_dispatch_id == holder.dispatch_id
        finally:
            replacement.release()


def test_nonterminal_unknown_identity_is_retained_with_free_seat_lock(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "nonterminal-unknown-free-lock"
        )
        held_path = holder.path
        holder.release()
        goalflight_ledger.write_record(
            {"dispatch_id": holder.dispatch_id, "state": "running"}
        )

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="nonterminal-unknown-free-lock",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "retain-nonterminal-unknown-free-lock"
            )
        assert held_path.exists()


def test_running_prelaunch_failure_does_not_prove_terminal_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch_id = "running-prelaunch-failure"
    record = {
        "dispatch_id": dispatch_id,
        "state": "running",
        "prelaunch_failure": True,
    }
    monkeypatch.setattr(
        goalflight_worktree_pool, "_path_presence", lambda _path: "absent"
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_holder_record",
        lambda *_args, **_kwargs: (record, None),
    )

    with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
        goalflight_worktree_pool._validate_holder(
            tmp_path / "s-1", dispatch_id, project_root=tmp_path
        )


def test_no_ledger_uses_terminal_status_and_dead_launch_identity_to_reuse_seat(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "no-ledger-status-dead"
        )
        held_path = holder.path
        holder.release()
        assert goalflight_ledger.read_record(holder.dispatch_id) is None

        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(holder.dispatch_id)}.status.json"
        )
        status_path.parent.mkdir(parents=True, exist_ok=True)
        running_identity = goalflight_compat.process_start_identity(os.getpid())
        assert running_identity and running_identity.get("start_token")
        identity = {**running_identity, "pid": 2147483647}
        status_path.write_text(
            json.dumps(
                {
                    "dispatch_id": holder.dispatch_id,
                    "state": "blocked",
                    "worker_pid": identity["pid"],
                    "expected_worker_identity": identity,
                }
            ),
            encoding="utf-8",
        )
        _rewrite_seat_holder_as_dead(repo, held_path.name, holder.dispatch_id)

        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-no-ledger-status-dead"
        )
        try:
            assert replacement.path == held_path
        finally:
            replacement.release()


def test_no_ledger_status_still_blocks_a_live_launch_identity(tmp_path: Path) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "no-ledger-status-live"
        )
        holder.release()
        assert goalflight_ledger.read_record(holder.dispatch_id) is None

        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(holder.dispatch_id)}.status.json"
        )
        status_path.parent.mkdir(parents=True, exist_ok=True)
        identity = goalflight_compat.process_start_identity(os.getpid())
        assert identity and identity.get("start_token")
        status_path.write_text(
            json.dumps(
                {
                    "dispatch_id": holder.dispatch_id,
                    "state": "blocked",
                    "worker_pid": os.getpid(),
                    "worker_identity": identity,
                }
            ),
            encoding="utf-8",
        )

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match=rf"worker_pid={os.getpid()}",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "must-retain-no-ledger-status-live"
            )


@pytest.mark.parametrize(
    "evidence", ("foreign", "malformed", "malformed-token", "identityless")
)
def test_no_ledger_untrusted_status_evidence_retains_seat(
    tmp_path: Path, evidence: str
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"no-ledger-status-{evidence}"
        )
        holder.release()
        assert goalflight_ledger.read_record(holder.dispatch_id) is None

        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(holder.dispatch_id)}.status.json"
        )
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status = {
            "dispatch_id": holder.dispatch_id,
            "state": "blocked",
        }
        if evidence == "foreign":
            status["dispatch_id"] = "foreign-dispatch"
        elif evidence == "malformed":
            status_path.write_text("{malformed", encoding="utf-8")
        elif evidence == "malformed-token":
            status.update(
                {
                    "worker_pid": os.getpid(),
                    "expected_worker_identity": {
                        "pid": os.getpid(),
                        "start_token": "bogus",
                    },
                }
            )
        if evidence != "malformed":
            status_path.write_text(json.dumps(status), encoding="utf-8")

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match="worker identity unknown",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, f"must-retain-no-ledger-status-{evidence}"
            )


def test_no_ledger_and_no_status_retains_seat(tmp_path: Path) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "no-ledger-no-status"
        )
        holder.release()
        assert goalflight_ledger.read_record(holder.dispatch_id) is None

        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(holder.dispatch_id)}.status.json"
        )
        assert not status_path.exists()
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatUnavailable,
            match=r"journal=unreadable lock_pid=live",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "must-retain-no-ledger-no-status"
            )


def test_path_lock_sigkill_releases_without_cleanup() -> None:
    with tempfile.TemporaryDirectory() as td:
        tree = Path(td) / "tree"
        tree.mkdir()
        child_code = "\n".join(
            [
                "import os, signal, sys",
                f"sys.path.insert(0, {str(ROOT / 'scripts')!r})",
                "from pathlib import Path",
                "import goalflight_worktree_pool as pool",
                "lock = pool.try_acquire_worktree_path_lock(Path(sys.argv[1]), 'killed-path')",
                "print(lock.fileno(), flush=True)",
                "signal.pause()",
            ]
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code, str(tree)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=os.environ.copy(),
        )
        try:
            assert proc.stdout is not None
            held_fd = proc.stdout.readline().strip()
            assert_true("child acquired path lock", held_fd.isdigit())
            try:
                goalflight_worktree_pool.try_acquire_worktree_path_lock(
                    tree, "blocked-path"
                )
            except goalflight_worktree_pool.WorktreePathLockBusy as exc:
                assert_true("live occupant diagnosed", "killed-path" in str(exc))
            else:
                raise AssertionError("live child did not hold the path lock")

            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)
            replacement = goalflight_worktree_pool.try_acquire_worktree_path_lock(
                tree, "replacement-path"
            )
            replacement.release()
        finally:
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)


def test_path_locks_on_different_trees_do_not_serialize() -> None:
    with tempfile.TemporaryDirectory() as td:
        tree_a = Path(td) / "a"
        tree_b = Path(td) / "b"
        tree_a.mkdir()
        tree_b.mkdir()
        lock_a = goalflight_worktree_pool.try_acquire_worktree_path_lock(tree_a, "a")
        try:
            lock_b = goalflight_worktree_pool.try_acquire_worktree_path_lock(tree_b, "b")
            try:
                assert_true("distinct lock files", lock_a.path != lock_b.path)
            finally:
                lock_b.release()
        finally:
            lock_a.release()


def test_parent_release_keeps_inherited_worker_lease_until_worker_dies() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "inherited-worker")
        lock_fd = lease.fileno()
        child_code = "\n".join(
            [
                "import os, signal, sys",
                "os.fstat(int(sys.argv[1]))",
                "print('ready', flush=True)",
                "signal.pause()",
            ]
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code, str(lock_fd)],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=(lock_fd,),
        )
        try:
            assert proc.stdout is not None
            assert_true("worker inherited open lock fd", proc.stdout.readline().strip() == "ready")
            lease.release()
            try:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "premature-reuse")
            except goalflight_worktree_pool.WorktreeSeatUnavailable as exc:
                assert_true("inherited worker remains occupant", "inherited-worker" in str(exc))
            else:
                raise AssertionError("parent release unlocked a live inherited worker seat")

            identity = goalflight_compat.process_start_identity(proc.pid)
            assert identity is not None
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)
            record_finished_holder(
                "inherited-worker", identity, state="worker_dead", project_root=repo
            )
            replacement = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "after-inherited-worker-kill"
            )
            replacement.release()
        finally:
            lease.release()
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)


def test_default_seat_count_is_not_a_per_controller_cap() -> None:
    assert_true(
        "default is the documented checkout ceiling",
        goalflight_worktree_pool.DEFAULT_WORKTREE_SEATS == 15,
    )
    assert_true(
        "wt-1 basename matches the legacy worktree name pattern",
        goalflight_worktree_pool.is_pool_seat_path("/repo/worktrees/wt-1"),
    )
    assert_true(
        "s-1 basename matches the captive worktree name pattern",
        goalflight_worktree_pool.is_pool_seat_path("/repo/worktrees/ctrl/s-1"),
    )
    assert_true(
        "ad-hoc task tree is not a pool worktree name",
        not goalflight_worktree_pool.is_pool_seat_path("/repo/worktrees/t-353-live"),
    )


def test_new_repo_cap_precedes_deprecated_seat_alias() -> None:
    prior_new = os.environ.get(goalflight_worktree_pool.WORKTREES_PER_REPO_ENV)
    prior_old = os.environ.get(goalflight_worktree_pool.WORKTREE_SEATS_ENV)
    try:
        os.environ[goalflight_worktree_pool.WORKTREE_SEATS_ENV] = "3"
        os.environ[goalflight_worktree_pool.WORKTREES_PER_REPO_ENV] = "5"
        assert goalflight_worktree_pool.configured_worktree_seats() == 5
        os.environ.pop(goalflight_worktree_pool.WORKTREES_PER_REPO_ENV)
        assert goalflight_worktree_pool.configured_worktree_seats() == 3
    finally:
        if prior_new is None:
            os.environ.pop(goalflight_worktree_pool.WORKTREES_PER_REPO_ENV, None)
        else:
            os.environ[goalflight_worktree_pool.WORKTREES_PER_REPO_ENV] = prior_new
        if prior_old is None:
            os.environ.pop(goalflight_worktree_pool.WORKTREE_SEATS_ENV, None)
        else:
            os.environ[goalflight_worktree_pool.WORKTREE_SEATS_ENV] = prior_old


def test_branch_reader_accepts_new_and_legacy_prefixes() -> None:
    assert goalflight_worktree_pool.is_worktree_branch("worktree/example")
    assert goalflight_worktree_pool.is_worktree_branch("seat/example")
    assert not goalflight_worktree_pool.is_worktree_branch("feature/example")


def test_read_only_worktree_is_shared_by_commit() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        nested_fixture = repo / "src" / "worktrees" / "fixture.txt"
        nested_fixture.parent.mkdir(parents=True)
        nested_fixture.write_text("visible\n", encoding="utf-8")
        first_path, first_base = goalflight_worktree_pool.shared_read_only_worktree(repo)
        second_path, second_base = goalflight_worktree_pool.shared_read_only_worktree(repo)
        assert_true("same read-only path", first_path == second_path)
        assert_true("same read-only base", first_base == second_base)
        assert_true("read-only checkout is detached", git(first_path, "branch", "--show-current") == "")
        assert_true("read-only checkout is not an exclusive pool slot", not (repo / "worktrees" / "s-1").exists())
        exclude_path = Path(git(repo, "rev-parse", "--git-path", "info/exclude"))
        if not exclude_path.is_absolute():
            exclude_path = repo / exclude_path
        assert_true(
            "managed worktree root excluded once",
            exclude_path.read_text(encoding="utf-8").splitlines().count("/worktrees/") == 1,
        )
        assert_true(
            "nested project worktrees remain visible",
            "?? src/worktrees/fixture.txt" in git(
                repo, "status", "--porcelain", "--untracked-files=all",
            ),
        )


def test_read_only_worktree_uses_cow_template_and_is_shared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    (repo / "executable.sh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (repo / "executable.sh").chmod(0o755)
    (repo / "linked.txt").symlink_to("tracked.txt")
    (repo / "nested").mkdir()
    (repo / "nested" / ".gitattributes").write_text("*.txt text=auto\n", encoding="utf-8")
    (repo / "nested" / "nested.txt").write_text("nested bytes\n", encoding="utf-8")
    (repo / "template-only.txt").write_text("template payload\n", encoding="utf-8")
    git(repo, "add", "executable.sh", "linked.txt", "nested", "template-only.txt")
    template_gitlink = git(repo, "rev-parse", "HEAD")
    git(repo, "update-index", "--add", "--cacheinfo", f"160000,{template_gitlink},vendor")
    git(repo, "commit", "-m", "add read-only checkout fixtures")
    template_commit = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    enabled, reason, pattern = goalflight_worktree_pool._cow_prepare_outside_locks(
        repo, template_commit
    )
    assert enabled and reason is None and pattern is not None
    (repo / "template-only.txt").unlink()
    git(repo, "add", "-u", "template-only.txt")
    git(repo, "commit", "-m", "advance read-only base")
    base = git(repo, "rev-parse", "HEAD")
    reference = tmp_path / "plain-reference"
    plain_add = subprocess.run(
        ["git", "worktree", "add", "--detach", str(reference), base],
        cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    assert plain_add.returncode == 0, plain_add.stderr.decode()
    hooks = Path(git(repo, "rev-parse", "--git-path", "hooks"))
    if not hooks.is_absolute():
        hooks = repo / hooks
    hooks.mkdir(parents=True, exist_ok=True)
    hook_marker = tmp_path / "post-checkout-ran"
    post_checkout = hooks / "post-checkout"
    post_checkout.write_text(
        f"#!/bin/sh\nprintf ran > {str(hook_marker)!r}\n", encoding="utf-8"
    )
    post_checkout.chmod(0o755)

    clone_calls: list[tuple[Path, Path, str]] = []
    real_clone = goalflight_seat_cow.clone_tree_payload

    def record_clone(src: Path, dst: Path, **kwargs) -> str:
        result = real_clone(src, dst, **kwargs)
        clone_calls.append((src, dst, result))
        return result

    monkeypatch.setattr(goalflight_seat_cow, "clone_tree_payload", record_clone)
    first, first_base = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    report = goalflight_seat_cow.read_seat_cow_report(first)
    assert report is not None and report["population"] == "cow"
    assert report["operation"] == "read-only"
    assert first_base == base
    assert git(first, "rev-parse", "HEAD^{commit}") == base
    assert git(first, "branch", "--show-current") == ""
    assert git(first, "status", "--porcelain") == ""
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")
    assert not hook_marker.exists()
    assert git(first, "rev-parse", "HEAD^{tree}") == git(repo, "rev-parse", f"{base}^{{tree}}")
    assert (goalflight_seat_cow.generation_payload(
        repo, report["profile_digest"], report["generation"]
    ) / "template-only.txt").is_file()
    assert not (first / "template-only.txt").exists()

    def checkout_snapshot(root: Path) -> dict[str, tuple]:
        result = {".": ("dir", stat.S_IMODE(root.lstat().st_mode))}
        pending = [(root, Path("."))]
        while pending:
            directory, relative = pending.pop()
            if relative != Path("."):
                st = directory.lstat()
                result[relative.as_posix()] = ("dir", stat.S_IMODE(st.st_mode))
            for entry in os.scandir(directory):
                if relative == Path(".") and entry.name == ".git":
                    continue
                child = Path(entry.path)
                rel = relative / entry.name
                st = child.lstat()
                mode = stat.S_IMODE(st.st_mode)
                if stat.S_ISLNK(st.st_mode):
                    result[rel.as_posix()] = ("symlink", mode, os.readlink(child))
                elif stat.S_ISDIR(st.st_mode):
                    result[rel.as_posix()] = ("dir", mode)
                    pending.append((child, rel))
                elif stat.S_ISREG(st.st_mode):
                    result[rel.as_posix()] = ("file", mode, child.read_bytes())
                else:
                    result[rel.as_posix()] = ("other", mode)
        return result

    assert checkout_snapshot(first) == checkout_snapshot(reference)
    template_file = goalflight_seat_cow.generation_payload(
        repo, report["profile_digest"], report["generation"]
    ) / "tracked.txt"
    assert (template_file.parent, first, "clonefile") in clone_calls
    source_clone_id = goalflight_seat_cow._clone_id(template_file)
    checkout_clone_id = goalflight_seat_cow._clone_id(first / "tracked.txt")
    assert source_clone_id is not None and checkout_clone_id is not None
    assert checkout_clone_id == source_clone_id
    if sys.platform == "darwin":
        assert goalflight_seat_dedupe._private_bytes(template_file) == 0
        assert goalflight_seat_dedupe._private_bytes(first / "tracked.txt") == 0

    prime_calls = 0
    real_prime = goalflight_seat_cow.prime_sparse_worktree

    def count_prime(*args, **kwargs):
        nonlocal prime_calls
        prime_calls += 1
        return real_prime(*args, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", count_prime)
    second, second_base = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    assert second == first
    assert second_base == first_base
    assert prime_calls == 0


def test_read_only_cow_base_change_allocates_a_new_clonefile_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo = make_repo(tmp_path)
    (repo / "padding.bin").write_bytes(b"p" * 1_048_576)
    git(repo, "add", "padding.bin")
    git(repo, "commit", "-m", "add read-only sharing fixture")
    base_a = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    commands, clones = record_cow_population(monkeypatch)

    first, selected_a = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base_a, reap=False
    )
    first_report = goalflight_seat_cow.read_seat_cow_report(first)
    assert selected_a == base_a
    assert first_report is not None and first_report["population"] == "cow"
    first_clone_id = goalflight_seat_cow._clone_id(first / "tracked.txt")
    assert first_clone_id is not None

    (repo / "tracked.txt").write_text("target read-only bytes\n", encoding="utf-8")
    git(repo, "add", "tracked.txt")
    git(repo, "commit", "-m", "advance read-only CoW base")
    base_b = git(repo, "rev-parse", "HEAD")
    second, selected_b = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base_b, reap=False
    )

    assert second != first
    assert selected_b == base_b
    assert git(first, "rev-parse", "HEAD^{commit}") == base_a
    assert git(second, "rev-parse", "HEAD^{commit}") == base_b
    assert goalflight_seat_cow._clone_id(first / "tracked.txt") == first_clone_id
    second_report = goalflight_seat_cow.read_seat_cow_report(second)
    assert second_report is not None and second_report["population"] == "cow"
    assert second_report["generation"] == first_report["generation"]
    assert (second / "tracked.txt").read_bytes() == b"target read-only bytes\n"


def test_read_only_far_old_base_keeps_default_generation_and_moves_with_cow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo = make_repo(tmp_path)
    (repo / "padding.bin").write_bytes(b"p" * 1_048_576)
    changed = repo / "changed.bin"
    changed.write_bytes(b"old" * 100_000)
    git(repo, "add", "padding.bin", "changed.bin")
    git(repo, "commit", "-m", "older read-only base")
    older = git(repo, "rev-parse", "HEAD")
    changed.write_bytes(b"new" * 100_000)
    git(repo, "add", "changed.bin")
    git(repo, "commit", "-m", "newer read-only base")
    newer = git(repo, "rev-parse", "HEAD")

    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    commands, clones = record_cow_population(monkeypatch)
    older_path, selected_older = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=older, reap=False
    )

    assert selected_older == older
    assert git(older_path, "rev-parse", "HEAD^{commit}") == older
    assert git(older_path, "status", "--porcelain") == ""
    assert (older_path / "changed.bin").read_bytes() == b"old" * 100_000
    older_report = goalflight_seat_cow.read_seat_cow_report(older_path)
    assert older_report is not None and older_report["population"] == "cow"
    assert older_report["template_commit"] == newer
    assert older_report["base_commit"] == older
    profile = goalflight_seat_cow.profile_dir(
        repo, older_report["profile_digest"]
    )
    current_before = (profile / "current").read_text(encoding="utf-8").strip()
    newer_path, selected_newer = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=newer, reap=False
    )
    assert older_path != newer_path
    newer_report = goalflight_seat_cow.read_seat_cow_report(newer_path)
    assert selected_newer == newer
    assert newer_report is not None and newer_report["population"] == "cow"
    assert newer_report["template_commit"] == newer
    assert (profile / "current").read_text(encoding="utf-8").strip() == current_before
    assert any(destination == older_path for _source, destination, _kind in clones)
    assert any(
        "read-tree" in args and "-m" in args and "-u" in args
        and newer in args and older in args
        for _cwd, args in commands
    )
    assert_no_full_checkout(commands)


    template_payload = goalflight_seat_cow.generation_payload(
        repo, older_report["profile_digest"], older_report["generation"]
    )
    assert goalflight_seat_cow._clone_id(
        older_path / "padding.bin"
    ) == goalflight_seat_cow._clone_id(template_payload / "padding.bin")
    assert goalflight_seat_dedupe._private_bytes(
        older_path / "padding.bin"
    ) == 0
    changed_private = goalflight_seat_dedupe._private_bytes(
        older_path / "changed.bin"
    )
    changed_size = (older_path / "changed.bin").stat().st_size
    tree_bytes = sum(
        (template_payload / name).stat().st_size
        for name in ("padding.bin", "changed.bin", "tracked.txt")
    )
    assert abs(changed_private - changed_size) < 64 * 1024
    assert changed_private < tree_bytes // 2


def test_fresh_writer_at_non_template_sha_uses_clone_and_two_tree_move(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    repo, base_a, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_origin_default_head(repo, base_a)
    (repo / "included.txt").write_text("new template head\n", encoding="utf-8")
    git(repo, "add", "included.txt")
    git(repo, "commit", "-m", "advance default template head")
    base_b = git(repo, "rev-parse", "HEAD")
    set_origin_default_head(repo, base_b)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    commands, clones = record_cow_population(monkeypatch)
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "fresh-non-template-base", base=base_a
    )
    try:
        assert_clean_seat(lease.path, base_a)
        report = goalflight_seat_cow.read_seat_cow_report(lease.path)
        assert report is not None
        assert report["population"] == "cow"
        assert report["template_commit"] == base_b
        assert report["base_commit"] == base_a
        assert any(destination == lease.path for _source, destination, _kind in clones)
        assert any(
            "read-tree" in args and "-m" in args and "-u" in args
            and base_b in args and base_a in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)
    finally:
        finish_seat_holder(lease)


def test_read_only_template_timeout_is_backed_off_and_cleans_building(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    _enable_seat_cow(config, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.setattr(
        goalflight_seat_cow,
        "clonefile_support",
        lambda _path: (True, None, "apfs"),
    )
    build_attempts: list[str] = []

    def timeout_materialization(
        _project_root, payload, private, commit, _pattern, **_kwargs
    ):
        build_attempts.append(commit)
        payload.parent.mkdir(parents=True, exist_ok=True)
        payload.mkdir()
        private.mkdir()
        raise subprocess.TimeoutExpired(["git", "checkout-index", "--all"], 29.0)

    monkeypatch.setattr(
        goalflight_seat_cow, "_materialize_sparse_payload", timeout_materialization
    )
    with pytest.raises(goalflight_seat_cow.CowFallback, match="timed out"):
        goalflight_seat_cow.refresh_templates_to_head(repo)
    first, first_base = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    first_report = goalflight_seat_cow.read_seat_cow_report(first)
    assert first_base == base
    assert first_report is not None and first_report["population"] == "plain"
    assert first_report["retryable"] is True
    assert first_report["reason"].startswith("no-template")
    profile = goalflight_seat_cow.profile_dir(
        repo, goalflight_seat_cow.profile_digest("/*\n")
    )
    assert not (profile / "building").exists()
    assert goalflight_seat_cow._template_build_failure_path(profile, base).is_file()
    assert build_attempts == [base]


def test_read_only_cow_verification_fallback_retries_with_fresh_clone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)

    real_verify = goalflight_seat_cow._verify_checkout_config
    verification_calls = 0

    def fail_first_verification(*args, **kwargs):
        nonlocal verification_calls
        verification_calls += 1
        if verification_calls == 1:
            raise goalflight_seat_cow.CowFallback("injected-first-verification-failure")
        return real_verify(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_seat_cow, "_verify_checkout_config", fail_first_verification
    )
    commands, clones = record_cow_population(monkeypatch)
    path, selected = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    report = goalflight_seat_cow.read_seat_cow_report(path)
    assert selected == base
    assert report is not None and report["population"] == "cow"
    assert report["operation"] == "read-only"
    assert verification_calls == 2
    assert sum(destination == path for _source, destination, _kind in clones) == 2
    assert not any(
        "read-tree" in args and "-m" in args and "-u" in args and base in args
        for _cwd, args in commands
    )
    assert_no_full_checkout(commands)
    assert git(path, "rev-parse", "HEAD^{commit}") == base
    assert git(path, "branch", "--show-current") == ""
    assert git(path, "status", "--porcelain") == ""


def test_read_only_clone_unavailable_fails_without_plain_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, "filesystem-not-apfs", "/*\n"),
    )

    monkeypatch.setattr(
        goalflight_seat_cow,
        "clonefile_support",
        lambda _path: (False, "filesystem-not-apfs", "test"),
    )
    commands, _clones = record_cow_population(monkeypatch)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatUnavailable,
        match="CoW-only population failed",
    ) as caught:
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )
    assert caught.value.reason == "cow_required"
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    assert not path.exists()
    assert_no_full_checkout(commands)


@pytest.mark.parametrize(
    "failure_phase", ["after-add", "after-prime", "during-status", "before-unlock"]
)
def test_read_only_cow_interrupted_population_is_rolled_back_and_recreated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_phase: str
) -> None:
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_seat_cow.refresh_templates_to_head(repo)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(repo)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    partial = Path(goalflight_worktree_pool.read_only_worktree_root(repo)) / base[:16]
    marker = partial / "interrupted-population"
    real_prime = goalflight_seat_cow.prime_sparse_worktree
    real_git = goalflight_worktree_pool._git
    failed = False

    def fail_prime(*args, **kwargs):
        nonlocal failed
        if not failed and failure_phase == "after-add":
            failed = True
            partial.mkdir(parents=True, exist_ok=True)
            marker.write_text("partial", encoding="utf-8")
            raise OSError("interrupted after add")
        result = real_prime(*args, **kwargs)
        if not failed and failure_phase == "after-prime":
            failed = True
            marker.write_text("partial", encoding="utf-8")
            raise OSError("interrupted after prime")
        return result

    def fail_git(cwd: Path, *args: str, **kwargs):
        nonlocal failed
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if not failed and failure_phase == "before-unlock" and command[:2] == ("worktree", "unlock"):
            failed = True
            marker.write_text("partial", encoding="utf-8")
            raise OSError("interrupted before unlock")
        return real_git(cwd, *args, **kwargs)

    real_git_bytes = goalflight_seat_cow._git_bytes

    def fail_status(cwd: Path, *args, **kwargs):
        nonlocal failed
        if (
            not failed and failure_phase == "during-status"
            and cwd == partial and "status" in args and "--untracked-files=no" in args
        ):
            failed = True
            marker.write_text("partial", encoding="utf-8")
            raise OSError("interrupted during status")
        return real_git_bytes(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_seat_cow, "_git_bytes", fail_status)
    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", fail_prime)
    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_git)
    failure_type = (
        goalflight_worktree_pool.WorktreeSeatUnavailable
        if failure_phase == "during-status"
        else goalflight_worktree_pool.WorktreeReadOnlyLockTimeout
    )
    with pytest.raises(failure_type) as failure:
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )
    assert failed
    if failure_phase == "during-status":
        assert failure.value.reason == "cow_required"
        assert "CoW-only population failed" in str(failure.value)
    else:
        assert "rolled back" in str(failure.value)
    assert marker.is_file() is False
    assert not partial.exists()
    assert partial not in read_only_worktrees(repo)

    monkeypatch.setattr(goalflight_seat_cow, "prime_sparse_worktree", real_prime)
    monkeypatch.setattr(goalflight_worktree_pool, "_git", real_git)
    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    assert rebuilt == partial and selected == base
    assert not marker.exists()
    assert git(rebuilt, "status", "--porcelain") == ""
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


@pytest.mark.parametrize("timed_out", [False, True], ids=["error", "timeout"])
def test_failed_read_only_population_rolls_back_and_next_allocation_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, timed_out: bool
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, "/*\n"),
    )
    real_populate = goalflight_worktree_pool._populate_cow_worktree

    def fail_population(*_args, **_kwargs):
        if timed_out:
            raise subprocess.TimeoutExpired(["git", "read-tree"], 1)
        raise OSError("injected population failure")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_populate_cow_worktree", fail_population
    )
    with pytest.raises(goalflight_worktree_pool.WorktreeReadOnlyLockTimeout) as failure:
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )
    error_detail = str(failure.value)
    assert "rolled back partial" in error_detail
    if timed_out:
        assert "TimeoutExpired: Command '['git', 'read-tree']' timed out after 1 seconds" in error_detail
        assert "cannot verify repository identity" not in error_detail
    else:
        assert "OSError: injected population failure" in error_detail

    assert not path.exists()
    assert path not in read_only_worktrees(repo)
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")

    monkeypatch.setattr(goalflight_worktree_pool, "_populate_cow_worktree", real_populate)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (False, "test-disabled", None),
    )
    allocated, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    assert allocated == path
    assert selected == base
    assert git(allocated, "status", "--porcelain") == ""


def test_rollback_with_missing_checkout_removes_stale_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder(
        "finished-elsewhere", tmp_path / "other-checkout", state="complete"
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True, goalflight_worktree_pool._NO_COW_TEMPLATE, "/*\n",
        ),
    )
    real_populate = goalflight_worktree_pool._populate_cow_worktree

    def fail_population(*_args, **_kwargs):
        raise OSError("injected population failure")

    def remove_directory_only(_project_root: Path, checkout: Path, **_kwargs) -> None:
        assert checkout == path
        shutil.rmtree(checkout)
        raise goalflight_worktree_pool.WorktreeSeatError(
            "injected remove interruption after directory deletion"
        )

    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    monkeypatch.setattr(
        goalflight_worktree_pool, "_populate_cow_worktree", fail_population
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", remove_directory_only
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match="rolled back partial.*injected population failure",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert not path.exists()
    assert path not in read_only_worktrees(repo)
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_discard_read_only_worktree",
        real_discard,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_populate_cow_worktree", real_populate
    )
    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    assert rebuilt == path
    assert selected == base
    assert path.is_dir()
    assert git(path, "status", "--porcelain") == ""
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


def test_uncertain_population_termination_retains_created_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, "/*\n"),
    )

    def uncertain_population(*_args, **_kwargs):
        raise goalflight_subprocess.ProcessGroupTerminationUncertain(
            ["git", "read-tree"], 1
        )

    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    discard_calls: list[Path] = []

    def record_discard(project_root: Path, checkout: Path, **kwargs) -> None:
        discard_calls.append(checkout)
        real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_populate_cow_worktree", uncertain_population
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", record_discard
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match="retaining .*process termination is uncertain.*"
        r"ProcessGroupTerminationUncertain",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert discard_calls == []
    assert path.is_dir()
    assert path in read_only_worktrees(repo)
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def test_failed_read_only_population_quarantines_partial_when_rollback_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, "/*\n"),
    )

    def fail_population(*_args, **_kwargs):
        raise OSError("injected population failure")

    def fail_rollback(*_args, **_kwargs):
        raise OSError("injected rollback failure")

    monkeypatch.setattr(
        goalflight_worktree_pool, "_populate_cow_worktree", fail_population
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", fail_rollback
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match=r"rolled back partial.*original error: OSError: injected population failure",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert not path.exists()
    assert path not in read_only_worktrees(repo)
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")
    quarantine = goalflight_worktree_pool.read_only_worktree_root(repo).parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert quarantined[0].name.startswith(f"{base[:16]}-")
    assert (quarantined[0] / ".git").is_file()


@pytest.mark.parametrize(
    "phase", ["add", "prime", "unlock"]
)
def test_surviving_cow_population_child_holds_allocator_lock_in_each_phase(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(repo)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")
    goalflight_seat_cow.refresh_templates_to_head(repo)
    real_git = goalflight_worktree_pool._git
    real_git_bytes = goalflight_seat_cow._git_bytes
    child = None
    spawned = False

    def spawn(pass_fds: tuple[int, ...]):
        nonlocal child, spawned
        assert pass_fds, f"{phase} population subprocess omitted allocation lock fd"
        child = subprocess.Popen(
            [sys.executable, "-c", "import os, signal, sys; os.fstat(int(sys.argv[1])); signal.pause()", str(pass_fds[0])],
            pass_fds=pass_fds,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        spawned = True

    def intercept_git(cwd: Path, *args: str, **kwargs):
        nonlocal spawned
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        result = real_git(cwd, *args, **kwargs)
        matches = (
            (phase == "add" and command[:2] == ("worktree", "add"))
            or (phase == "unlock" and command[:2] == ("worktree", "unlock"))
        )
        if matches and not spawned:
            spawn(kwargs.get("pass_fds", ()))
            raise goalflight_worktree_pool.WorktreeSeatError("injected escaped population child")
        return result

    def intercept_git_bytes(cwd: Path, *args: str, **kwargs):
        nonlocal spawned
        if (
            phase == "prime" and "status" in args
            and "--untracked-files=no" in args and not spawned
            and goalflight_seat_cow.linked_git_dir(cwd) is not None
        ):
            spawn(kwargs.get("pass_fds", ()))
            raise goalflight_subprocess.ProcessGroupTerminationUncertain("git status", 0.2)
        return real_git_bytes(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", intercept_git)
    monkeypatch.setattr(goalflight_seat_cow, "_git_bytes", intercept_git_bytes)
    try:
        with pytest.raises(goalflight_worktree_pool.WorktreeReadOnlyLockTimeout):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)
        assert spawned and child is not None
        monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 0.2)
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="allocation lock wait expired",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=5)
    monkeypatch.setattr(goalflight_worktree_pool, "_git", real_git)
    monkeypatch.setattr(goalflight_seat_cow, "_git_bytes", real_git_bytes)
    path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    assert selected == base
    assert git(path, "rev-parse", "HEAD^{commit}") == base
    assert git(path, "status", "--porcelain") == ""


def test_read_only_cow_disabled_keeps_plain_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    path, selected = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    assert selected == base
    assert git(path, "rev-parse", "HEAD^{commit}") == base
    assert git(path, "branch", "--show-current") == ""
    assert git(path, "status", "--porcelain") == ""
    report = goalflight_seat_cow.read_seat_cow_report(path)
    assert report is not None and report["population"] == "plain"
    assert report["operation"] == "read-only"
    assert report["reason"] == "cow-disabled"


def test_binding_does_not_remove_unrelated_locked_initializing_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    repo = make_repo(tmp_path)
    stale_base = git(repo, "rev-parse", "HEAD")
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    stale = root / stale_base[:16]
    added = subprocess.run(
        ["git", "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(stale), stale_base],
        cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    assert added.returncode == 0, added.stderr.decode()
    (stale / "partial-population").write_text("incomplete", encoding="utf-8")
    (repo / "next-base.txt").write_text("next\n", encoding="utf-8")
    git(repo, "add", "next-base.txt")
    git(repo, "commit", "-m", "advance read-only base")
    next_base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    goalflight_ledger.write_record(
        {
            "dispatch_id": "finished-elsewhere",
            "state": "complete",
            "project_root": str(tmp_path / "other-project"),
            "worker_cwd": str(tmp_path / "other-project"),
        }
    )
    deadline = time.monotonic() + 5.0
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
    assert goalflight_worktree_pool._read_only_worktree_initializing_lock(
        repo, stale, deadline=deadline
    ) is True
    assert goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo, stale, ledger_index=None, deadline=deadline
    )

    selected_path, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=next_base, reap=True
    )
    assert selected == next_base
    assert selected_path.is_dir()
    assert stale.exists()
    assert stale.resolve(strict=False) in goalflight_worktree_pool._registered_worktree_paths(repo)
    assert goalflight_worktree_pool._read_only_worktree_initializing_lock(
        repo, stale, deadline=time.monotonic() + 5.0
    ) is True


def test_recovery_removal_failure_quarantines_and_rebuilds_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    partial = root / base[:16]
    added = subprocess.run(
        ["git", "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(partial), base],
        cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    assert added.returncode == 0, added.stderr.decode()
    marker = partial / "partial-population"
    marker.write_text("incomplete", encoding="utf-8")
    real_git = goalflight_worktree_pool._git
    remove_attempts: list[tuple[str, ...]] = []

    def interrupt_remove(cwd: Path, *args: str, **kwargs):
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if command[:2] == ("worktree", "remove"):
            remove_attempts.append(command)
            raise OSError("simulated crash during recovery removal")
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", interrupt_remove)
    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert remove_attempts == [("worktree", "remove", "--force", "--force", str(partial))]
    assert rebuilt == partial
    assert selected == base
    quarantine = root.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert (quarantined[0] / marker.name).read_text(encoding="utf-8") == "incomplete"
    assert (partial / ".git").is_file()
    listing = git(repo, "worktree", "list", "--porcelain")
    assert "locked initializing" not in listing


def test_unknown_initializing_lock_inspection_retains_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True, exist_ok=True)
    partial = root / base[:16]
    added = subprocess.run(
        ["git", "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(partial), base],
        cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    assert added.returncode == 0, added.stderr.decode()
    marker = partial / "partial-population"
    marker.write_text("incomplete", encoding="utf-8")
    (partial / ".git").unlink()
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_registration_state",
        lambda *_args, **_kwargs: None,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match="could not determine Git registration state",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

    assert marker.read_text(encoding="utf-8") == "incomplete"
    assert not (partial / ".git").exists()
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def test_cow_prepare_failure_is_loud_without_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    config = write_pool_config(tmp_path, repo)
    payload = json.loads(config.read_text(encoding="utf-8"))
    payload["seat_cow_templates"] = {str(repo): True}
    config.write_text(json.dumps(payload), encoding="utf-8")
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, "injected-template-fallback", "/*\\n"),
    )
    real_git = goalflight_worktree_pool._git

    def fail_checkout(cwd: Path, *args: str, **kwargs):
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if command[:1] == ("checkout",):
            raise RuntimeError("injected checkout error")
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_checkout)
    commands, _clones = record_cow_population(monkeypatch)
    failure = expect_cow_failure(
        lambda: goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-exception-type", base=base
        )
    )
    assert failure.reason == "cow_required"
    assert "injected-template-fallback" in str(failure)
    assert_no_full_checkout(commands)


def test_read_only_population_timeout_uses_fresh_rollback_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    base = git(repo, "rev-parse", "HEAD")
    path = root / base[:16]
    git(
        repo,
        "worktree",
        "add",
        "--no-checkout",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    real_git = goalflight_worktree_pool._git
    started = time.monotonic()
    population_deadline = started + 0.5
    clock = {"now": population_deadline + 0.1}
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock["now"],
            monotonic_ns=time.monotonic_ns,
            sleep=time.sleep,
            time_ns=time.time_ns,
        ),
    )
    initializing_deadlines: list[float] = []
    unlock_deadlines: list[float] = []
    remove_deadlines: list[float] = []
    registration_deadlines: list[float] = []
    real_registered = goalflight_worktree_pool._registered_worktree_paths

    def capture_initializing_deadline(*args, **kwargs):
        initializing_deadlines.append(kwargs["deadline"])
        # Spend the full probe budget before rollback reaches `worktree unlock`.
        clock["now"] = kwargs["deadline"]
        return True

    def capture_remove_deadline(cwd: Path, *args, **kwargs) -> str:
        if args[:2] == ("worktree", "unlock"):
            unlock_deadlines.append(kwargs["deadline"])
            result = real_git(cwd, *args, **kwargs)
            clock["now"] = kwargs["deadline"]
            return result
        elif args[:2] == ("worktree", "remove"):
            remove_deadlines.append(kwargs["deadline"])
            result = real_git(cwd, *args, **kwargs)
            clock["now"] = kwargs["deadline"]
            return result
        return real_git(cwd, *args, **kwargs)

    def capture_registration_deadline(*args, **kwargs):
        registration_deadlines.append(kwargs["deadline"])
        return real_registered(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_initializing_lock",
        capture_initializing_deadline,
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_git", capture_remove_deadline)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_registered_worktree_paths",
        capture_registration_deadline,
    )

    goalflight_worktree_pool._rollback_created_read_only_worktree(
        repo, path, pass_fds=()
    )

    assert initializing_deadlines and initializing_deadlines[0] > population_deadline
    assert unlock_deadlines and unlock_deadlines[0] > initializing_deadlines[0]
    assert remove_deadlines and remove_deadlines[0] > population_deadline
    assert registration_deadlines and registration_deadlines[0] > remove_deadlines[0]
    assert not path.exists()


def test_read_only_repair_gets_fresh_budget_after_reaper_exhausts_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )

    clock = {"now": time.monotonic()}
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock["now"],
            monotonic_ns=time.monotonic_ns,
            sleep=time.sleep,
            time_ns=time.time_ns,
        ),
    )
    reaper_deadlines: list[float] = []
    repair_deadlines: list[float | None] = []

    def exhaust_reaper_budget(*_args, deadline: float, **_kwargs) -> None:
        reaper_deadlines.append(deadline)
        clock["now"] = deadline + 0.1

    def no_open_handles(
        _path: Path, _timeout: float, *, deadline=None, all_users: bool = False
    ) -> bool:
        assert all_users
        repair_deadlines.append(deadline)
        return False

    monkeypatch.setattr(
        goalflight_worktree_pool, "_reap_read_only_worktrees", exhaust_reaper_budget
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", no_open_handles
    )

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )

    assert rebuilt == path
    assert selected == base
    assert reaper_deadlines
    assert repair_deadlines and repair_deadlines[0] is not None
    assert repair_deadlines[0] > reaper_deadlines[0]
    assert (path / ".git").is_file()
    assert not (admin / "locked").exists()
    quarantine = path.parent.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert (quarantined[0] / "partial-population.txt").read_text(
        encoding="utf-8"
    ) == "preserve this partial checkout\n"
    assert (path / ".git").is_file()


def test_concurrent_read_only_allocations_populate_once_without_moving_active_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    path = root / base[:16]
    real_git = goalflight_worktree_pool._git
    start = threading.Barrier(3)
    attempting = [threading.Event(), threading.Event()]
    completed = [threading.Event(), threading.Event()]
    populated = threading.Event()
    release_population = threading.Event()
    population_count = 0
    count_lock = threading.Lock()
    results: list[tuple[Path, str] | None] = [None, None]
    errors: list[BaseException] = []
    holder_recorded = False

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])

    def pause_after_worktree_add(cwd: Path, *args, **kwargs) -> str:
        result = real_git(cwd, *args, **kwargs)
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if (
            command[:2] == ("worktree", "add")
            and str(path) in {str(argument) for argument in command}
        ):
            nonlocal population_count
            with count_lock:
                population_count += 1
            populated.set()
            if not release_population.wait(30):
                raise TimeoutError("test did not release the first allocation")
        return result

    def allocate(index: int) -> None:
        try:
            start.wait(10)
            attempting[index].set()
            results[index] = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base
            )
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed[index].set()

    monkeypatch.setattr(goalflight_worktree_pool, "_git", pause_after_worktree_add)
    workers = [threading.Thread(target=allocate, args=(index,)) for index in range(2)]
    for worker in workers:
        worker.start()
    try:
        start.wait(10)
        assert attempting[0].wait(10)
        assert attempting[1].wait(10)
        assert populated.wait(30)
        assert not completed[0].is_set()
        assert not completed[1].is_set()
        record_read_only_holder("concurrent-read-only-allocation", path)
        holder_recorded = True
    finally:
        release_population.set()
        for worker in workers:
            worker.join(60)
        if holder_recorded:
            record_read_only_holder(
                "concurrent-read-only-allocation", path, state="complete"
            )

    assert all(not worker.is_alive() for worker in workers)
    assert not errors
    assert population_count == 1
    assert results == [(path, base), (path, base)]
    assert (path / ".git").is_file()
    assert read_only_worktrees(repo) == [path]
    assert not (root / ".quarantine").exists()


def test_interrupted_read_only_population_with_initializing_lock_is_rebuilt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    assert (admin / "locked").read_text(encoding="utf-8").strip() == "initializing"
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert rebuilt == path
    assert selected == base
    assert (path / ".git").is_file()
    assert git(path, "rev-parse", "HEAD") == base
    assert read_only_worktrees(repo) == [path]
    quarantine = path.parent.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert (quarantined[0] / "partial-population.txt").read_text(
        encoding="utf-8"
    ) == "preserve this partial checkout\n"
    assert not (admin / "locked").exists()


def test_partial_read_only_checkout_named_by_active_dispatch_is_retained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    record_read_only_holder("active-partial-read-only", path)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: pytest.fail("active checkout must be retained before lsof"),
    )
    marker_before = (path / "partial-population.txt").read_bytes()
    lock_before = (admin / "locked").read_bytes()

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="claim/owner/dispatch occupancy check.*occupied",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert (path / "partial-population.txt").read_bytes() == marker_before
    assert not (path / ".git").exists()
    assert (admin / "locked").read_bytes() == lock_before
    assert not (path.parent / ".quarantine").exists()


def test_partial_read_only_checkout_refuses_non_initializing_admin_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    (admin / "locked").write_text("operator hold\n", encoding="utf-8")
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="non-initializing lock.*manually move",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert path.is_dir()
    assert (admin / "locked").read_text(encoding="utf-8").strip() == "operator hold"
    assert not (path.parent / ".quarantine").exists()


def test_partial_read_only_checkout_refuses_unreadable_admin_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    locked_file = admin / "locked"
    original_read_text = Path.read_text

    def unreadable(self: Path, *args, **kwargs) -> str:
        if self == locked_file:
            raise PermissionError("simulated unreadable lock reason")
        return original_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", unreadable)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="lock reason could not be read.*manually move",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert path.is_dir()
    assert not (path.parent / ".quarantine").exists()


def test_partial_read_only_checkout_with_open_handle_is_retained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    open_handle_checks: list[bool] = []

    def report_open_handle(
        _path: Path, _timeout: float, *, deadline=None, all_users: bool = False
    ) -> bool:
        open_handle_checks.append(all_users)
        return True

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", report_open_handle
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="open handles remain under the checkout.*manually move",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert open_handle_checks == [True]
    assert path.is_dir()
    assert not (path / ".git").exists()
    assert (admin / "locked").read_text(encoding="utf-8").strip() == "initializing"
    assert not (path.parent / ".quarantine").exists()


def test_partial_read_only_repair_leaves_unrelated_prunable_seat_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    unrelated_base = add_read_only_base(repo, 1)
    path, _admin = make_dangling_read_only_worktree(repo, base, monkeypatch)
    unrelated = path.parent / "unrelated-prunable-seat"
    git(repo, "worktree", "add", "--detach", str(unrelated), unrelated_base)
    common = Path(git(repo, "rev-parse", "--git-common-dir"))
    if not common.is_absolute():
        common = repo / common
    unrelated_admin = common / "worktrees" / unrelated.name
    (unrelated / ".git").unlink()
    unrelated_gitdir_before = (unrelated_admin / "gitdir").read_bytes()
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_repair_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert rebuilt == path
    assert selected == base
    assert git(path, "rev-parse", "HEAD") == base
    assert unrelated.is_dir()
    assert not (unrelated / ".git").exists()
    assert (unrelated_admin / "gitdir").read_bytes() == unrelated_gitdir_before
    assert unrelated_admin.is_dir()


@pytest.mark.parametrize("symlink_kind", ["exclude", "parent"])
def test_managed_worktree_exclude_skips_symlinks(
    tmp_path: Path, capsys, symlink_kind: str,
) -> None:
    repo = make_repo(tmp_path)
    tracked = repo / ".gitignore"
    tracked.write_text("tracked content\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    git(repo, "commit", "-m", "track ignore file")
    tracked_before = tracked.read_bytes()
    exclude = Path(git(repo, "rev-parse", "--git-path", "info/exclude"))
    if not exclude.is_absolute():
        exclude = repo / exclude
    if symlink_kind == "exclude":
        exclude.unlink()
        exclude.symlink_to(tracked)
    else:
        outside = tmp_path / "outside-git-dir"
        outside.mkdir()
        info_backup = tmp_path / "original-info"
        exclude.parent.rename(info_backup)
        exclude.parent.symlink_to(outside, target_is_directory=True)

    goalflight_worktree_pool._exclude_managed_worktrees(repo)

    assert "skipping unsafe Git exclude" in capsys.readouterr().err
    assert tracked.read_bytes() == tracked_before
    if symlink_kind == "exclude":
        assert exclude.is_symlink()
    else:
        assert not (outside / "exclude").exists()


@pytest.mark.parametrize("unsafe_kind", ["hardlink", "fifo"])
def test_managed_worktree_exclude_skips_linked_or_nonregular_files(
    tmp_path: Path, capsys, unsafe_kind: str,
) -> None:
    repo = make_repo(tmp_path)
    exclude = Path(git(repo, "rev-parse", "--git-path", "info/exclude"))
    if not exclude.is_absolute():
        exclude = repo / exclude

    if unsafe_kind == "hardlink":
        tracked = repo / ".gitignore"
        tracked.write_text("tracked content\n", encoding="utf-8")
        git(repo, "add", ".gitignore")
        git(repo, "commit", "-m", "track ignore file")
        tracked_before = tracked.read_bytes()
        exclude.unlink()
        os.link(tracked, exclude)
    else:
        exclude.unlink()
        os.mkfifo(exclude)

    goalflight_worktree_pool._exclude_managed_worktrees(repo)

    assert "skipping unsafe Git exclude" in capsys.readouterr().err
    if unsafe_kind == "hardlink":
        assert tracked.read_bytes() == tracked_before
    else:
        assert stat.S_ISFIFO(exclude.stat().st_mode)


def test_managed_worktree_exclude_lock_wait_obeys_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    exclude = Path(git(repo, "rev-parse", "--git-path", "info/exclude"))
    if not exclude.is_absolute():
        exclude = repo / exclude
    def fake_git(_cwd: Path, *args: str, **_kwargs) -> str:
        if args == ("rev-parse", "--git-path", "info/exclude"):
            return str(exclude)
        if args == ("rev-parse", "--absolute-git-dir"):
            return str(repo / ".git")
        pytest.fail(f"unexpected Git command: {args!r}")

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fake_git)
    fd = os.open(exclude, os.O_RDWR)
    fcntl.flock(fd, fcntl.LOCK_EX)
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="Git exclude file lock .*wait expired",
        ):
            goalflight_worktree_pool._exclude_managed_worktrees(
                repo, deadline=time.monotonic() + 0.15
            )
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def test_read_only_path_probe_oserror_is_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    read_only_root = goalflight_worktree_pool.read_only_worktree_root(repo)
    managed_root = goalflight_worktree_pool.repository_worktree_root(repo)
    real_resolve = Path.resolve

    def denied(path: Path, *args, **kwargs):
        if path in {read_only_root, managed_root}:
            raise OSError("permission denied")
        return real_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", denied)
    read_only_verdict, _ = goalflight_worktree_pool.read_only_worktree_path_verdict(
        read_only_root / "candidate", project_root=repo
    )
    managed_verdict, _ = goalflight_worktree_pool.managed_worktree_path_verdict(
        managed_root / "s-1", project_root=repo
    )
    assert read_only_verdict == goalflight_worktree_pool.UNKNOWN
    assert managed_verdict == goalflight_worktree_pool.UNKNOWN


def test_read_only_allocation_lock_wait_is_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX)
        # Allocation waits through its positive budget, then reports timeout.
        clock = _AdvancingDeadlineClock()
        monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
        lock_attempts: list[int] = []
        original_flock = fcntl.flock

        def count_nonblocking_flock(fd: int, operation: int) -> None:
            if operation & fcntl.LOCK_NB:
                lock_attempts.append(operation)
            original_flock(fd, operation)

        monkeypatch.setattr(fcntl, "flock", count_nonblocking_flock)
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match=r"read-only allocation lock wait expired after 0\.05s",
        ) as exc_info:
            with goalflight_worktree_pool._read_only_allocation_lock(
                repo, timeout_s=0.05
            ):
                pass
        assert "read-only allocation lock wait expired after 0.05s" in str(
            exc_info.value
        )
        assert clock.elapsed == pytest.approx(0.05)
        assert sum(clock.requested_sleeps) == pytest.approx(0.05)
        assert sum(clock.requested_sleeps) <= 0.05
        assert len(lock_attempts) == 2


class _FakeReadOnlyReapClock:
    def __init__(self) -> None:
        self.started = time.monotonic()
        self.elapsed = 0.0
        self.now_ns = time.time_ns()

    def monotonic(self) -> float:
        return self.started + self.elapsed

    def time_ns(self) -> int:
        return self.now_ns


def test_read_only_reaper_keeps_verified_removals_when_scan_deadline_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    import goalflight_worktree_gc

    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    paths = [root / f"old-{index}" for index in range(2)]
    for index, path in enumerate(paths):
        path.mkdir()
        os.utime(path, (1 + index, 1 + index))
    newest = paths[1]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_registered_worktrees",
        lambda _repo, **_kwargs: list(reversed(paths)),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "read_only_worktree_usage",
        lambda _path, **_kwargs: {"verdict": goalflight_worktree_pool.YES},
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "check_clean",
        lambda *_args, **_kwargs: {"verdict": goalflight_worktree_pool.YES},
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        lambda *_args, **_kwargs: (None, None),
    )
    clock = _FakeReadOnlyReapClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    pinned: list[Path] = []

    def pin(_repo: Path, path: Path, **_kwargs):
        pinned.append(path)
        return "refs/goalflight/keep/test", None

    monkeypatch.setattr(goalflight_worktree_pool, "pin_worktree_head_before_remove", pin)
    removed: list[Path] = []

    def remove_checkout(_repo: Path, *args: str, **_kwargs):
        assert args[:2] == ("worktree", "remove")
        path = Path(args[-1])
        path.rmdir()
        removed.append(path)
        clock.elapsed = 2.0
        return ""

    monkeypatch.setattr(goalflight_worktree_pool, "_git", remove_checkout)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "READ_ONLY_WORKTREE_GRACE_S",
        0,
    )
    reap_count = goalflight_worktree_pool._reap_read_only_worktrees(
        repo,
        root=root,
        requested_path=None,
        deadline=clock.monotonic() + 1.0,
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
        max_checks=None,
        allocation_lock_held=True,
    )
    assert reap_count == 1
    assert removed == [newest]
    assert pinned == [newest]
    assert not newest.exists()
    assert paths[0].exists()


def test_read_only_reaper_honors_keep_and_grace_before_removal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    import goalflight_worktree_gc

    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 1)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_GRACE_S", 3600)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    paths = [root / f"old-{index}" for index in range(4)]
    now = time.time()
    ages = [7200, 10800, 14400, 300]
    for index, path in enumerate(paths):
        path.mkdir()
        os.utime(path, (now - ages[index], now - ages[index]))
    fresh = paths[3]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_registered_worktrees",
        lambda _repo, **_kwargs: paths,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "read_only_worktree_usage",
        lambda _path, **_kwargs: {"verdict": goalflight_worktree_pool.YES},
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "check_clean",
        lambda *_args, **_kwargs: {"verdict": goalflight_worktree_pool.YES},
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "pin_worktree_head_before_remove",
        lambda *_args, **_kwargs: ("refs/goalflight/keep/test", None),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        lambda *_args, **_kwargs: (None, None),
    )
    clock = _FakeReadOnlyReapClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    removed: list[Path] = []

    def remove_checkout(_repo: Path, *args: str, **_kwargs):
        path = Path(args[-1])
        path.rmdir()
        removed.append(path)
        return ""

    monkeypatch.setattr(goalflight_worktree_pool, "_git", remove_checkout)
    result = goalflight_worktree_pool._reap_read_only_worktrees(
        repo,
        root=root,
        requested_path=None,
        deadline=clock.monotonic() + 30.0,
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
        max_checks=None,
        allocation_lock_held=True,
    )

    assert result == 2
    assert removed == [paths[1], paths[2]]
    assert paths[0].exists(), "the newest grace-expired checkout is inside KEEP"
    assert not paths[1].exists() and not paths[2].exists()
    assert fresh.exists(), "a checkout inside grace is never considered for removal"


def test_read_only_reaper_retains_cwd_open_file_and_git_locked_checkouts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    paths: list[Path] = []
    for index in range(3):
        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, index), reap=False
        )
        paths.append(path)
        record_read_only_holder(f"reap-in-use-{index}", path, state="complete")
        os.utime(path, (1 + index, 1 + index))
    cwd_path, open_path, locked_path = paths
    git(repo, "worktree", "lock", "--reason", "review-hold", str(locked_path))

    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
    clock = _FakeReadOnlyReapClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    cwd_rows = [(os.getpid(), str(cwd_path))]
    opened: list[Path] = []

    def fake_open_file_census(path: Path) -> bool:
        opened.append(path)
        return path == open_path

    removed: list[Path] = []
    real_git = goalflight_worktree_pool._git

    def record_removal(root: Path, *args: str, **kwargs):
        if args[:2] == ("worktree", "remove"):
            removed.append(Path(args[-1]))
        return real_git(root, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", record_removal)
    result = goalflight_worktree_pool._run_read_only_reap(
        repo,
        deadline=clock.monotonic() + 60.0,
        process_cwd_census=lambda: cwd_rows,
        fresh_process_cwd_census=lambda: cwd_rows,
        open_file_census=fake_open_file_census,
        max_checks=None,
    )

    assert result == 0
    assert removed == []
    assert all(path.is_dir() for path in paths)
    assert open_path in opened
    assert (locked_path / ".git").read_text(encoding="utf-8").strip()
    admin = Path(git(locked_path, "rev-parse", "--absolute-git-dir"))
    assert (admin / "locked").is_file()


@pytest.mark.parametrize("spacing", [0, 120])
@pytest.mark.parametrize("keep", [0, 4])
def test_read_only_reaper_reaches_idle_seats_behind_busy_newest_eight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keep: int, spacing: int
) -> None:
    repo = make_repo(tmp_path)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", keep)
    paths: list[Path] = []
    for index in range(keep + 1 + 8):
        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, index), reap=False
        )
        paths.append(path)
        record_read_only_holder(f"busy-newest-{index}", path, state="complete")
        os.utime(path, (index + 1, index + 1))
    idle = paths[:keep + 1]
    busy = paths[keep + 1:]
    cwd_rows = [(os.getpid(), str(path)) for path in busy]
    clock = _FakeReadOnlyReapClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    checked: list[Path] = []
    original_candidates = goalflight_worktree_pool._read_only_reap_candidates

    def count_candidates(registered, **kwargs):
        checked.extend(registered)
        return original_candidates(registered, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_reap_candidates", count_candidates
    )
    for pass_index in range(2):
        clock.elapsed += spacing
        clock.now_ns += spacing * 1_000_000_000
        checked.clear()
        removed = goalflight_worktree_pool._run_read_only_reap(
            repo,
            deadline=clock.monotonic() + 60.0,
            process_cwd_census=lambda: cwd_rows,
            fresh_process_cwd_census=lambda: cwd_rows,
            open_file_census=lambda _path: False,
        )
        assert len(checked) <= goalflight_worktree_pool.READ_ONLY_REAP_MAX_CHECKS
        assert removed == pass_index
    assert not idle[0].exists(), "the older idle seat is reaped within two passes"
    assert all(path.is_dir() for path in idle[1:]), "KEEP retains the newest idle seats"
    assert all(path.is_dir() for path in busy)
    # Reaching the end resets deferrals: the next sweep rechecks the busy seats.
    checked.clear()
    clock.elapsed += spacing
    clock.now_ns += spacing * 1_000_000_000
    goalflight_worktree_pool._run_read_only_reap(
        repo,
        deadline=clock.monotonic() + 60.0,
        process_cwd_census=lambda: cwd_rows,
        fresh_process_cwd_census=lambda: cwd_rows,
        open_file_census=lambda _path: False,
    )
    assert checked == list(reversed(busy))


def test_read_only_reaper_releases_allocator_after_short_ledger_lock_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=add_read_only_base(repo, 0), reap=False
    )
    clock = _AdvancingDeadlineClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    monkeypatch.setattr(goalflight_ledger, "time", clock)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "pin_worktree_head_before_remove",
        lambda *_args, **_kwargs: ("refs/goalflight/keep/test", None),
    )
    lock_path = goalflight_worktree_pool.read_only_allocation_lock_path(repo)
    with goalflight_ledger.StateLock():
        started = clock.monotonic()
        removed, blockers, expired = (
            goalflight_worktree_pool._remove_read_only_reap_candidate(
                repo,
                path,
                deadline=started + 3600,
                ledger_index={},
                ledger_stamp=None,
                process_cwd_census=lambda: [],
                fresh_process_cwd_census=lambda: [],
                open_file_census=lambda _path: False,
            )
        )
        # The ledger is still held, but another allocator can take its lock.
        with lock_path.open("a+") as allocator:
            fcntl.flock(allocator.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert clock.elapsed == pytest.approx(2.0)
        assert sum(clock.requested_sleeps) == pytest.approx(2.0)
        assert not expired, "a busy ledger skips this seat without ending the sweep"
        assert not removed
        assert any("ledger lock wait expired" in reason for reason in blockers)
        assert path.is_dir()


def test_read_only_reaper_cli_runs_an_unlimited_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    calls: dict[str, object] = {}

    def fake_reap(project_root: Path, **kwargs) -> int:
        calls["project_root"] = project_root
        calls.update(kwargs)
        return 3

    monkeypatch.setattr(goalflight_worktree_pool, "_run_read_only_reap", fake_reap)
    result = goalflight_worktree_pool.main(
        ["reap-read-only", "--project-root", str(tmp_path), "--timeout", "90"]
    )

    assert result == 0
    assert calls["project_root"] == tmp_path.resolve()
    assert calls["max_checks"] is None
    assert calls["_raise_errors"] is True
    assert isinstance(calls["deadline"], float)
    assert calls["deadline"] > time.monotonic()
    assert "removed 3 checkout(s)" in capsys.readouterr().out


def test_read_only_allocation_proceeds_during_standalone_reap_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_GRACE_S", 0)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (False, None, None),
    )
    old_paths = []
    for index in range(2):
        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, index), reap=False
        )
        old_paths.append(path)
        record_read_only_holder(f"sweep-interleave-old-{index}", path, state="complete")
        os.utime(path, (index + 1, index + 1))
    new_base = add_read_only_base(repo, 2)

    scanning = threading.Event()
    continue_scan = threading.Event()
    allocation_finished = threading.Event()
    original_usage = goalflight_worktree_pool.read_only_worktree_usage
    usage_calls = 0

    def pause_between_removals(path: Path, **kwargs):
        nonlocal usage_calls
        usage_calls += 1
        # The first candidate is checked once for selection and once again
        # under its removal lock. Pause at the next scan to prove that lock
        # was released before the sweep continues.
        if usage_calls == 3:
            scanning.set()
            assert continue_scan.wait(10), "test did not release the reaper scan"
        return original_usage(path, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "read_only_worktree_usage", pause_between_removals
    )
    results: dict[str, object] = {}
    errors: list[BaseException] = []

    def sweep() -> None:
        try:
            results["removed"] = goalflight_worktree_pool._run_read_only_reap(
                repo,
                deadline=time.monotonic() + 60,
                process_cwd_census=lambda: [],
                fresh_process_cwd_census=lambda: [],
                open_file_census=lambda _path: False,
                max_checks=None,
            )
        except BaseException as exc:
            errors.append(exc)

    def allocate() -> None:
        try:
            results["allocated"] = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=new_base, reap=False
            )
        except BaseException as exc:
            errors.append(exc)
        finally:
            allocation_finished.set()

    reaper_thread = threading.Thread(target=sweep)
    allocator_thread = threading.Thread(target=allocate)
    reaper_thread.start()
    try:
        assert scanning.wait(10), "standalone reaper did not begin scanning"
        allocator_thread.start()
        allocated_while_scanning = allocation_finished.wait(10)
    finally:
        continue_scan.set()
        reaper_thread.join(timeout=30)
        if allocator_thread.ident is not None:
            allocator_thread.join(timeout=30)

    assert allocated_while_scanning, "the full sweep held the allocator lock"
    assert not reaper_thread.is_alive()
    assert not allocator_thread.is_alive()
    assert errors == []
    allocated_path, _base = results["allocated"]
    assert allocated_path.is_dir()
    assert results["removed"] == 2
    assert all(not path.exists() for path in old_paths)


def test_read_only_reaper_indexes_ledger_and_caches_foreign_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    foreign_parent = tmp_path / "foreign-parent"
    foreign_parent.mkdir()
    foreign = make_repo(foreign_parent)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    paths = [root / f"old-{index}" for index in range(100)]
    for path in paths:
        path.mkdir()
        os.utime(path, (1, 1))
    for index in range(20):
        goalflight_ledger.write_record(
            {
                "dispatch_id": f"foreign-row-{index}",
                "state": "waiting_capacity",
                "project_root": str(foreign),
            }
        )

    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_registered_worktrees",
        lambda _repo, **_kwargs: paths,
    )

    import goalflight_worktree_gc

    original_read = goalflight_worktree_gc.read_ledger_records
    ledger_reads = {"count": 0}

    def count_ledger_reads(ledger_dir: Path, **_kwargs):
        ledger_reads["count"] += 1
        return original_read(ledger_dir)

    monkeypatch.setattr(
        goalflight_worktree_gc, "read_ledger_records", count_ledger_reads
    )
    original_common_dir = goalflight_worktree_pool._git_common_dir
    identity_calls: list[str] = []

    def count_identity_calls(
        path: Path, *, timeout: float | None = None, deadline: float | None = None
    ) -> Path:
        identity_calls.append(os.path.realpath(str(path)))
        return original_common_dir(path, timeout=timeout, deadline=deadline)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_git_common_dir", count_identity_calls
    )
    removed: list[Path] = []
    original_git = goalflight_worktree_pool._git

    def remove_fake_checkout(
        cwd: Path, *args: str, **kwargs: object
    ) -> str:
        if args[:2] == ("worktree", "remove"):
            removed.append(Path(args[2]))
            return ""
        return original_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", remove_fake_checkout)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "pin_worktree_head_before_remove",
        lambda *_args, **_kwargs: ("refs/goalflight/keep/test", None),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        goalflight_worktree_gc,
        "_archive_ignored_payload",
        lambda *_args, **_kwargs: (None, None),
    )

    goalflight_worktree_pool._reap_read_only_worktrees(
        repo,
        root=root,
        requested_path=None,
        # This test measures caching across every seat, not wall-clock speed.
        # Deadline stopping is covered by the fake-clock reaper tests.
        deadline=float("inf"),
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
        max_checks=None,
    )

    assert removed == paths
    assert ledger_reads["count"] == 1
    # One project probe locates the allocator lock root. Ownership checks
    # across all 100 seats cache each repository identity exactly once.
    assert identity_calls.count(os.path.realpath(str(repo))) == 2
    assert identity_calls.count(os.path.realpath(str(foreign))) == 1
    assert len(identity_calls) == 3


def test_read_only_reaper_bails_when_ledger_lock_deadline_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    root = goalflight_worktree_pool.read_only_worktree_root(repo)
    root.mkdir(parents=True)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_registered_worktrees",
        lambda _repo, **_kwargs: scanned.append(True) or [],
    )
    scanned: list[bool] = []
    clock = _AdvancingDeadlineClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    monkeypatch.setattr(goalflight_ledger, "time", clock)
    lock_attempts: list[int] = []
    original_flock = goalflight_ledger.fcntl.flock

    def count_nonblocking_flock(fd: int, operation: int) -> None:
        if operation & fcntl.LOCK_NB:
            lock_attempts.append(operation)
        original_flock(fd, operation)

    monkeypatch.setattr(goalflight_ledger.fcntl, "flock", count_nonblocking_flock)
    started = clock.monotonic()
    with goalflight_ledger.StateLock():
        # The reaper waits through the transaction deadline, then retains.
        goalflight_worktree_pool._reap_read_only_worktrees(
            repo,
            root=root,
            requested_path=None,
            deadline=started + 0.05,
        )
    assert scanned == []
    assert clock.elapsed == pytest.approx(0.05)
    assert sum(clock.requested_sleeps) == pytest.approx(0.05)
    assert sum(clock.requested_sleeps) <= 0.05
    assert len(lock_attempts) == 6


def test_read_only_review_does_not_adopt_legacy_ring_seat(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "legacy-writer", controller_label="legacy"
    )
    seat = writer.path
    writer.release()
    global_lock = goalflight_worktree_pool.worktree_lock_path_for_path(repo, seat)
    legacy_path = repo / "worktrees" / "legacy" / "s-1"
    legacy_path.parent.mkdir(parents=True)
    git(repo, "worktree", "move", str(seat), str(legacy_path))
    legacy_lock = (
        goalflight_worktree_pool._seat_lock_root(repo, controller_label="legacy")
        / "s-1.lock"
    )
    legacy_lock.parent.mkdir(parents=True, exist_ok=True)
    global_lock.replace(legacy_lock)
    registry_path = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    registry["locks"].pop(
        goalflight_worktree_pool._lock_registry_key(global_lock), None
    )
    registry_path.write_text(json.dumps(registry), encoding="utf-8")

    path, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "legacy-review", base=base
    )
    assert path != legacy_path
    assert path.parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
    assert selected == base
    assert hold is None
    locks = json.loads(registry_path.read_text(encoding="utf-8"))["locks"]
    assert goalflight_worktree_pool._lock_registry_key(legacy_lock) not in locks
    assert read_only_worktrees(repo) == [path]


def test_read_only_review_reuses_clean_pooled_seat_without_checkout() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        base = add_read_only_base(repo, 0)
        writer = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "writer-finished", base=base
        )
        seat = writer.path
        finish_seat_holder(writer)
        record = goalflight_ledger.read_record("writer-finished")
        assert record
        record.update(
            {
                "project_root": str(repo),
                "worker_cwd": str(seat),
                "worktree_path": str(seat),
                "worktree_branch": git(seat, "rev-parse", "--abbrev-ref", "HEAD"),
                "worktree_head": git(seat, "rev-parse", "HEAD"),
            }
        )
        goalflight_ledger.write_record(record)

        path, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
            repo, "review-seat", base=base
        )
        try:
            assert path != seat
            assert path.parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
            assert selected == base
            assert hold is None
            assert read_only_worktrees(repo) == [path]
            resume = goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "writer-resume",
                occupy_path=seat,
                reset=False,
                expected_prior_dispatch_id="writer-finished",
            )
            resume.release()
            assert git(seat, "rev-parse", "HEAD") == base
        finally:
            if hold is not None:
                hold.release()


@pytest.mark.parametrize("mutation", ["dirty", "head-mismatch"])
def test_read_only_review_falls_back_from_dirty_or_mismatched_seat(mutation: str) -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        requested = add_read_only_base(repo, 0)
        seat_base = requested if mutation == "dirty" else add_read_only_base(repo, 1)
        writer = goalflight_worktree_pool.acquire_worktree_seat(
            repo, f"writer-{mutation}", base=seat_base
        )
        seat = writer.path
        if mutation == "dirty":
            (seat / "untracked-review-file").write_text("dirty\n", encoding="utf-8")
        finish_seat_holder(writer)

        path, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
            repo, f"review-{mutation}", base=requested
        )
        assert path != seat
        assert path.parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        assert selected == requested
        assert hold is None


def test_dirty_submodule_seat_falls_back_instead_of_being_shared(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    subrepo = tmp_path / "subrepo"
    git(tmp_path, "init", str(subrepo))
    git(subrepo, "config", "user.email", "goalflight-test@example.invalid")
    git(subrepo, "config", "user.name", "Goal Flight Test")
    (subrepo / "tracked.txt").write_text("submodule\n", encoding="utf-8")
    git(subrepo, "add", "tracked.txt")
    git(subrepo, "commit", "-m", "submodule base")
    git(
        repo,
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        str(subrepo),
        "modules/sub",
    )
    git(repo, "commit", "-m", "add submodule")
    base = git(repo, "rev-parse", "HEAD")
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "writer-dirty-submodule", base=base
    )
    seat = writer.path
    git(
        seat,
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "update",
        "--init",
    )
    finish_seat_holder(writer)
    (seat / "modules" / "sub" / "local.txt").write_text("dirty\n", encoding="utf-8")

    path, _selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "review-dirty-submodule", base=base
    )
    try:
        assert path != seat
        assert hold is None
    finally:
        if hold is not None:
            hold.release()


def test_dirty_shared_read_only_fallback_fails_without_reset() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        base = add_read_only_base(repo, 0)
        path, _ = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
        dirty_file = path / "untracked-review-file"
        dirty_file.write_text("keep\n", encoding="utf-8")

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="shared read-only worktree .* is not clean",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)

        assert dirty_file.read_text(encoding="utf-8") == "keep\n"
        assert path.is_dir()


def test_read_only_add_failure_retains_partial_worktree_for_later_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    real_git = goalflight_worktree_pool._git
    attempts = 0

    def add_then_fail(cwd: Path, *args: str, **kwargs):
        nonlocal attempts
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if command[:2] == ("worktree", "add"):
            attempts += 1
            real_git(cwd, *args, **kwargs)
            if "--lock" not in command:
                real_git(
                    cwd,
                    "worktree",
                    "lock",
                    "--reason",
                    "initializing",
                    str(path),
                    timeout=kwargs.get("timeout"),
                )
            raise goalflight_worktree_pool.WorktreeSeatError(
                "git worktree add failed"
            )
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", add_then_fail)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match="failed; retaining",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)

    assert attempts == 1
    assert path.is_dir()
    assert path in read_only_worktrees(repo)
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def test_read_only_add_timeout_rolls_back_partial_checkout_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (False, None, None),
    )
    real_git = goalflight_worktree_pool._git
    timed_out = False

    def add_then_timeout(cwd: Path, *args: str, **kwargs):
        nonlocal timed_out
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if command[:2] == ("worktree", "add") and not timed_out:
            real_git(cwd, *args, **kwargs)
            real_git(path, "rm", "tracked.txt")
            (path / "partial-checkout-marker").write_text(
                "partial\n", encoding="utf-8"
            )
            timed_out = True
            raise subprocess.TimeoutExpired(["git", *command], kwargs.get("timeout"))
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", add_then_timeout)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match="timed out; rolled back partial",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

    assert timed_out
    assert not path.exists()
    assert path not in read_only_worktrees(repo)

    checkout, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    assert checkout == path
    assert selected == base
    assert git(checkout, "status", "--porcelain") == ""


def test_validation_git_timeout_is_bounded_then_next_launch_repairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    real_git = goalflight_worktree_pool._git
    real_verify = goalflight_worktree_pool._verify_existing_seat
    verification_calls = 0
    add_calls = 0

    def add_then_mark_initializing(cwd: Path, *args: str, **kwargs):
        nonlocal add_calls
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        result = real_git(cwd, *args, **kwargs)
        if command[:2] == ("worktree", "add"):
            add_calls += 1
        if command[:2] == ("worktree", "add") and add_calls == 1:
            real_git(repo, "worktree", "lock", "--reason", "initializing", str(path))
        return result

    def timeout_validation(*args, **kwargs):
        nonlocal verification_calls
        verification_calls += 1
        if verification_calls == 1:
            raise subprocess.TimeoutExpired(["git", "rev-parse"], kwargs.get("timeout"))
        return real_verify(*args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", add_then_mark_initializing)
    monkeypatch.setattr(goalflight_worktree_pool, "_verify_existing_seat", timeout_validation)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
        match=r"validation failed; retaining .*timed out",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

    assert path.is_dir()
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
    repaired, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "retry-after-validation-timeout", base=base, reap=False
    )

    assert repaired == path and selected == base and hold is None
    assert git(path, "status", "--porcelain") == ""
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


def test_deterministic_read_only_add_failure_fails_without_retry_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    real_git = goalflight_worktree_pool._git

    def add_reports_existing_path(cwd: Path, *args: str, **kwargs):
        command = args
        while command[:1] == ("-c",) and len(command) >= 2:
            command = command[2:]
        if command[:2] == ("worktree", "add"):
            raise goalflight_worktree_pool.WorktreeSeatError(
                "fatal: path already exists"
            )
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", add_reports_existing_path)
    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="deterministically.*already exists",
    ):
        goalflight_dispatch._admit_dispatch_worktree(
            SimpleNamespace(
                capacity_wait_s=3600,
                project_root=str(repo),
                dispatch_id="deterministic-add-failure",
                read_only=True,
                os_sandbox="read-only",
                agent="codex",
                worktree="shared-read-only",
                worker=[],
            )
        )


@pytest.mark.parametrize("populated", [False, True])
def test_requested_initializing_read_only_worktree_is_repaired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, populated: bool
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo,
        "worktree",
        "add",
        "--no-checkout",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    if populated:
        (path / "partial-file").write_text("partial\n", encoding="utf-8")
    repaired, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )

    assert repaired == path and selected == base
    assert git(path, "status", "--porcelain") == ""
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


@pytest.mark.parametrize("owner_state", [None, "running"])
def test_initializing_resume_retains_checkout_with_unreadable_potential_owner(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    owner_state: str | None,
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo,
        "worktree",
        "add",
        "--no-checkout",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    marker = path / "must-remain"
    marker.write_text("keep\n", encoding="utf-8")
    goalflight_ledger.write_record(
        {
            "dispatch_id": "current-resume",
            "state": "running",
            "terminal_state": "unknown",
            "project_root": str(repo),
            "parent_dispatch_id": "lineage-parent",
        }
    )
    potential_owner = {"dispatch_id": "potential-owner"}
    if owner_state is not None:
        potential_owner.update(
            state=owner_state,
            terminal_state="unknown",
            project_root=str(repo),
        )
    goalflight_ledger.write_record(potential_owner)

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="refusing to repair initializing read-only worktree",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo,
            base=base,
            reap=False,
            _dispatch_id="current-resume",
        )

    assert marker.read_text(encoding="utf-8") == "keep\n"
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


@pytest.mark.parametrize("blocker", ["live-claim", "live-cwd", "pathless-claim"])
def test_requested_initializing_read_only_worktree_refuses_occupied_or_unknown(
    tmp_path: Path, blocker: str
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder(
        "finished-elsewhere", tmp_path / "other-checkout", state="complete"
    )
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo,
        "worktree",
        "add",
        "--no-checkout",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    marker = path / "must-remain"
    marker.write_text("keep\n", encoding="utf-8")
    other_process: subprocess.Popen | None = None
    if blocker == "live-claim":
        record_read_only_holder("live-initializer-owner", path)
    elif blocker == "pathless-claim":
        goalflight_ledger.write_record(
            {
                "dispatch_id": "pathless-live-initializer-owner",
                "state": "waiting_capacity",
                "project_root": str(repo),
            }
        )
    else:
        other_process = subprocess.Popen(["sleep", "30"], cwd=path)
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeCwdRefused,
            match="refusing to repair initializing read-only worktree",
        ):
            goalflight_worktree_pool.bind_read_only_worktree(
                repo, f"blocked-initializer-{blocker}", base=base
            )
    finally:
        if other_process is not None:
            other_process.terminate()
            other_process.wait(timeout=5)

    assert marker.read_text(encoding="utf-8") == "keep\n"
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def test_requested_initializing_read_only_worktree_ignores_its_own_dispatch_and_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo, "worktree", "add", "--no-checkout", "--detach", "--lock",
        "--reason", "initializing", str(path), base,
    )
    record_read_only_holder("repairing-dispatch", path)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(path))],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda _path, **_kwargs: [(os.getpid(), str(path))],
    )

    ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        path,
        ledger_index=ledger_index,
        deadline=time.monotonic() - 1,
    )

    repaired, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "repairing-dispatch", base=base
    )

    assert repaired == path and selected == base and hold is None
    assert git(path, "status", "--porcelain") == ""


def test_initializing_repair_cwd_snapshot_has_fresh_budget_after_lock_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo, "worktree", "add", "--no-checkout", "--detach", "--lock",
        "--reason", "initializing", str(path), base,
    )
    ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )
    seen: list[float | None] = []

    def census(*, timeout_s: float, deadline: float | None = None):
        assert timeout_s == goalflight_worktree_pool.PROCESS_CWD_SNAPSHOT_TIMEOUT_S
        seen.append(deadline)
        return [(os.getpid(), str(path))]

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    was_unheld = goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo,
        path,
        ledger_index=ledger_index,
        deadline=time.monotonic() - 10.0,
        dispatch_id="repairing-dispatch",
    )

    assert was_unheld
    assert seen and seen[0] is not None and seen[0] > time.monotonic()


def test_initializing_repair_census_unknown_and_other_pid_still_refuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo, "worktree", "add", "--no-checkout", "--detach", "--lock",
        "--reason", "initializing", str(path), base,
    )
    ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
        goalflight_ledger.runs_dir(create=False)
    )

    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: None
    )
    assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
        repo, path, ledger_index=ledger_index, deadline=time.monotonic() - 1,
        dispatch_id="repairing-dispatch",
    )

    other = subprocess.Popen(["sleep", "30"], cwd=path)
    try:
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_process_cwd_snapshot",
            lambda **_kwargs: [(os.getpid(), str(path)), (other.pid, str(path))],
        )
        assert not goalflight_worktree_pool._read_only_worktree_is_unheld(
            repo, path, ledger_index=ledger_index, deadline=time.monotonic() - 1,
            dispatch_id="repairing-dispatch",
        )
    finally:
        other.terminate()
        other.wait(timeout=5)


def test_initializing_repair_removal_and_retry_get_fresh_budgets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo, "worktree", "add", "--no-checkout", "--detach", "--lock",
        "--reason", "initializing", str(path), base,
    )
    marker = path / "partial-population.txt"
    marker.write_text("preserve this partial checkout\n", encoding="utf-8")
    real_registration_state = (
        goalflight_worktree_pool._read_only_worktree_registration_state
    )
    registration_deadline: list[float] = []

    def capture_registration_deadline(*args, **kwargs):
        result = real_registration_state(*args, **kwargs)
        registration_deadline.append(kwargs["deadline"])
        return result

    real_deadline_timeout = goalflight_worktree_pool._deadline_timeout

    def spent_allocation_timeout(deadline, **kwargs):
        if registration_deadline and deadline == registration_deadline[0]:
            return 0.0
        return real_deadline_timeout(deadline, **kwargs)

    def yes_census(**_kwargs):
        return []

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_registration_state",
        capture_registration_deadline,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_deadline_timeout", spent_allocation_timeout
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", yes_census)
    real_quarantine = goalflight_worktree_pool._quarantine_partial_read_only_worktree
    quarantined_after_deadline: list[bool] = []

    def track_quarantine(project_root: Path, root: Path, checkout: Path, **kwargs):
        quarantined_after_deadline.append(
            bool(
                registration_deadline
                and spent_allocation_timeout(registration_deadline[0]) == 0
            )
        )
        return real_quarantine(project_root, root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_quarantine_partial_read_only_worktree",
        track_quarantine,
    )
    repaired, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False, _dispatch_id="repairing-dispatch"
    )

    assert quarantined_after_deadline == [True]
    assert repaired == path and selected == base
    assert path.is_dir() and git(path, "status", "--porcelain") == ""
    quarantine = path.parent.parent / ".goalflight-readonly-quarantine"
    quarantined = list(quarantine.iterdir())
    assert len(quarantined) == 1
    assert (quarantined[0] / marker.name).read_text(encoding="utf-8") == (
        "preserve this partial checkout\n"
    )


def test_initializing_repair_reads_ledger_with_budget_after_lock_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(repo, "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(path), base)
    allocation_deadlines: list[float] = []
    real_registration_state = goalflight_worktree_pool._read_only_worktree_registration_state

    def capture_deadline(*args, **kwargs):
        result = real_registration_state(*args, **kwargs)
        allocation_deadlines.append(kwargs["deadline"])
        return result

    real_deadline_timeout = goalflight_worktree_pool._deadline_timeout

    def expire_allocation_deadline(deadline, **kwargs):
        if allocation_deadlines and deadline == allocation_deadlines[0]:
            return 0.0
        return real_deadline_timeout(deadline, **kwargs)

    index_deadlines: list[float] = []
    real_index = goalflight_worktree_gc.ledger_index_for_dir

    def capture_index_deadline(*args, **kwargs):
        index_deadlines.append(kwargs["deadline"])
        return real_index(*args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_registration_state",
        capture_deadline,
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_deadline_timeout", expire_allocation_deadline)
    monkeypatch.setattr(goalflight_worktree_gc, "ledger_index_for_dir", capture_index_deadline)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])

    repaired, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False, _dispatch_id="repairing-dispatch"
    )

    assert repaired == path and selected == base
    assert allocation_deadlines and index_deadlines
    assert any(deadline != allocation_deadlines[0] for deadline in index_deadlines)
    assert path.is_dir()


def test_initializing_repair_catches_cwd_entered_during_ledger_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(repo, "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(path), base)
    entrant: subprocess.Popen | None = None
    real_try_acquire = goalflight_ledger.StateLock.try_acquire

    def enter_during_wait(deadline_s: float, **kwargs):
        nonlocal entrant
        entrant = subprocess.Popen(["sleep", "30"], cwd=path)
        return real_try_acquire(deadline_s, **kwargs)

    monkeypatch.setattr(goalflight_ledger.StateLock, "try_acquire", enter_during_wait)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda _path, **_kwargs: (
            [(entrant.pid, str(path))] if entrant is not None else []
        ),
    )
    try:
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError, match="checkout cwd occupancy"):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False, _dispatch_id="repairing-dispatch"
            )
    finally:
        if entrant is not None:
            entrant.terminate()
            entrant.wait(timeout=5)

    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def test_initializing_repair_releases_ledger_lock_before_git_remove(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder("finished-elsewhere", tmp_path / "other-checkout", state="complete")
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(repo, "worktree", "add", "--no-checkout", "--detach", "--lock", "--reason", "initializing", str(path), base)
    acquired: list[goalflight_ledger.StateLock] = []
    real_try_acquire = goalflight_ledger.StateLock.try_acquire

    def track_lock(deadline_s: float, **kwargs):
        lock = real_try_acquire(deadline_s, **kwargs)
        if lock is not None:
            acquired.append(lock)
        return lock

    monkeypatch.setattr(goalflight_ledger.StateLock, "try_acquire", track_lock)
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    real_discard = goalflight_worktree_pool._discard_read_only_worktree

    def assert_ledger_released(project_root: Path, checkout: Path, **kwargs):
        assert acquired and all(not lock._acquired for lock in acquired)
        return real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_discard_read_only_worktree", assert_ledger_released)

    repaired, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False, _dispatch_id="repairing-dispatch"
    )

    assert repaired == path and selected == base


def test_missing_locked_initializing_read_only_worktree_is_repaired(tmp_path: Path) -> None:
    repo = make_repo(tmp_path)
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder(
        "finished-elsewhere", tmp_path / "other-checkout", state="complete"
    )
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(
        repo,
        "worktree",
        "add",
        "--no-checkout",
        "--detach",
        "--lock",
        "--reason",
        "initializing",
        str(path),
        base,
    )
    shutil.rmtree(path)

    repaired, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "repair-missing-initializer", base=base, reap=False
    )

    assert hold is None
    assert repaired == path and selected == base
    assert path.is_dir()
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


def test_registered_read_only_worktree_without_initializer_lock_is_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    goalflight_ledger.runs_dir(create=True)
    record_read_only_holder(
        "finished-elsewhere", tmp_path / "other-checkout", state="complete"
    )
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True)
    git(repo, "worktree", "add", "--detach", str(path), base)
    marker = path / "tracked.txt"
    before = marker.read_bytes()
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_seat_cwd_snapshot",
        lambda _path, **_kwargs: [],
    )

    bound, selected, hold = goalflight_worktree_pool.bind_read_only_worktree(
        repo, "reuse-unlocked-readonly", base=base, reap=False
    )

    assert hold is None
    assert bound == path and selected == base
    assert marker.read_bytes() == before
    assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")


def test_half_built_shared_read_only_checkout_is_rebuilt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_population_base(repo)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    stage_read_only_population_deletions(path)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(repo))],
    )
    record_read_only_holder(
        "finished-elsewhere", repo / "other-checkout", state="complete"
    )

    rebuilt, selected = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base
    )

    assert rebuilt == path
    assert selected == base
    assert git(rebuilt, "rev-parse", "HEAD") == base
    assert git(rebuilt, "status", "--porcelain") == ""


def test_staged_deletion_recovery_keeps_base_ownership_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: False,
    )
    base = add_read_only_population_base(repo)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    stage_read_only_population_deletions(path)
    goalflight_ledger.write_record(
        {
            "dispatch_id": "current-resume",
            "state": "running",
            "terminal_state": "unknown",
            "project_root": str(repo),
            "parent_dispatch_id": "lineage-parent",
        }
    )
    goalflight_ledger.write_record(
        {
            "dispatch_id": "unrelated-pathless-dispatch",
            "state": "running",
            "terminal_state": "unknown",
            "project_root": str(repo),
        }
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="shared read-only worktree .* is not clean",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False, _dispatch_id="current-resume"
        )

    assert path.is_dir()
    assert git(path, "status", "--porcelain")


def test_half_built_shared_read_only_checkout_with_live_holder_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_population_base(repo)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    stage_read_only_population_deletions(path)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [(os.getpid(), str(repo))],
    )
    record_read_only_holder("live-reviewer", path)

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="shared read-only worktree .* is not clean",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)

    assert path.is_dir()
    assert git(path, "status", "--porcelain")


def test_half_built_shared_read_only_checkout_with_unknown_holder_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_population_base(repo)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(repo, base=base)
    stage_read_only_population_deletions(path)
    before = git(path, "status", "--porcelain")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "read_only_worktree_usage",
        lambda *_args, **_kwargs: {
            "verdict": goalflight_worktree_pool.UNKNOWN,
            "reason": "test ledger unreadable",
        },
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="shared read-only worktree .* is not clean",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert path.is_dir()
    assert git(path, "status", "--porcelain") == before


def test_initializing_read_only_symlink_cannot_discard_pooled_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "readonly-symlink-target", base=base
    )
    target = lease.path
    lease.release()
    git(repo, "worktree", "lock", "--reason", "initializing", str(target))
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(target, target_is_directory=True)
    target_head = git(target, "rev-parse", "HEAD")
    target_status = git(target, "status", "--porcelain")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_is_unheld",
        lambda *_args, **_kwargs: True,
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="refusing to repair initializing read-only worktree",
    ):
        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

    assert path.is_symlink()
    assert target.is_dir()
    assert git(target, "rev-parse", "HEAD") == target_head
    assert git(target, "status", "--porcelain") == target_status
    assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")


def configure_read_only_pool_test(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, repo: Path
) -> None:
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    clock = _AdvancingDeadlineClock()
    monkeypatch.setattr(goalflight_worktree_pool, "time", clock)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: []
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_native_process_cwd_snapshot",
        lambda **_kwargs: [],
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_repair_cwd_snapshot",
        lambda **_kwargs: [],
    )


class _ReadOnlyPopulationStub:
    """Create a partial checkout and inject a deterministic population outcome."""

    def __init__(self, repo: Path, outcome: str, *, retain_lock: bool = False) -> None:
        self.repo = repo
        self.outcome = outcome
        self.retain_lock = retain_lock
        self.lock_fd: int | None = None
        self.add_calls = 0
        self._injected = False

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        real_git = goalflight_worktree_pool._git

        def inject(cwd: Path, *args: str, **kwargs):
            command = args
            while command[:1] == ("-c",) and len(command) >= 2:
                command = command[2:]
            if command[:2] != ("worktree", "add"):
                return real_git(cwd, *args, **kwargs)

            self.add_calls += 1
            if self._injected:
                return real_git(cwd, *args, **kwargs)
            self._injected = True
            result = real_git(cwd, *args, **kwargs)
            checkout = Path(command[-2])
            if "--no-checkout" in command:
                real_git(checkout, "reset", "--hard", "HEAD")
            if "--lock" not in command:
                real_git(
                    self.repo,
                    "worktree",
                    "lock",
                    "--reason",
                    "initializing",
                    str(checkout),
                )
            tracked = real_git(
                checkout, "ls-tree", "-r", "--name-only", "HEAD"
            ).splitlines()
            real_git(checkout, "rm", *tracked[:4])
            (checkout / "population-live.txt").write_text(
                "partial population\n", encoding="utf-8"
            )
            if self.retain_lock:
                inherited_fds = kwargs.get("pass_fds", ())
                if not inherited_fds:
                    raise AssertionError("population did not receive the allocation lock fd")
                self.lock_fd = os.dup(inherited_fds[0])
            if self.outcome == "timeout":
                raise subprocess.TimeoutExpired(
                    ["git", *args], kwargs.get("timeout") or 1.0
                )
            if self.outcome == "uncertain":
                raise goalflight_subprocess.ProcessGroupTerminationUncertain(
                    ["git", *args], kwargs.get("timeout") or 1.0
                )
            if self.outcome != "dirty":
                raise AssertionError(f"unknown injected population outcome: {self.outcome}")
            return result

        monkeypatch.setattr(goalflight_worktree_pool, "_git", inject)

    def release(self) -> None:
        if self.lock_fd is not None:
            os.close(self.lock_fd)
            self.lock_fd = None


def wait_for_test_file(path: Path, *, timeout: float = 10.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file():
            return path.read_text(encoding="utf-8").strip()
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {path}")


def test_surviving_population_child_keeps_allocation_lock_for_next_allocator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    population = _ReadOnlyPopulationStub(repo, "uncertain", retain_lock=True)
    population.install(monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 5.0)
    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    discard_calls: list[Path] = []

    def record_discard(project_root: Path, checkout: Path, **kwargs) -> None:
        discard_calls.append(checkout)
        real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", record_discard
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="process termination is uncertain",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert population.lock_fd is not None
        assert path.is_dir()
        assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain")

        monkeypatch.setattr(
            goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 0.25
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="read-only allocation lock wait expired",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert discard_calls == []
        assert path.is_dir()
        assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain")
    finally:
        population.release()
        if path.exists():
            real_discard(repo, path)


def test_read_only_add_timeout_kills_population_group_and_retains_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (True, None, "/*\n"),
    )
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    population = _ReadOnlyPopulationStub(repo, "timeout")
    population.install(monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_REAP_TIMEOUT_S", 3.0)
    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    discard_calls: list[Path] = []

    def record_discard(project_root: Path, checkout: Path, **kwargs) -> None:
        discard_calls.append(checkout)
        real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", record_discard
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="timed out.*retaining",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

        assert population.add_calls == 1
        assert discard_calls == []
        assert path.is_dir()
        assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain")
    finally:
        population.release()
        if path.exists():
            real_discard(repo, path)


def test_later_allocator_rebuilds_checkout_retained_after_population_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_cow_prepare_outside_locks",
        lambda *_args, **_kwargs: (
            True, goalflight_worktree_pool._NO_COW_TEMPLATE, "/*\n",
        ),
    )
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    population = _ReadOnlyPopulationStub(repo, "timeout")
    population.install(monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_REAP_TIMEOUT_S", 3.0)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 0.5)
    discard = goalflight_worktree_pool._discard_read_only_worktree
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="timed out.*retaining",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

        assert population.add_calls == 1
        assert path.is_dir()
        assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")

        record_read_only_holder(
            "finished-elsewhere", repo / "other-checkout", state="complete"
        )
        rebuilt, rebuilt_base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

        assert rebuilt == path
        assert rebuilt_base == base
        assert population.add_calls == 2
        assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain") == ""
        assert (path / "population-base-0.txt").is_file()
    finally:
        population.release()
        if path.exists():
            discard(repo, path)


def test_failed_population_retains_checkout_until_escaped_child_releases_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    hooks = tmp_path / "repo-hooks"
    hooks.mkdir()
    hook_marker = tmp_path / "post-checkout-hook-ran"
    hook = hooks / "post-checkout"
    hook.write_text(
        "#!/bin/sh\nprintf invoked > \"$GF_TEST_HOOK_MARKER\"\n",
        encoding="utf-8",
    )
    hook.chmod(0o755)
    git(repo, "config", "core.hooksPath", str(hooks))
    monkeypatch.setenv("GF_TEST_HOOK_MARKER", str(hook_marker))
    population = _ReadOnlyPopulationStub(repo, "uncertain", retain_lock=True)
    population.install(monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_REAP_TIMEOUT_S", 3.0)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 0.25)
    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    real_quarantine = goalflight_worktree_pool._quarantine_partial_read_only_worktree
    discard_calls: list[Path] = []
    quarantine_calls: list[Path] = []

    def record_quarantine(project_root: Path, root: Path, checkout: Path, **kwargs):
        quarantine_calls.append(checkout)
        return real_quarantine(project_root, root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_quarantine_partial_read_only_worktree",
        record_quarantine,
    )

    def record_discard(project_root: Path, checkout: Path, **kwargs) -> None:
        discard_calls.append(checkout)
        real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", record_discard
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="failed; retaining",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

        assert population.lock_fd is not None
        assert discard_calls == []
        assert path.is_dir()
        assert "locked initializing" in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain")
        assert not hook_marker.exists()

        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="allocation lock wait expired",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert discard_calls == []
        assert path.is_dir()

        population.release()
        monkeypatch.setattr(
            goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 3.0
        )
        record_read_only_holder(
            "finished-elsewhere", repo / "other-checkout", state="complete"
        )
        rebuilt, rebuilt_base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

        assert rebuilt == path
        assert rebuilt_base == base
        assert discard_calls == []
        assert quarantine_calls == [path]
        assert "locked initializing" not in git(repo, "worktree", "list", "--porcelain")
        assert git(path, "status", "--porcelain") == ""
        assert (path / "population-base-0.txt").is_file()
        quarantine = path.parent.parent / ".goalflight-readonly-quarantine"
        quarantined = list(quarantine.iterdir())
        assert len(quarantined) == 1
        assert quarantined[0].is_dir()
        assert not hook_marker.exists()
    finally:
        population.release()
        if path.exists():
            real_discard(repo, path)


def test_validation_failure_retains_checkout_until_filter_child_releases_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    configure_read_only_pool_test(tmp_path, monkeypatch, repo)
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    base = add_read_only_population_base(repo)
    path = goalflight_worktree_pool.read_only_worktree_root(repo) / base[:16]
    population = _ReadOnlyPopulationStub(repo, "dirty", retain_lock=True)
    population.install(monkeypatch)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_REAP_TIMEOUT_S", 3.0)
    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 0.25)
    real_discard = goalflight_worktree_pool._discard_read_only_worktree
    discard_calls: list[Path] = []
    real_quarantine = goalflight_worktree_pool._quarantine_partial_read_only_worktree
    quarantine_calls: list[Path] = []

    def record_quarantine(project_root: Path, root: Path, checkout: Path, **kwargs):
        quarantine_calls.append(checkout)
        return real_quarantine(project_root, root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_quarantine_partial_read_only_worktree",
        record_quarantine,
    )

    def record_discard(project_root: Path, checkout: Path, **kwargs) -> None:
        discard_calls.append(checkout)
        real_discard(project_root, checkout, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_discard_read_only_worktree", record_discard
    )
    try:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="validation failed; retaining",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )

        assert population.add_calls == 1
        assert population.lock_fd is not None
        assert discard_calls == []
        assert path.is_dir()
        assert goalflight_worktree_pool._read_only_staged_deletion_signature(
            path, deadline=time.monotonic() + 3.0
        )
        assert git(path, "status", "--porcelain")

        with pytest.raises(
            goalflight_worktree_pool.WorktreeReadOnlyLockTimeout,
            match="allocation lock wait expired",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert discard_calls == []
        assert path.is_dir()

        population.release()
        monkeypatch.setattr(
            goalflight_worktree_pool, "READ_ONLY_ALLOCATION_WAIT_S", 3.0
        )
        record_read_only_holder(
            "finished-filter", repo / "other-checkout", state="complete"
        )
        rebuilt, rebuilt_base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )

        assert rebuilt == path
        assert rebuilt_base == base
        assert population.add_calls == 2
        assert discard_calls == []
        assert quarantine_calls == [path]
        assert git(path, "status", "--porcelain") == ""
        assert (path / "population-base-0.txt").is_file()
    finally:
        population.release()
        if path.exists():
            real_discard(repo, path)


def test_shared_hold_recheck_uses_bounded_git_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        base = add_read_only_base(repo, 0)
        writer = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "writer-timeout", base=base
        )
        seat = writer.path
        finish_seat_holder(writer)
        real_git_proc = goalflight_worktree_pool._git_proc
        status_timeouts: list[float | None] = []

        def timed_status(cwd: Path, *args: str, **kwargs):
            if cwd.resolve() == seat.resolve() and args and args[0] == "status":
                status_timeouts.append(kwargs.get("timeout"))
                return subprocess.CompletedProcess(
                    ["git", *args], 124, "", "git command timed out"
                )
            return real_git_proc(cwd, *args, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", timed_status)
        hold = goalflight_worktree_pool._try_acquire_shared_read_only_seat(
            repo, seat, base, "review-timeout"
        )

        assert hold is None
        assert status_timeouts == [goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S]


@pytest.mark.parametrize("mode", ["clean", "dirty", "unknown", "other-unknown"])
def test_shared_read_only_cleanliness_retries_slow_git_status_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    path, _base = goalflight_worktree_pool.shared_read_only_worktree(
        repo, base=base, reap=False
    )
    if mode == "dirty":
        (path / "dirty.txt").write_text("keep me\n", encoding="utf-8")

    monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_GIT_TIMEOUT_S", 0.25)
    real_git_proc = goalflight_worktree_pool._git_proc
    status_timeouts: list[float] = []
    signature_deadlines: list[tuple[float, float]] = []
    real_signature = goalflight_worktree_pool._read_only_staged_deletion_signature

    def slow_git_status(cwd: Path, *args: str, **kwargs):
        if args[:1] == ("status",):
            timeout = float(kwargs.get("timeout") or 0.0)
            if kwargs.get("deadline") is not None:
                timeout = min(timeout, goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S)
            status_timeouts.append(timeout)
            if len(status_timeouts) == 1 or mode == "unknown":
                time.sleep(timeout + 0.005)
                return subprocess.CompletedProcess(
                    ["git", *args], 124, "", "git command timed out"
                )
            if mode == "other-unknown":
                return subprocess.CompletedProcess(
                    ["git", *args], 1, "", "fatal: status failed for real"
                )
            if mode == "clean":
                time.sleep(min(0.3, timeout / 2))
                return subprocess.CompletedProcess(["git", *args], 0, "", "")
            if mode == "dirty" and len(status_timeouts) == 2:
                time.sleep(min(0.3, timeout / 2))
                return subprocess.CompletedProcess(
                    ["git", *args], 0, "?? dirty.txt\0", ""
                )
        return real_git_proc(cwd, *args, **kwargs)

    def spy_signature(worktree_path: Path, *, deadline: float) -> bool:
        signature_deadlines.append((deadline, time.monotonic()))
        return real_signature(worktree_path, deadline=deadline)

    monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", slow_git_status)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_staged_deletion_signature",
        spy_signature,
    )

    if mode == "clean":
        checkout, selected = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base, reap=False
        )
        assert checkout == path
        assert selected == base
        assert signature_deadlines == []
    elif mode == "dirty":
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="not clean: worktree has uncommitted or untracked files",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert (path / "dirty.txt").is_file()
        assert len(signature_deadlines) == 1
        recovery_deadline, seen_at = signature_deadlines[0]
        remaining = recovery_deadline - seen_at
        assert remaining > goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S * (
            39.5 / (4.5 + 5.3)
        )
        assert remaining <= goalflight_worktree_pool.READ_ONLY_REAP_TIMEOUT_S
    elif mode == "other-unknown":
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match=(
                r"not clean: git status failed \(fatal: status failed for real\), "
                r"so cleanliness is unknown"
            ),
        ) as raised:
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert "under load" not in str(raised.value)
        assert len(signature_deadlines) == 1
        recovery_deadline, seen_at = signature_deadlines[0]
        remaining = recovery_deadline - seen_at
        assert remaining > goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S * (
            39.5 / (4.5 + 5.3)
        )
        assert remaining <= goalflight_worktree_pool.READ_ONLY_REAP_TIMEOUT_S
    else:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match=r"cleanliness unknown under load after \d+\.\d+s: git status failed",
        ):
            goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=base, reap=False
            )
        assert signature_deadlines == []

    assert len(status_timeouts) >= 2
    assert status_timeouts[1] == (
        goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S * (39.5 / (4.5 + 5.3))
    )


def test_shared_hold_rejects_parent_lock_symlink(tmp_path: Path) -> None:
    if os.name == "nt":
        pytest.skip("symlink race test requires POSIX links")
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "writer-parent-lock-race", base=base
    )
    seat = writer.path
    finish_seat_holder(writer)
    lock_path = goalflight_worktree_pool.worktree_lock_path_for_path(repo, seat)
    parent = lock_path.parent
    backup = parent.with_name(parent.name + ".real")
    replacement = tmp_path / "unrelated-locks"
    replacement.mkdir()
    (replacement / lock_path.name).touch()
    parent.rename(backup)
    parent.symlink_to(replacement, target_is_directory=True)
    try:
        assert goalflight_worktree_pool._try_acquire_shared_read_only_seat(
            repo, seat, base, "review-parent-lock-race"
        ) is None
    finally:
        parent.unlink()
        backup.rename(parent)


def test_shared_hold_rejects_replaced_lock_parent_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.name == "nt":
        pytest.skip("lock identity race test requires POSIX file replacement")
    repo = make_repo(tmp_path)
    base = add_read_only_base(repo, 0)
    writer = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "writer-parent-identity-race", base=base
    )
    seat = writer.path
    finish_seat_holder(writer)
    original = goalflight_worktree_pool._registered_pool_seat_lock_info
    swapped: dict[str, Path] = {}

    def race(path: str | Path, *, project_root: Path):
        info = original(path, project_root=project_root)
        if info[0] == goalflight_worktree_pool.YES:
            lock_path = info[2]
            assert lock_path is not None
            parent = lock_path.parent
            backup = parent.with_name(parent.name + ".real")
            parent.rename(backup)
            parent.mkdir()
            (parent / lock_path.name).touch()
            swapped.update(parent=parent, backup=backup)
        return info

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_registered_pool_seat_lock_info",
        race,
    )
    try:
        hold = goalflight_worktree_pool._try_acquire_shared_read_only_seat(
            repo, seat, base, "review-parent-identity-race"
        )
        if hold is not None:
            hold.release()
        assert hold is None
    finally:
        swapped["parent"].joinpath(seat.name + ".lock").unlink()
        swapped["parent"].rmdir()
        swapped["backup"].rename(swapped["parent"])


def test_two_read_only_reviews_share_detached_checkout_without_holding_writer_seat() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        root = Path(td)
        repo = make_repo(root)
        base = add_read_only_base(repo, 0)
        writer = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "writer-shared", base=base
        )
        finish_seat_holder(writer)
        first_path, _selected, first_hold = goalflight_worktree_pool.bind_read_only_worktree(
            repo, "review-one", base=base
        )
        second_path, _selected, second_hold = goalflight_worktree_pool.bind_read_only_worktree(
            repo, "review-two", base=base
        )
        assert first_path == second_path
        assert first_path.parent.name == goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        assert first_path != writer.path
        assert first_hold is None and second_hold is None
        try:
            assert git(writer.path, "rev-parse", "HEAD") == base
        finally:
            if first_hold is not None:
                first_hold.release()
            if second_hold is not None:
                second_hold.release()

        crash_code = (
            "import os, sys; "
            "sys.path.insert(0, sys.argv[1]); "
            "from pathlib import Path; "
            "import goalflight_worktree_pool as p; "
            "h = p.try_acquire_read_only_pool_seat(Path(sys.argv[2]), Path(sys.argv[3]), 'review-crash', base_commit=sys.argv[4]); "
            "assert h is not None; os.kill(os.getpid(), 9)"
        )
        env = os.environ.copy()
        env["GOALFLIGHT_CAPACITY_CONF"] = os.devnull
        env["GOALFLIGHT_WORKTREE_SEATS"] = "1"
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                crash_code,
                str(ROOT / "scripts"),
                str(repo),
                str(writer.path),
                base,
            ],
            env=env,
        )
        assert child.wait(timeout=10) == -signal.SIGKILL
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "writer-after-crash"
        )
        replacement.release()


def test_read_only_exclude_gets_fresh_deadline_after_cow_and_lock_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    real_monotonic = time.monotonic
    offset = 0.0

    def monotonic() -> float:
        return real_monotonic() + offset

    monkeypatch.setattr(goalflight_worktree_pool.time, "monotonic", monotonic)
    real_lock = goalflight_worktree_pool._read_only_allocation_lock

    def slow_cow_prepare(*_args, **_kwargs):
        nonlocal offset
        offset += 20.0
        return False, None, None

    @contextlib.contextmanager
    def slow_lock(*args, **kwargs):
        nonlocal offset
        with real_lock(*args, **kwargs) as lock:
            offset += 15.0
            yield lock

    exclude_timeouts = []
    monkeypatch.setattr(
        goalflight_worktree_pool, "_cow_prepare_outside_locks", slow_cow_prepare
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_read_only_allocation_lock", slow_lock)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_exclude_managed_worktrees",
        lambda _root, *, timeout=None, deadline=None: exclude_timeouts.append(
            (timeout, deadline)
        ),
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_path_presence", lambda _path: "present")
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_read_only_worktree_registration_state",
        lambda *_args, **_kwargs: (True, False, False),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_read_only_seat_matches", lambda *_args, **_kwargs: True
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_verify_existing_seat", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "check_seat_cleanliness",
        lambda *_args, **_kwargs: {"verdict": goalflight_worktree_pool.YES, "reason": "clean"},
    )
    real_git = goalflight_worktree_pool._git

    def verify_head(cwd: Path, *args: str, **kwargs):
        if args == ("rev-parse", "HEAD^{commit}"):
            return base
        return real_git(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git", verify_head)

    goalflight_worktree_pool.shared_read_only_worktree(repo, base=base, reap=False)

    assert len(exclude_timeouts) == 1
    assert exclude_timeouts[0][0] == 5.0
    assert exclude_timeouts[0][1] > time.monotonic()


def test_read_only_exclude_timeout_retries_then_remains_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    exclude_timeouts = []
    backoffs = []

    def timeout_exclude(
        _root: Path,
        *,
        timeout: float | None = None,
        deadline: float | None = None,
    ) -> None:
        exclude_timeouts.append(timeout)
        raise goalflight_worktree_pool.WorktreeSeatError(
            "git rev-parse --git-path info/exclude failed: git command timed out"
        )

    monkeypatch.setattr(
        goalflight_worktree_pool, "_cow_prepare_outside_locks", lambda *_a, **_k: (False, None, None)
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_exclude_managed_worktrees", timeout_exclude)
    # Keep subprocess polling sleeps out of the exclusion-retry spy.
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(
            monotonic=time.monotonic, monotonic_ns=time.monotonic_ns,
            time=time.time, time_ns=time.time_ns,
            sleep=backoffs.append,
        ),
    )

    with pytest.raises(
        goalflight_worktree_pool.WorktreeCwdRefused,
        match="read-only review checkout unavailable:.*git command timed out",
    ):
        goalflight_worktree_pool.bind_read_only_worktree(
            repo, "review-timeout", base=base, reap=False
        )

    assert exclude_timeouts == [5.0, 5.0]
    assert backoffs == [0.05]


def test_read_only_finished_checkouts_are_reaped_on_next_allocation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", lambda *_args, **_kwargs: False
    )
    monkeypatch.setattr(goalflight_worktree_pool, "_native_process_cwd_snapshot", lambda **_kwargs: [])
    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", lambda **_kwargs: [])
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        paths = []
        for index in range(7):
            path, _base = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=add_read_only_base(repo, index)
            )
            paths.append(path)
            record_read_only_holder(f"readonly-finished-{index}", path, state="complete")
            os.utime(path, (index + 1, index + 1))

        assert not paths[0].exists()
        assert not paths[1].exists()
        assert all(path.exists() for path in paths[2:])
        assert len(read_only_worktrees(repo)) == 5


@pytest.mark.parametrize(
    "verdict",
    [
        goalflight_worktree_pool.YES,
        goalflight_worktree_pool.NO,
        goalflight_worktree_pool.UNKNOWN,
    ],
)
def test_pin_worktree_head_before_remove_handles_reachability_verdicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verdict: str
) -> None:
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), head)

    existing_ref = "refs/goalflight/keep/existing/head"
    if verdict == goalflight_worktree_pool.YES:
        git(repo, "update-ref", existing_ref, head)
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "keep_ref_containing_commit",
            lambda *_args, **_kwargs: {
                "verdict": goalflight_worktree_pool.YES,
                "reason": f"commit is preserved by {existing_ref}",
                "keep_ref": existing_ref,
            },
        )
    elif verdict == goalflight_worktree_pool.UNKNOWN:
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "keep_ref_containing_commit",
            lambda *_args, **_kwargs: {
                "verdict": goalflight_worktree_pool.UNKNOWN,
                "reason": (
                    "keep-ref reachability could not be checked "
                    "(git command timed out)"
                ),
                "keep_ref": None,
            },
        )

    keep_ref, error = goalflight_worktree_pool.pin_worktree_head_before_remove(
        repo, seat, dispatch_id=f"pin-{verdict}"
    )

    assert error is None
    assert keep_ref
    assert git(repo, "rev-parse", "--verify", f"{keep_ref}^{{commit}}") == head
    if verdict == goalflight_worktree_pool.YES:
        assert keep_ref == existing_ref
    else:
        assert keep_ref.startswith(f"refs/goalflight/keep/pin-{verdict}/")


def test_keep_ref_containment_checks_candidate_ancestry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    tree = git(repo, "rev-parse", "HEAD^{tree}")
    unrelated = git(repo, "commit-tree", tree, "-m", "unrelated")
    unrelated_ref = "refs/goalflight/keep/a-unrelated"
    target_ref = "refs/goalflight/keep/z-target"
    git(repo, "update-ref", unrelated_ref, unrelated)
    git(repo, "update-ref", target_ref, head)

    commands: list[tuple[str, ...]] = []
    real_git_proc = pool._git_proc

    def observe(cwd: Path, *args: str, **kwargs):
        commands.append(args)
        return real_git_proc(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git_proc", observe)
    result = pool.keep_ref_containing_commit(repo, head)

    assert result == {
        "verdict": pool.YES,
        "reason": f"commit is preserved by {target_ref}",
        "keep_ref": target_ref,
    }
    assert len([args for args in commands if args[:1] == ("merge-base",)]) == 2
    assert not any("--contains" in arg for args in commands for arg in args)


def test_target_branch_keep_ref_check_uses_candidate_ancestry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    tree = git(repo, "rev-parse", "HEAD^{tree}")
    target = git(repo, "commit-tree", tree, "-m", "target")
    git(repo, "update-ref", "refs/heads/target", target)
    git(repo, "update-ref", "refs/goalflight/keep/target", target)

    commands: list[tuple[str, ...]] = []
    real_git_proc = pool._git_proc

    def observe(cwd: Path, *args: str, **kwargs):
        commands.append(args)
        return real_git_proc(cwd, *args, **kwargs)

    monkeypatch.setattr(pool, "_git_proc", observe)

    assert pool._pin_existing_target_branch(
        repo, branch="target", base_commit=base, keep_id="pin-target"
    ) is None
    assert any(args[:1] == ("merge-base",) for args in commands)
    assert not any("--contains" in arg for args in commands for arg in args)


def test_pin_worktree_head_with_infinite_deadline_runs_git_without_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), head)
    run = goalflight_subprocess.run_with_deadline
    commands = []

    def observe(argv, **kwargs):
        commands.append(argv)
        assert kwargs.get("deadline") is None
        assert kwargs.get("timeout") is None
        return run(argv, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", observe)
    deadline = float("inf")
    assert pool._deadline_timeout(deadline) is None
    keep_ref, error = pool.pin_worktree_head_before_remove(
        repo, seat, deadline=deadline, timeout=pool._deadline_timeout(deadline)
    )

    assert error is None and keep_ref
    assert any("for-each-ref" in command for command in commands)
    assert any("update-ref" in command for command in commands)
    assert git(repo, "rev-parse", "--verify", f"{keep_ref}^{{commit}}") == head


def test_pin_worktree_head_before_remove_fails_closed_on_expired_deadline(
    tmp_path: Path,
) -> None:
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), head)

    keep_ref, error = goalflight_worktree_pool.pin_worktree_head_before_remove(
        repo, seat, deadline=time.monotonic() - 1
    )

    assert keep_ref is None
    assert error == "pin deadline expired before resolving checkout HEAD"


def test_pin_skips_reachability_when_deadline_cannot_fit_reserve(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), head)

    def unexpected_reachability_check(*_args, **_kwargs):
        pytest.fail("reachability check must be skipped without the pin reserve")

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "keep_ref_containing_commit",
        unexpected_reachability_check,
    )
    deadline = time.monotonic() + goalflight_worktree_pool.PIN_RESERVE_S - 1

    keep_ref, error = goalflight_worktree_pool.pin_worktree_head_before_remove(
        repo, seat, dispatch_id="pin-short-budget", deadline=deadline
    )

    assert error is None
    assert keep_ref
    assert git(repo, "rev-parse", "--verify", f"{keep_ref}^{{commit}}") == head


def test_pin_worktree_head_before_remove_fails_closed_after_update_ref_race(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    head = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), head)
    verdicts = iter((goalflight_worktree_pool.NO, goalflight_worktree_pool.UNKNOWN))
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "keep_ref_containing_commit",
        lambda *_args, **_kwargs: {
            "verdict": next(verdicts),
            "reason": (
                "keep-ref reachability could not be checked "
                "(git command timed out)"
            ),
            "keep_ref": None,
        },
    )
    real_git_proc = goalflight_worktree_pool._git_proc

    def fail_update_ref(cwd: Path, *args: str, **kwargs):
        if args[:1] == ("update-ref",):
            return subprocess.CompletedProcess(
                ["git", *args], 1, "", "injected failure"
            )
        return real_git_proc(cwd, *args, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", fail_update_ref)

    keep_ref, error = goalflight_worktree_pool.pin_worktree_head_before_remove(
        repo, seat, dispatch_id="pin-race"
    )

    assert keep_ref is None
    assert error == "cannot durably create keep ref"


def test_remint_reused_seat_pins_head_when_reachability_is_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    worktree_root = repo / "worktrees"
    worktree_root.mkdir()
    seat = worktree_root / "s-1"
    old_branch = pool.seat_branch_name("pin-unknown-before")
    git(repo, "worktree", "add", "-b", old_branch, str(seat), base)
    (seat / "unique.txt").write_text("unique head\n", encoding="utf-8")
    git(seat, "add", "unique.txt")
    git(seat, "commit", "-m", "unique seat head")
    old_head = git(seat, "rev-parse", "HEAD")
    occupancy = pool._install_created_occupancy_lock(seat, "pin-unknown-before")
    reachability_deadlines: list[float] = []
    reachability_finished: list[float] = []
    pin_finished: list[float] = []

    def wait_for_reachability_deadline(
        _project_root: Path, _commit: str, *, deadline: float | None, **_kwargs
    ):
        assert deadline is not None
        reachability_deadlines.append(deadline)
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.05, remaining))
        reachability_finished.append(time.monotonic())
        return {
            "verdict": pool.UNKNOWN,
            "reason": (
                "keep-ref reachability could not be checked "
                "(git command timed out)"
            ),
            "keep_ref": None,
        }

    monkeypatch.setattr(
        pool, "keep_ref_containing_commit", wait_for_reachability_deadline
    )
    real_retire = pool._retire_seat_worktree
    observed_pin: list[str] = []

    def verify_pin_before_retire(project_root: Path, worktree_path: Path, **kwargs):
        refs = git(
            project_root,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/",
        ).splitlines()
        pinned = [
            ref for ref in refs if git(project_root, "rev-parse", ref) == old_head
        ]
        assert pinned
        pin_finished.append(time.monotonic())
        assert pin_finished[-1] < reachability_deadlines[-1] + pool.PIN_RESERVE_S
        observed_pin.extend(pinned)
        return real_retire(project_root, worktree_path, **kwargs)

    monkeypatch.setattr(pool, "_retire_seat_worktree", verify_pin_before_retire)
    try:
        pool._remint_reused_seat(
            repo,
            seat,
            branch=pool.seat_branch_name("pin-unknown-after"),
            base_commit=base,
            keep_id="pin-unknown-after",
            cow_plan=(False, None, None),
            occupancy_lock=occupancy,
        )
        assert observed_pin
        assert reachability_finished[0] >= reachability_deadlines[0]
        assert git(seat, "rev-parse", "HEAD") == base
        assert git(repo, "rev-parse", observed_pin[0]) == old_head
    finally:
        occupancy.release()


def test_read_only_reaper_reports_non_deadline_pin_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    seat = tmp_path / "seat"
    monkeypatch.setattr(
        pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        pool,
        "pin_worktree_head_before_remove",
        lambda *_args, **_kwargs: (None, "cannot durably create keep ref"),
    )

    removed, blockers, deadline_expired = pool._remove_read_only_reap_candidate_locked(
        repo,
        seat,
        deadline=time.monotonic() + 30,
        ledger_index=None,
        ledger_stamp=None,
        process_cwd_census=None,
        fresh_process_cwd_census=None,
        open_file_census=None,
    )

    assert removed is False
    assert blockers == [
        "read-only pin failed; retaining checkout (cannot durably create keep ref)"
    ]
    assert deadline_expired is False


def test_read_only_reaper_pins_detached_head_before_remove() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        base = add_read_only_base(repo, 0)
        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=base
        )
        (path / "detached-only.txt").write_text("keep this commit\n")
        git(path, "add", "detached-only.txt")
        git(path, "commit", "-m", "detached-only")
        head = git(path, "rev-parse", "HEAD")
        record_read_only_holder("finished-pin", path, state="complete")
        os.utime(path, (1, 1))

        prior_keep = goalflight_worktree_pool.READ_ONLY_WORKTREE_KEEP
        goalflight_worktree_pool.READ_ONLY_WORKTREE_KEEP = 0
        try:
            goalflight_worktree_pool.reap_read_only_worktrees(repo)
        finally:
            goalflight_worktree_pool.READ_ONLY_WORKTREE_KEEP = prior_keep

        assert not path.exists()
        keep_refs = git(
            repo,
            "for-each-ref",
            "--format=%(refname)",
            "refs/goalflight/keep/",
        ).splitlines()
        keep_refs = [ref for ref in keep_refs if ref.startswith("refs/goalflight/keep/gc-")]
        assert any(git(repo, "rev-parse", ref) == head for ref in keep_refs)


def test_read_only_in_use_checkout_survives_the_cap() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        paths = []
        for index in range(6):
            path, _base = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=add_read_only_base(repo, index)
            )
            paths.append(path)
            os.utime(path, (index + 1, index + 1))
            if index == 0:
                record_read_only_holder("readonly-live", path)

        assert paths[0].exists()
        assert len(read_only_worktrees(repo)) == 6


def test_claimless_waiting_read_only_row_does_not_pin_reaper(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    path, _base = pool.shared_read_only_worktree(
        repo, base=add_read_only_base(repo, 0), reap=False
    )
    os.utime(path, (1, 1))
    record_read_only_waiter("claimless-read-only-waiter", repo)
    monkeypatch.setattr(pool, "READ_ONLY_WORKTREE_KEEP", 0)
    monkeypatch.setattr(pool, "READ_ONLY_WORKTREE_GRACE_S", 0)

    removed = pool._reap_read_only_worktrees(
        repo,
        root=path.parent,
        requested_path=None,
        deadline=time.monotonic() + 60,
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
        max_checks=None,
    )

    assert removed == 1
    assert not path.exists()


def test_claimed_waiting_read_only_row_keeps_its_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    path, _base = pool.shared_read_only_worktree(
        repo, base=add_read_only_base(repo, 0), reap=False
    )
    os.utime(path, (1, 1))
    record_read_only_waiter("claimed-read-only-waiter", repo, worktree_path=path)
    monkeypatch.setattr(pool, "READ_ONLY_WORKTREE_KEEP", 0)
    monkeypatch.setattr(pool, "READ_ONLY_WORKTREE_GRACE_S", 0)

    removed = pool._reap_read_only_worktrees(
        repo,
        root=path.parent,
        requested_path=None,
        deadline=time.monotonic() + 60,
        process_cwd_census=lambda: [],
        fresh_process_cwd_census=lambda: [],
        open_file_census=lambda _path: False,
        max_checks=None,
    )

    assert removed == 0
    assert path.is_dir()


def test_claim_racing_with_read_only_removal_is_seen_by_locked_recheck(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    path, _base = pool.shared_read_only_worktree(
        repo, base=add_read_only_base(repo, 0), reap=False
    )
    record_read_only_waiter("claim-race-read-only-waiter", repo)
    ledger_dir = goalflight_ledger.runs_dir(create=False)
    stale_index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir)
    original_lock = pool._read_only_allocation_lock
    claim_lock = original_lock(repo)
    claim_lock.__enter__()
    reaper_lock_attempted = threading.Event()
    checked_under_lock = threading.Event()
    reaper_lock_held = {"value": False}
    result: dict[str, tuple[bool, list[str], bool]] = {}
    errors: list[BaseException] = []

    @contextlib.contextmanager
    def observed_lock(*lock_args, **lock_kwargs):
        if threading.current_thread().name == "read-only-claim-race-reaper":
            reaper_lock_attempted.set()
        with original_lock(*lock_args, **lock_kwargs) as lock_file:
            if threading.current_thread().name == "read-only-claim-race-reaper":
                reaper_lock_held["value"] = True
            try:
                yield lock_file
            finally:
                reaper_lock_held["value"] = False

    original_usage = pool.read_only_worktree_usage

    def inspect_locked_usage(checkout, **kwargs):
        assert reaper_lock_held["value"] is True
        assert kwargs.get("allocation_lock_held") is True
        checked_under_lock.set()
        return original_usage(checkout, **kwargs)

    monkeypatch.setattr(pool, "_read_only_allocation_lock", observed_lock)
    monkeypatch.setattr(pool, "read_only_worktree_usage", inspect_locked_usage)
    monkeypatch.setattr(
        pool,
        "_read_only_worktree_git_lock_state",
        lambda *_args, **_kwargs: (False, None),
    )
    monkeypatch.setattr(
        pool,
        "pin_worktree_head_before_remove",
        lambda *_args, **_kwargs: ("refs/goalflight/keep/test", None),
    )

    def remove_candidate() -> None:
        try:
            result["value"] = pool._remove_read_only_reap_candidate(
                repo,
                path,
                deadline=time.monotonic() + 60,
                ledger_index=stale_index,
                ledger_stamp=None,
                process_cwd_census=lambda: [],
                fresh_process_cwd_census=lambda: [],
                open_file_census=lambda _path: False,
            )
        except BaseException as exc:
            errors.append(exc)

    reaper = threading.Thread(
        target=remove_candidate, name="read-only-claim-race-reaper"
    )
    try:
        reaper.start()
        assert reaper_lock_attempted.wait(5)
        record_read_only_waiter(
            "claim-race-read-only-waiter", repo, worktree_path=path
        )
    finally:
        claim_lock.__exit__(None, None, None)
        if reaper.ident is not None:
            reaper.join(timeout=30)

    assert not reaper.is_alive()
    assert errors == []
    assert checked_under_lock.is_set()
    removed, blockers, _expired = result["value"]
    assert removed is False
    assert any(
        "final ownership re-check retained checkout" in item for item in blockers
    )
    assert path.is_dir()


def test_read_only_allocation_grace_closes_ledger_registration_race(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
        first, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, 0)
        )
        stray = first.parent / "stray-not-registered"
        stray.mkdir()

        second, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, 1)
        )

        assert first.exists(), "fresh allocation must survive before ledger registration"
        assert second.exists()
        assert stray.is_dir(), "unregistered stray directories are never removed"


def test_unreadable_read_only_ledger_keeps_every_checkout() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        paths = []
        for index in range(5):
            path, _base = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=add_read_only_base(repo, index)
            )
            paths.append(path)
            os.utime(path, (index + 1, index + 1))
        runs = goalflight_ledger.runs_dir(create=True)
        (runs / "unreadable.json").write_text("{not json", encoding="utf-8")

        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, 5)
        )

        assert path.exists()
        assert all(item.exists() for item in paths)
        assert len(read_only_worktrees(repo)) == 6


def test_incomplete_nonterminal_ledger_keeps_every_checkout() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        paths = []
        for index in range(5):
            path, _base = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=add_read_only_base(repo, index)
            )
            paths.append(path)
            os.utime(path, (index + 1, index + 1))
        goalflight_ledger.write_record(
            {"dispatch_id": "incomplete-readonly-owner", "state": "running"}
        )

        path, _base = goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, 5)
        )

        assert path.exists()
        assert all(item.exists() for item in paths)
        assert len(read_only_worktrees(repo)) == 6


def test_dirty_read_only_checkout_is_kept_when_git_refuses_remove() -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        paths = []
        for index in range(5):
            path, _base = goalflight_worktree_pool.shared_read_only_worktree(
                repo, base=add_read_only_base(repo, index)
            )
            paths.append(path)
            os.utime(path, (index + 1, index + 1))
        dirty_file = paths[0] / "uncommitted.txt"
        dirty_file.write_text("keep me\n", encoding="utf-8")

        goalflight_worktree_pool.shared_read_only_worktree(
            repo, base=add_read_only_base(repo, 5)
        )

        assert paths[0].is_dir()
        assert dirty_file.read_text(encoding="utf-8") == "keep me\n"


def test_read_only_reaper_stops_after_bounded_git_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with tempfile.TemporaryDirectory() as td:
        repo = make_repo(Path(td))
        monkeypatch.setattr(goalflight_worktree_pool, "READ_ONLY_WORKTREE_KEEP", 0)
        root = repo / "worktrees" / goalflight_worktree_pool.READ_ONLY_WORKTREE_DIR
        root.mkdir(parents=True)
        paths = [root / "old-one", root / "old-two"]
        for path in paths:
            path.mkdir()
            os.utime(path, (1, 1))

        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_read_only_registered_worktrees",
            lambda _repo, **_kwargs: paths,
        )
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "read_only_worktree_usage",
            lambda _path, **_kwargs: {"verdict": goalflight_worktree_pool.YES},
        )
        calls: list[dict] = []

        def timed_out(_cwd: Path, *args: str, **kwargs):
            calls.append({"args": args, "timeout": kwargs.get("timeout")})
            raise goalflight_worktree_pool.WorktreeSeatError("git command timed out")

        monkeypatch.setattr(goalflight_worktree_pool, "_git", timed_out)
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "pin_worktree_head_before_remove",
            lambda *_args, **_kwargs: ("refs/goalflight/keep/test", None),
        )
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_read_only_worktree_git_lock_state",
            lambda *_args, **_kwargs: (False, None),
        )
        goalflight_worktree_pool._reap_read_only_worktrees(
            repo, root=root, requested_path=None, allocation_lock_held=True
        )

        assert len(calls) == 1
        assert calls[0]["args"] == ("worktree", "remove", str(paths[0]))
        assert 0 < calls[0]["timeout"] <= goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S
        assert all(path.is_dir() for path in paths)


def test_git_proc_subtracts_identity_guard_time_from_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, float | None]] = []
    clock = iter((100.0, 100.4))

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "guard_worktree_mutation",
        lambda *_args, **kwargs: calls.append(("guard", kwargs["timeout"])) or None,
    )
    monkeypatch.setattr(
        goalflight_worktree_pool.time,
        "monotonic",
        lambda: next(clock),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool.subprocess,
        "run",
        lambda *_args, **kwargs: (
            calls.append(("git", kwargs["timeout"]))
            or subprocess.CompletedProcess(["git"], 0, "", "")
        ),
    )

    result = goalflight_worktree_pool._git_proc(
        tmp_path, "checkout", "--detach", timeout=1.0
    )

    assert result is not None and result.returncode == 0
    assert calls[0] == ("guard", 1.0)
    assert calls[1][0] == "git"
    assert calls[1][1] is not None and 0.5 < calls[1][1] < 0.7


def test_population_git_command_allows_simulated_forty_second_read_tree(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = [100.0]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(monotonic=lambda: now[0], time_ns=lambda: 1_000_000_000),
    )
    guard_calls: list[dict] = []
    git_calls: list[dict] = []

    def guard(*_args, **kwargs):
        guard_calls.append(kwargs)
        return None

    def slow_read_tree(argv, **kwargs):
        git_calls.append(kwargs)
        assert argv == ["git", *goalflight_seat_cow._POPULATION_GIT_CONFIG, "read-tree", "HEAD"]
        assert kwargs["deadline"] == 100.0 + goalflight_worktree_pool.READ_ONLY_POPULATION_TIMEOUT_S
        assert kwargs["timeout"] >= 40.0
        now[0] += 40.0
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(goalflight_worktree_pool, "guard_worktree_mutation", guard)
    monkeypatch.setattr(
        goalflight_subprocess, "run_with_deadline", slow_read_tree
    )

    result = goalflight_worktree_pool._git_proc(
        tmp_path,
        "read-tree",
        "HEAD",
        timeout=goalflight_worktree_pool.READ_ONLY_POPULATION_TIMEOUT_S,
        deadline=100.0 + goalflight_worktree_pool.READ_ONLY_POPULATION_TIMEOUT_S,
        population=True,
    )

    assert result is not None and result.returncode == 0
    assert guard_calls == [{
        "timeout": goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S,
        "deadline": 100.0 + goalflight_worktree_pool.READ_ONLY_POPULATION_TIMEOUT_S,
    }]
    assert len(git_calls) == 1


def test_expired_population_deadline_keeps_identity_probe_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = [100.0]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(monotonic=lambda: now[0]),
    )
    identity_calls: list[tuple[float | None, float | None]] = []
    subprocess_calls: list[dict] = []

    def identity(cwd, *, timeout=None, deadline=None):
        identity_calls.append((timeout, deadline))
        return ("/git/worktree", "/git/common", str(cwd.resolve()))

    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_git_identity",
        identity,
    )
    monkeypatch.setattr(
        goalflight_subprocess,
        "run_with_deadline",
        lambda *args, **kwargs: subprocess_calls.append(kwargs),
    )
    probe_budget = goalflight_worktree_pool._SeatPreparationProbeBudget()

    with pytest.raises(subprocess.TimeoutExpired) as exc_info:
        goalflight_worktree_pool._git_proc(
            tmp_path,
            "checkout",
            "--detach",
            "HEAD",
            deadline=100.0,
            population=True,
            identity_probe_budget=probe_budget,
        )

    assert identity_calls == [
        (goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S, None)
    ]
    assert probe_budget.remaining == (
        goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S
        - goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S
    )
    assert "shared population deadline expired" in str(exc_info.value.stderr)
    assert subprocess_calls == []


def test_expired_deadline_never_launches_zero_second_subprocess(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = [100.0]
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "time",
        SimpleNamespace(monotonic=lambda: now[0]),
    )
    guard_calls: list[dict] = []
    subprocess_calls: list[dict] = []
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "guard_worktree_mutation",
        lambda *_args, **kwargs: guard_calls.append(kwargs) or None,
    )
    monkeypatch.setattr(
        goalflight_subprocess,
        "run_with_deadline",
        lambda *args, **kwargs: subprocess_calls.append(kwargs),
    )

    with pytest.raises(subprocess.TimeoutExpired) as exc_info:
        goalflight_worktree_pool._git_proc(
            tmp_path,
            "read-tree",
            "HEAD",
            deadline=100.0,
            population=True,
        )

    assert exc_info.value.timeout == 0.0
    assert "copy-on-write population work exhausted the remaining budget" in str(
        exc_info.value.stderr
    )
    assert guard_calls == []
    assert subprocess_calls == []


def test_timed_out_checkout_removes_its_stale_index_lock(
    tmp_path: Path,
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")

    git(repo, "checkout", "-q", "-b", "slow-checkout", base)
    (repo / ".gitattributes").write_text("slow.txt filter=slow\n", encoding="utf-8")
    (repo / "slow.txt").write_text("filtered content\n", encoding="utf-8")
    git(repo, "add", ".gitattributes", "slow.txt")
    git(repo, "commit", "-qm", "slow filtered checkout")
    slow_target = git(repo, "rev-parse", "HEAD")

    git(repo, "checkout", "-q", base)
    git(repo, "checkout", "-q", "-b", "fast-checkout", base)
    (repo / "fast.txt").write_text("fast content\n", encoding="utf-8")
    git(repo, "add", "fast.txt")
    git(repo, "commit", "-qm", "fast checkout")
    fast_target = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-q", base)

    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), base)
    index_lock = goalflight_worktree_pool._git_dir(seat) / "index.lock"
    marker = tmp_path / "smudge-started"
    smudge = tmp_path / "slow-smudge.py"
    smudge.write_text(
        "import pathlib, sys, time\n"
        "payload = sys.stdin.buffer.read()\n"
        "lock = pathlib.Path(sys.argv[2])\n"
        "until = time.monotonic() + 1.0\n"
        "while not lock.exists() and time.monotonic() < until:\n"
        "    time.sleep(0.01)\n"
        "pathlib.Path(sys.argv[1]).write_text('present' if lock.exists() else 'absent')\n"
        "time.sleep(10.0)\n"
        "sys.stdout.buffer.write(payload)\n",
        encoding="utf-8",
    )
    git(
        repo,
        "config",
        "filter.slow.smudge",
        f"{sys.executable} {smudge} {marker} {index_lock}",
    )
    git(repo, "config", "filter.slow.clean", "cat")
    git(repo, "config", "filter.slow.required", "true")

    with pytest.raises(subprocess.TimeoutExpired):
        goalflight_worktree_pool._git_proc(
            seat,
            "-c",
            "submodule.recurse=false",
            "checkout",
            "--no-overwrite-ignore",
            "-f",
            slow_target,
            timeout=2.0,
            deadline=time.monotonic() + 10.0,
            population=True,
        )

    assert marker.read_text(encoding="utf-8") == "present"
    assert not index_lock.exists()
    resumed = goalflight_worktree_pool._git_proc(
        seat,
        "-c",
        "submodule.recurse=false",
        "checkout",
        "--force",
        "-B",
        "worktree/after-timeout",
        fast_target,
        timeout=5.0,
        deadline=time.monotonic() + 10.0,
        population=True,
    )
    assert resumed is not None and resumed.returncode == 0, (
        resumed.stderr if resumed is not None else "checkout could not run"
    )
    git(repo, "worktree", "remove", "--force", str(seat))


def test_reset_checkout_guard_checks_identity_for_production_argv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    (repo / "target.txt").write_text("target\n", encoding="utf-8")
    git(repo, "add", "target.txt")
    git(repo, "commit", "-m", "checkout guard target")
    target = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), base)

    real_identity = goalflight_worktree_pool._git_identity
    identity_paths: list[Path] = []

    def record_identity(path: Path, **kwargs):
        identity_paths.append(Path(path))
        return real_identity(path, **kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_git_identity", record_identity)
    result = goalflight_worktree_pool._git_proc(
        seat,
        "-c",
        "submodule.recurse=false",
        "checkout",
        "--no-overwrite-ignore",
        "-f",
        "--detach",
        target,
        timeout=10.0,
        deadline=time.monotonic() + 10.0,
    )
    try:
        assert result is not None and result.returncode == 0, (
            result.stderr if result is not None else "checkout could not run"
        )
        assert identity_paths == [seat]
        assert git(seat, "rev-parse", "HEAD") == target
    finally:
        git(repo, "worktree", "remove", "--force", str(seat))


def test_timed_out_checkout_refuses_an_old_or_open_index_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = make_repo(tmp_path)
    git_dir = goalflight_worktree_pool._git_dir(repo)
    index_lock = git_dir / "index.lock"
    index_lock.write_text("", encoding="utf-8")
    child_started_ns = time.time_ns()
    old_mtime_ns = child_started_ns - 1_000_000_000
    os.utime(index_lock, ns=(old_mtime_ns, old_mtime_ns))

    refusal = goalflight_worktree_pool._clean_timed_out_git_index_lock(
        repo,
        ("checkout", "--force", "HEAD"),
        child_started_ns,
    )
    assert refusal is not None and str(index_lock) in refusal
    assert index_lock.exists()

    new_mtime_ns = time.time_ns() + 1_000_000_000
    os.utime(index_lock, ns=(new_mtime_ns, new_mtime_ns))
    monkeypatch.setattr(
        goalflight_seat_dedupe,
        "_seat_has_open_handles",
        lambda *_args, **_kwargs: True,
    )
    refusal = goalflight_worktree_pool._clean_timed_out_git_index_lock(
        repo,
        ("checkout", "--force", "HEAD"),
        child_started_ns,
    )
    assert refusal is not None and str(index_lock) in refusal
    assert "open" in refusal
    assert index_lock.exists()


def test_timed_out_checkout_refuses_lock_changed_during_census(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = make_repo(tmp_path)
    git_dir = goalflight_worktree_pool._git_dir(repo)
    index_lock = git_dir / "index.lock"
    index_lock.write_text("original", encoding="utf-8")
    child_started_ns = time.time_ns() - 1_000_000_000
    original_stat = index_lock.stat()

    def replace_during_census(*_args, **_kwargs) -> bool:
        replacement = git_dir / "replacement.lock"
        replacement.write_text("replacement", encoding="utf-8")
        newer_mtime = max(time.time_ns(), original_stat.st_mtime_ns + 1_000_000_000)
        os.utime(replacement, ns=(newer_mtime, newer_mtime))
        replacement.replace(index_lock)
        return False

    monkeypatch.setattr(
        goalflight_seat_dedupe, "_seat_has_open_handles", replace_during_census
    )

    refusal = goalflight_worktree_pool._clean_timed_out_git_index_lock(
        repo,
        ("checkout", "--force", "HEAD"),
        child_started_ns,
    )

    assert refusal is not None and str(index_lock) in refusal
    assert "changed during the open-file census" in refusal
    assert index_lock.read_text(encoding="utf-8") == "replacement"


def test_guard_still_refuses_mutation_when_identity_is_unreadable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(goalflight_worktree_pool, "_git_identity", lambda *_args, **_kwargs: None)

    refusal = goalflight_worktree_pool.guard_worktree_mutation(
        tmp_path, "checkout", "--detach", timeout=goalflight_worktree_pool.READ_ONLY_GIT_TIMEOUT_S
    )

    assert refusal == "refusing git checkout --detach: cannot verify repository identity"


def test_guard_identity_checks_share_timeout_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    calls: list[float | None] = []
    clock = iter((100.0, 100.3, 100.6))

    monkeypatch.setattr(
        goalflight_worktree_pool.time,
        "monotonic",
        lambda: next(clock),
    )
    monkeypatch.setattr(
        goalflight_worktree_pool,
        "_git_identity",
        lambda cwd, *, timeout=None: (
            calls.append(timeout)
            or ("/git/worktree", "/git/common", str(cwd.resolve()))
        ),
    )

    assert (
        goalflight_worktree_pool.guard_worktree_mutation(
            tmp_path, "worktree", "remove", str(target), timeout=1.0
        )
        is None
    )
    assert len(calls) == 2
    assert calls[0] is not None and 0.6 < calls[0] < 0.8
    assert calls[1] is not None and 0.3 < calls[1] < 0.5


def test_guard_does_not_launch_target_identity_probe_with_zero_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = tmp_path / "target"
    target.mkdir()
    now = [100.0]
    calls: list[float | None] = []

    monkeypatch.setattr(
        goalflight_worktree_pool.time,
        "monotonic",
        lambda: now[0],
    )

    def identity(_cwd, *, timeout=None):
        calls.append(timeout)
        now[0] += 1.0
        return ("/git/worktree", "/git/common", str(_cwd.resolve()))

    monkeypatch.setattr(goalflight_worktree_pool, "_git_identity", identity)
    refusal = goalflight_worktree_pool.guard_worktree_mutation(
        tmp_path, "worktree", "remove", str(target), timeout=1.0
    )

    assert refusal is not None
    assert "target identity" in refusal
    assert "source identity probe consumed" in refusal
    assert calls == [1.0]


def test_hollow_seat_git_calls_fail_closed_without_touching_main_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    base = git(repo, "rev-parse", "HEAD")
    lease = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "hollow-identity-guard", base=base
    )
    seat = lease.path
    branch = lease.branch
    lease.release()

    git_file = seat / ".git"
    assert git_file.is_file()
    admin_dir = repo / ".git" / "worktrees" / seat.name
    assert admin_dir.is_dir()
    git_file.unlink()
    assert git(seat, "rev-parse", "--show-toplevel") == str(repo.resolve())
    assert goalflight_worktree_pool._git_identity(seat) is None
    top = goalflight_worktree_pool._git_proc(seat, "rev-parse", "--show-toplevel")
    assert top is not None and top.returncode != 0
    assert not top.stdout.strip()
    result = goalflight_worktree_pool._git_proc(seat, "rev-parse", "HEAD")
    assert result is not None and result.returncode != 0
    assert goalflight_dispatch._git_head_for_cwd(seat) is None
    assert goalflight_dispatch._redispatch_git_output(seat, "status")[0] != 0

    index_path = Path(git(repo, "rev-parse", "--git-path", "index"))
    if not index_path.is_absolute():
        index_path = repo / index_path

    def main_file_snapshot() -> dict[str, bytes]:
        return {
            str(path.relative_to(repo)): path.read_bytes()
            for path in repo.rglob("*")
            if path.is_file()
            and path.relative_to(repo).parts[0] not in {".git", "worktrees"}
        }

    before_head = git(repo, "rev-parse", "HEAD")
    before_index = index_path.read_bytes()
    before_files = main_file_snapshot()
    before_refs = git(repo, "show-ref")

    mutations = (
        (
            "reset",
            seat,
            ("checkout", "--no-overwrite-ignore", "-f", "-B", branch, base),
            False,
        ),
        (
            "remint",
            repo,
            ("worktree", "remove", "--force", str(seat)),
            False,
        ),
        (
            "population",
            repo,
            (
                "worktree",
                "add",
                "--force",
                "--detach",
                str(seat),
                base,
            ),
            True,
        ),
        (
            "quarantine",
            seat,
            ("update-ref", "refs/heads/goalflight/quarantine/hollow", base),
            False,
        ),
        (
            "rollback",
            seat,
            ("read-tree", "--reset", "-u", base),
            False,
        ),
    )
    for _path_name, cwd, args, population in mutations:
        result = goalflight_worktree_pool._git_proc(
            cwd,
            *args,
            timeout=goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S,
            population=population,
            identity_probe_budget=(
                goalflight_worktree_pool._SeatPreparationProbeBudget()
            ),
        )
        assert result is not None and result.returncode != 0
        assert "refusing git" in result.stderr
        assert "cannot verify" in result.stderr

    exhausted_budget = goalflight_worktree_pool._SeatPreparationProbeBudget()
    exhausted_budget.remaining = 0.0
    exhausted = goalflight_worktree_pool._git_proc(
        seat,
        "checkout",
        "--no-overwrite-ignore",
        "-f",
        "-B",
        branch,
        base,
        identity_probe_budget=exhausted_budget,
    )
    assert exhausted is not None and exhausted.returncode != 0
    assert "shared seat-preparation probe budget was exhausted" in exhausted.stderr

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="identity_(unknown|live)|state_not_terminal",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, "hollow-reset", base=base
        )

    for identity_failure in (
        subprocess.TimeoutExpired(["git", "rev-parse"], 1.0),
        OSError("identity probe unavailable"),
    ):
        identity_calls: list[list[str]] = []

        def fail_identity_probe(argv, **_kwargs):
            identity_calls.append(list(argv))
            raise identity_failure

        monkeypatch.setattr(
            goalflight_subprocess, "run_with_deadline", fail_identity_probe
        )
        refused = goalflight_worktree_pool._git_proc(
            seat,
            "checkout",
            "--no-overwrite-ignore",
            "-f",
            "-B",
            branch,
            base,
            timeout=goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S,
        )
        assert refused is not None and refused.returncode != 0
        assert "cannot verify repository identity" in refused.stderr
        assert len(identity_calls) == 1
        assert identity_calls[0][-5:] == [
            "rev-parse", "--path-format=absolute", "--git-dir", "--git-common-dir", "--show-toplevel",
        ]

    assert git(repo, "rev-parse", "HEAD") == before_head
    assert index_path.read_bytes() == before_index
    assert main_file_snapshot() == before_files
    assert git(repo, "show-ref") == before_refs
    assert admin_dir.is_dir()
    assert not git_file.exists()


@pytest.mark.parametrize("phase", ["admin", "checkout", "replacement", "payload", "salvage", "occupy"])
def test_startup_recovers_parked_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, phase: str,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path).resolve()
    configure_pool_test_environment(monkeypatch, tmp_path, write_pool_config(tmp_path, repo))
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    with (repo / ".git" / "info" / "exclude").open("a", encoding="utf-8") as exclude:
        exclude.write("/retained.ignored\n")
    with seat_limit(1):
        first = pool.acquire_worktree_seat(repo, "parked-before")
        seat = first.path
        lock_path = pool.worktree_path_lock_path(seat)
        inode = lock_path.stat().st_ino
        original = git(seat, "rev-parse", "HEAD")
        payload = seat / "retained.ignored"
        payload.write_bytes(b"valuable payload\n")
        finish_seat_holder(first)

        if phase == "salvage":
            (seat / ".git").unlink()
        common = repo / ".git"
        fd = pool._release_registered_occupancy_for_removal(
            lock_path, registry_root=common,
        )
        os.close(fd)
        park = pool._parked_seat_root(seat)
        if phase in {"admin", "salvage"}:
            rename = os.rename

            def interrupt_checkout_move(source, target):
                if Path(source) == seat:
                    assert (park / "admin" / lock_path.parent.name).is_dir()
                    assert str(seat) not in git(repo, "worktree", "list", "--porcelain")
                    raise OSError("interrupted after moving the admin directory")
                rename(source, target)

            with monkeypatch.context() as crash:
                crash.setattr(os, "rename", interrupt_checkout_move)
                with pytest.raises(OSError, match="interrupted after moving"):
                    pool._park_seat(seat, lock_path.parent, park)
        else:
            pool._park_seat(seat, lock_path.parent, park)
        assert str(seat) not in git(repo, "worktree", "list", "--porcelain")
        if phase in {"replacement", "payload"}:
            git(repo, "worktree", "add", "--detach", str(seat), original)
            with pool.try_acquire_worktree_path_lock(seat, "parked-replacement"):
                pass
        if phase == "payload":
            stash = pool._write_remint_manifest(repo, seat, [payload.name])
            (stash / "payload").mkdir()
            (park / "checkout" / payload.name).rename(stash / "payload" / payload.name)

        def before_reset(path, _holder):
            assert git(path, "rev-parse", "HEAD") == original
            assert pool.worktree_path_lock_path(path).stat().st_ino == inode
            assert payload.read_bytes() == b"valuable payload\n"

        options = (
            {"reset": False, "occupy_path": seat}
            if phase == "occupy"
            else {"before_reset": before_reset}
        )
        with pool.acquire_worktree_seat(repo, "parked-after", **options) as lease:
            assert lease.path == seat
            assert (seat / "tracked.txt").read_bytes() == b"base\n"
            if phase == "salvage":
                saved, = (seat.parent / ".goalflight-seat-salvage").glob("s-*/checkout/retained.ignored")
                assert saved.read_bytes() == b"valuable payload\n"
            elif phase == "occupy":
                assert payload.read_bytes() == b"valuable payload\n"
            else:
                stash = _seat_payload_stash(seat, "parked-before")
                assert (stash / "payload" / "retained.ignored").read_bytes() == (
                    b"valuable payload\n"
                )
                assert not payload.exists()
        assert not park.exists()


@pytest.mark.parametrize("layout", ["full", "sparse", "dirty"])
def test_missing_index_is_reminted_only_for_clean_seats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, layout: str,
) -> None:
    pool = goalflight_worktree_pool
    if layout == "sparse":
        repo, _, pattern = make_sparse_repo(tmp_path)
        config = write_pool_config(tmp_path, repo, pattern)
    else:
        repo = make_repo(tmp_path)
        config = write_pool_config(tmp_path, repo)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    with seat_limit(1):
        first = pool.acquire_worktree_seat(repo, "missing-index-before")
        seat = first.path
        original_lock = pool.worktree_path_lock_path(seat)
        original_inode = original_lock.stat().st_ino
        admin = original_lock.parent
        git(seat, "commit", "--allow-empty", "-m", "seat head to preserve")
        original = git(seat, "rev-parse", "HEAD")
        finish_seat_holder(first)
        (admin / "index").unlink()

        if layout == "dirty":
            (seat / "tracked.txt").write_bytes(b"uncommitted change\n")
            with pytest.raises(pool.WorktreeSeatResetRefused, match="differs from HEAD"):
                pool.acquire_worktree_seat(repo, "missing-index-after")
            assert (seat / "tracked.txt").read_bytes() == b"uncommitted change\n"
            assert not (admin / "index").exists()
            return
        with pool.acquire_worktree_seat(repo, "missing-index-after") as lease:
            assert lease.path == seat
            assert git(seat, "status", "--porcelain") == ""
            new_lock = pool.worktree_path_lock_path(seat)
            assert new_lock.stat().st_ino != original_inode
            assert (new_lock.parent / "index").is_file()
            assert git(repo, "rev-parse", lease.keep_ref) == original


def test_missing_seat_with_stale_unusable_marker_is_reminted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    configure_pool_test_environment(monkeypatch, tmp_path, write_pool_config(tmp_path, repo))
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    with seat_limit(1):
        first = pool.acquire_worktree_seat(repo, "stale-marker-before")
        seat = first.path
        finish_seat_holder(first)
        with pool.try_acquire_worktree_path_lock(seat, first.dispatch_id) as occupancy:
            pool._retire_seat_worktree(repo, seat, occupancy_lock=occupancy)
        marker = pool._worktree_seat_unusable_path(seat)
        marker.write_text("retirement failed\n", encoding="utf-8")
        assert not seat.exists()

        with pool.acquire_worktree_seat(repo, "stale-marker-after") as lease:
            assert lease.path == seat
            assert (seat / "tracked.txt").is_file()
            assert not marker.exists()


def test_acquire_salvages_hollow_checkout_with_dead_holder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = goalflight_worktree_pool
    repo = make_repo(tmp_path)
    configure_pool_test_environment(monkeypatch, tmp_path, write_pool_config(tmp_path, repo))
    set_remint_cow_flag(monkeypatch, tmp_path, enabled=False)
    with seat_limit(1):
        first = pool.acquire_worktree_seat(repo, "hollow-before")
        seat = first.path
        admin = pool.worktree_path_lock_path(seat).parent
        finish_seat_holder(first)
        (seat / ".git").unlink()
        (seat / "tracked.txt").unlink()
        payload = seat / "ignored.txt"
        payload.write_bytes(b"unique retained bytes\n")

        # Even with dead dispatch evidence, a live inherited lock forbids
        # moving the checkout or touching its registration.
        occupancy = admin / pool.OCCUPANCY_LOCK_NAME
        with occupancy.open("r+") as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            with pytest.raises(pool.WorktreeSeatUnavailable, match="occupancy lock is held"):
                pool.acquire_worktree_seat(repo, "hollow-still-occupied")
            assert payload.exists()
            assert (admin / "HEAD").is_file()

        with pool.acquire_worktree_seat(repo, "hollow-after") as recovered:
            assert recovered.path == seat
            assert git(seat, "rev-parse", "--show-toplevel") == str(seat)
            assert (seat / "tracked.txt").read_bytes() == b"base\n"
            assert not payload.exists()
        saved = list((seat.parent / ".goalflight-seat-salvage").glob("s-*/checkout/ignored.txt"))
        assert len(saved) == 1
        assert saved[0].read_bytes() == b"unique retained bytes\n"
        assert git(repo, "branch", "--show-current") == "main"


def test_verify_existing_seat_draws_each_probe_from_shared_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    project = tmp_path / "project"
    seat = project / "worktrees" / "s-1"
    seat.mkdir(parents=True)
    (seat / ".git").touch()
    calls: list[tuple[str, float | None]] = []
    common = tmp_path / "common.git"

    def git_proc(cwd: Path, *args: str, timeout=None, **_kwargs):
        calls.append((" ".join(args), timeout))
        stdout = str(seat) if args == ("rev-parse", "--show-toplevel") else ""
        return subprocess.CompletedProcess(["git", *args], 0, stdout, "")

    def git_common_dir(cwd: Path, *, timeout=None, **_kwargs):
        calls.append((f"common:{cwd}", timeout))
        return common

    monkeypatch.setattr(goalflight_worktree_pool, "_git_proc", git_proc)
    monkeypatch.setattr(goalflight_worktree_pool, "_git_common_dir", git_common_dir)
    budget = goalflight_worktree_pool._SeatPreparationProbeBudget()

    goalflight_worktree_pool._verify_existing_seat(
        project,
        seat,
        deadline=100.0,
        probe_budget=budget,
    )

    assert goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S == 3.0
    assert goalflight_worktree_pool.SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S == 60.0
    assert goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S == 969.0
    assert [timeout for _call, timeout in calls] == [3.0, 3.0, 3.0]
    assert budget.remaining == (
        goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S - 9.0
    )


def test_seat_preparation_status_timeout_retries_from_shared_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = [100.0]
    monkeypatch.setattr(
        goalflight_worktree_pool.time, "monotonic", lambda: now[0]
    )
    calls: list[tuple[float | None, float | None, str]] = []

    def status_records(
        _path: Path, *, untracked: str, timeout=None, deadline=None, env=None
    ):
        calls.append((timeout, deadline, untracked))
        if len(calls) == 1:
            raise goalflight_worktree_pool.WorktreeSeatError(
                "git status failed: git command timed out"
            )
        return []

    monkeypatch.setattr(
        goalflight_worktree_pool, "_status_records", status_records
    )
    budget = goalflight_worktree_pool._SeatPreparationProbeBudget()

    assert goalflight_worktree_pool._seat_preparation_status_records(
        tmp_path,
        untracked="all",
        step="measured status",
        probe_budget=budget,
    ) == []

    first_timeout = goalflight_worktree_pool.SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S
    retry_timeout = first_timeout * (39.5 / (4.5 + 5.3))
    assert goalflight_worktree_pool.READ_ONLY_GIT_STATUS_RETRY_RATIO == pytest.approx(
        39.5 / (4.5 + 5.3)
    )
    assert [timeout for timeout, _deadline, _untracked in calls] == pytest.approx(
        [first_timeout, retry_timeout]
    )
    assert [deadline for _timeout, deadline, _untracked in calls] == pytest.approx(
        [now[0] + first_timeout, now[0] + retry_timeout]
    )
    assert [untracked for _timeout, _deadline, untracked in calls] == ["all", "all"]
    assert budget.remaining == pytest.approx(
        goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S
        - first_timeout
        - retry_timeout
    )


def test_seat_preparation_status_budgets_reach_real_git_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    real_runner = goalflight_subprocess.run_with_deadline
    status_timeouts: list[float | None] = []

    def timeout_once(argv, **kwargs):
        if argv[1:6] == [*goalflight_seat_cow._POPULATION_GIT_CONFIG, "status"]:
            status_timeouts.append(kwargs["timeout"])
            if len(status_timeouts) == 1:
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        return real_runner(argv, **kwargs)

    monkeypatch.setattr(goalflight_subprocess, "run_with_deadline", timeout_once)
    budget = goalflight_worktree_pool._SeatPreparationProbeBudget()

    records = goalflight_worktree_pool._seat_preparation_status_records(
        repo,
        untracked="all",
        step="integration status",
        probe_budget=budget,
    )

    first = goalflight_worktree_pool.SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S
    retry = first * goalflight_worktree_pool.READ_ONLY_GIT_STATUS_RETRY_RATIO
    assert records == []
    assert status_timeouts == pytest.approx([first, retry], abs=0.01)


def test_seat_preparation_status_timeout_reports_both_attempts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    timeouts: list[float] = []

    def status_records(
        _path: Path, *, untracked: str, timeout=None, deadline=None, env=None
    ):
        timeouts.append(timeout)
        raise goalflight_worktree_pool.WorktreeSeatError(
            "git status failed: git command timed out"
        )

    monkeypatch.setattr(
        goalflight_worktree_pool, "_status_records", status_records
    )
    budget = goalflight_worktree_pool._SeatPreparationProbeBudget()

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match=r"attempt 1 timed out after 60\.0s; attempt 2 failed after 241\.8s",
    ):
        goalflight_worktree_pool._seat_preparation_status_records(
            tmp_path,
            untracked="all",
            step="measured status",
            probe_budget=budget,
        )

    assert timeouts == pytest.approx(
        [60.0, 60.0 * (39.5 / (4.5 + 5.3))]
    )


def test_reset_checkout_gets_full_budget_or_refuses_below_its_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(goalflight_worktree_pool.time, "monotonic", lambda: 100.0)

    assert goalflight_worktree_pool._reset_checkout_kwargs(
        130.0,
        consumed_step="copy-on-write population work",
        population=True,
    ) == {"timeout": 30.0, "deadline": 130.0, "population": True}
    assert goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S == 30.0

    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatResetRefused,
        match=r"copy-on-write population work.*30\.0s floor.*0\.997s",
    ):
        goalflight_worktree_pool._reset_checkout_kwargs(
            100.997,
            consumed_step="copy-on-write population work",
            population=True,
        )


def test_reset_checkout_timeout_kills_git_grandchild_holding_stdout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    seat = tmp_path / "seat"
    git(repo, "worktree", "add", "--detach", str(seat), base)
    real_git = shutil.which("git")
    assert real_git is not None
    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    child_pid_file = tmp_path / "checkout-grandchild.pid"
    group_pid_file = tmp_path / "checkout-group.pid"
    fake_git = fake_bin / "git"
    fake_git.write_text(
        "#!/usr/bin/env python3\n"
        "import os, subprocess, sys, time\n"
        "args = sys.argv[1:]\n"
        "command = args[:]\n"
        "while command[:1] == ['-c'] and len(command) >= 2:\n"
        "    command = command[2:]\n"
        "if command[:1] == ['checkout']:\n"
        "    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
        "    open(os.environ['GF_TEST_GRANDCHILD_PID'], 'w').write(str(child.pid))\n"
        "    open(os.environ['GF_TEST_PROCESS_GROUP'], 'w').write(str(os.getpid()))\n"
        "    while True: time.sleep(60)\n"
        "os.execv(os.environ['GF_TEST_REAL_GIT'], [os.environ['GF_TEST_REAL_GIT'], *args])\n",
        encoding="utf-8",
    )
    fake_git.chmod(0o755)
    monkeypatch.setenv("GF_TEST_REAL_GIT", real_git)
    monkeypatch.setenv("GF_TEST_GRANDCHILD_PID", str(child_pid_file))
    monkeypatch.setenv("GF_TEST_PROCESS_GROUP", str(group_pid_file))
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(goalflight_worktree_pool, "SEAT_RESET_GIT_TIMEOUT_S", 1.2)
    reset_kwargs = goalflight_worktree_pool._reset_checkout_kwargs(
        time.monotonic() + 5.0,
        consumed_step="copy-on-write population work",
    )
    started = time.monotonic()
    try:
        result = goalflight_worktree_pool._git_proc(
            seat,
            "-c",
            "submodule.recurse=false",
            "checkout",
            "--force",
            "--detach",
            base,
            **reset_kwargs,
        )
        elapsed = time.monotonic() - started
        process_group = int(wait_for_test_file(group_pid_file))
        wait_for_test_file(child_pid_file)

        assert reset_kwargs["deadline"] - started == pytest.approx(1.2, abs=0.1)
        assert result is not None and result.returncode == 124
        assert elapsed <= 1.2 + 0.15
        assert goalflight_subprocess._process_group_is_gone(process_group)
    finally:
        if group_pid_file.is_file():
            with contextlib.suppress(ProcessLookupError):
                os.killpg(int(group_pid_file.read_text()), signal.SIGKILL)
        git(repo, "worktree", "remove", "--force", str(seat))


@pytest.mark.parametrize("remaining", [30.38, 0.38])
def test_slow_status_cannot_shrink_reset_checkout_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    remaining: float,
) -> None:
    now = [100.0]
    population_deadline = 200.0
    monkeypatch.setattr(
        goalflight_worktree_pool.time, "monotonic", lambda: now[0]
    )
    checkout_kwargs: list[dict] = []

    def fake_git(_cwd: Path, *args: str, **kwargs):
        if args[:2] == ("rev-parse", "--abbrev-ref"):
            return "worktree/previous"
        if args[:2] == ("rev-parse", "HEAD"):
            return "base"
        if "checkout" in args:
            checkout_kwargs.append(dict(kwargs))
            return ""
        raise AssertionError(args)

    def slow_status(
        _cwd: Path, *, untracked: str, timeout=None, deadline=None, env=None
    ):
        assert untracked == "no"
        assert timeout == goalflight_worktree_pool.SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S
        assert deadline == pytest.approx(now[0] + timeout)
        now[0] = population_deadline - remaining
        return []

    monkeypatch.setattr(goalflight_worktree_pool, "_git", fake_git)
    monkeypatch.setattr(goalflight_worktree_pool, "_status_records", slow_status)
    monkeypatch.setattr(
        goalflight_worktree_pool, "_ensure_branch_available", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        goalflight_worktree_pool, "_pin_existing_target_branch", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        goalflight_seat_cow, "normalize_checkout_modes", lambda *_args, **_kwargs: None
    )

    if remaining < goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S:
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatResetRefused,
            match=r"tracked seat status probe.*30\.0s floor.*0\.380s",
        ):
            goalflight_worktree_pool._prepare_seat_checkout(
                tmp_path,
                branch="worktree/next",
                base_commit="base",
                keep_id="slow-status",
                cow_plan=(False, None, None),
                population_deadline=population_deadline,
                probe_budget=goalflight_worktree_pool._SeatPreparationProbeBudget(),
            )
        assert checkout_kwargs == []
    else:
        goalflight_worktree_pool._prepare_seat_checkout(
            tmp_path,
            branch="worktree/next",
            base_commit="base",
            keep_id="slow-status",
            cow_plan=(False, None, None),
            population_deadline=population_deadline,
            probe_budget=goalflight_worktree_pool._SeatPreparationProbeBudget(),
        )
        assert len(checkout_kwargs) == 1
        assert checkout_kwargs[0]["timeout"] == (
            goalflight_worktree_pool.SEAT_RESET_GIT_TIMEOUT_S
        )
        assert checkout_kwargs[0]["deadline"] == pytest.approx(now[0] + 30.0)
        assert checkout_kwargs[0]["population"] is True


def test_cow_population_deadline_has_provisional_240_second_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 100.0
    monkeypatch.setattr(
        goalflight_seat_cow,
        "time",
        SimpleNamespace(monotonic=lambda: now),
    )

    assert goalflight_seat_cow._population_deadline() == 340.0
    assert goalflight_seat_cow._population_deadline(400.0) == 340.0
    assert goalflight_seat_cow._population_deadline(300.0) == 300.0


def test_git_identity_resolves_relative_paths_from_cwd(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    expected = (
        str((repo / ".git" / "worktrees" / "seat").resolve()),
        str((repo / ".git").resolve()),
        str(repo.resolve()),
    )
    monkeypatch.setattr(
        goalflight_subprocess,
        "run_with_deadline",
        lambda *_args, **_kwargs: subprocess.CompletedProcess(
            ["git"], 0, ".git/worktrees/seat\n.git\n.\n", ""
        ),
    )

    assert goalflight_worktree_pool._git_identity(repo) == expected


@pytest.mark.parametrize("bind_step", ["create", "verify", "pin", "quarantine", "checkout"])
def test_failed_bind_tracks_holder_only_after_creation_or_checkout(
    bind_step: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        if bind_step in {"pin", "quarantine", "checkout"}:
            seed = goalflight_worktree_pool.acquire_worktree_seat(repo, "seed")
            if bind_step == "pin":
                git(seed.path, "checkout", "--detach")
                (seed.path / "tracked.txt").write_text("unique\n", encoding="utf-8")
                git(seed.path, "add", "tracked.txt")
                git(seed.path, "commit", "-m", "unique")
            elif bind_step == "quarantine":
                (seed.path / "tracked.txt").write_text("dirty\n", encoding="utf-8")
            finish_seat_holder(seed)

        target = {
            "create": "_create_seat_worktree",
            "verify": "_verify_existing_seat",
            "pin": "pin_unique_commits",
            "quarantine": "_quarantine_dirty_worktree",
            "checkout": "_prepare_seat_checkout",
        }[bind_step]
        original = getattr(goalflight_worktree_pool, target)

        def fail(*_args, **_kwargs):
            if bind_step == "pin":
                return {"verdict": goalflight_worktree_pool.UNKNOWN, "reason": "injected pin failure", "keep_ref": None}
            raise RuntimeError(f"injected {bind_step} failure")

        lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, "s-1")
        prior_occupant = lock_path.read_text(encoding="utf-8") if lock_path.exists() else ""
        monkeypatch.setattr(goalflight_worktree_pool, target, fail)
        with pytest.raises(Exception, match=f"injected {bind_step} failure") as caught:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "failed-bind")
        monkeypatch.setattr(goalflight_worktree_pool, target, original)

        if bind_step == "verify":
            assert "seat_preparation_failed" in str(caught.value)
            assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
                "failed-bind"
            )
            record_finished_holder("failed-bind", state="failed", project_root=repo)
        else:
            assert lock_path.read_text(encoding="utf-8") == prior_occupant
        retry = goalflight_worktree_pool.acquire_worktree_seat(repo, "retry-bind")
        try:
            assert retry.path.name == "s-1"
        finally:
            retry.release()


def test_registration_ignores_basename_without_a_lock() -> None:
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        repo = make_repo(root)
        adhoc = root / "wt-9"
        git(repo, "worktree", "add", "-q", "-b", "adhoc-wt9", str(adhoc))
        with seat_limit(2):
            verdict, reason = goalflight_worktree_pool.registered_pool_seat_verdict(
                adhoc, project_root=repo
            )
            assert_true(
                "ad-hoc wt-9 is not registered",
                verdict == "no",
            )
            assert_true(
                "reason names the managed root, not the basename",
                "managed worktree root" in reason,
            )
            lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "real-seat")
            try:
                yes, yes_reason = goalflight_worktree_pool.registered_pool_seat_verdict(
                    lease.path, project_root=repo
                )
                assert_true("acquired seat is registered", yes == "yes")
                assert_true("reason names the seat", "s-1" in yes_reason)
            finally:
                lease.release()
            still_yes, _ = goalflight_worktree_pool.registered_pool_seat_verdict(
                lease.path, project_root=repo
            )
            assert_true("released seat stays registered", still_yes == "yes")

            prior = os.environ.get(goalflight_worktree_pool.WORKTREE_SEATS_ENV)
            os.environ[goalflight_worktree_pool.WORKTREE_SEATS_ENV] = "bogus"
            try:
                unknown, unknown_reason = (
                    goalflight_worktree_pool.registered_pool_seat_verdict(
                        lease.path, project_root=repo
                    )
                )
            finally:
                if prior is None:
                    os.environ.pop(goalflight_worktree_pool.WORKTREE_SEATS_ENV, None)
                else:
                    os.environ[goalflight_worktree_pool.WORKTREE_SEATS_ENV] = prior
            assert_true("unreadable seat config is unknown", unknown == "unknown")
            assert_true(
                "unknown reason names configuration",
                "configuration unreadable" in unknown_reason,
            )


def test_notes_and_result_are_stashed_by_previous_occupant() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "notes-one")
        notes = first.path / ".goal-flight" / "seat" / "memory.md"
        notes.parent.mkdir(parents=True)
        notes.write_text("keep me\n", encoding="utf-8")
        (first.path / "RESULT.md").write_text("old result\n", encoding="utf-8")
        finish_seat_holder(first)

        reused = goalflight_worktree_pool.acquire_worktree_seat(repo, "notes-two")
        try:
            assert_true("same captive seat", reused.path.name == "s-1")
            stash = _seat_payload_stash(reused.path, "notes-one") / "payload"
            assert_true(
                "notes stashed with prior owner",
                (stash / ".goal-flight" / "seat" / "memory.md").read_text(
                    encoding="utf-8"
                ) == "keep me\n",
            )
            assert_true("notes absent from new occupant", not notes.exists())
            branches = git(
                repo,
                "for-each-ref",
                "--format=%(refname:short)",
                "refs/heads/goalflight/quarantine/",
            ).splitlines()
            assert_true("untracked-only reset needs no quarantine", not branches)
            assert_true("RESULT.md cleared", not (reused.path / "RESULT.md").exists())
            assert_true(
                "RESULT.md stashed with prior owner",
                (stash / "RESULT.md").read_text(encoding="utf-8") == "old result\n",
            )
        finally:
            reused.release()


def test_unused_seat_precedes_blocked_seat_until_under_pressure() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        blocked = goalflight_worktree_pool.acquire_worktree_seat(repo, "blocked-owner")
        blocked_path = blocked.path
        finish_seat_holder_at(
            blocked,
            state="blocked",
            ended_at="2026-01-01T00:00:00+00:00",
        )

        unused = goalflight_worktree_pool.acquire_worktree_seat(repo, "unused-first")
        assert unused.path != blocked_path
        assert git(blocked_path, "rev-parse", "--abbrev-ref", "HEAD") == (
            "worktree/blocked-owner"
        )

        under_pressure = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "blocked-under-pressure"
        )
        try:
            assert under_pressure.path == blocked_path
            assert under_pressure.reclaimed_dispatch_id == "blocked-owner"
        finally:
            under_pressure.release()
            unused.release()


def test_completed_seat_precedes_older_blocked_seat() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        blocked = goalflight_worktree_pool.acquire_worktree_seat(repo, "older-blocked")
        completed = goalflight_worktree_pool.acquire_worktree_seat(repo, "completed")
        blocked_path = blocked.path
        completed_path = completed.path
        finish_seat_holder_at(
            blocked,
            state="blocked",
            ended_at="2026-01-01T00:00:00+00:00",
        )
        finish_seat_holder_at(
            completed,
            state="complete",
            ended_at="2026-01-02T00:00:00+00:00",
        )

        selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-dispatch")
        try:
            assert selected.path == completed_path
            assert selected.reclaimed_dispatch_id == "completed"
            assert git(blocked_path, "rev-parse", "--abbrev-ref", "HEAD") == (
                "worktree/older-blocked"
            )
        finally:
            selected.release()


@pytest.mark.parametrize(
    ("grace_s", "complete_age_s", "expected_holder"),
    [(7200, 600, "older-blocked"), (600, 1800, "completed")],
)
def test_completed_seat_retention_grace_is_configurable(
    monkeypatch: pytest.MonkeyPatch,
    grace_s: int,
    complete_age_s: int,
    expected_holder: str,
) -> None:
    monkeypatch.setenv(
        "GOALFLIGHT_WORKTREE_COMPLETE_RETENTION_GRACE_S", str(grace_s)
    )
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        blocked = goalflight_worktree_pool.acquire_worktree_seat(repo, "older-blocked")
        completed = goalflight_worktree_pool.acquire_worktree_seat(repo, "completed")
        expected_path = blocked.path if expected_holder == "older-blocked" else completed.path
        now = dt.datetime.now(dt.timezone.utc)
        finish_seat_holder_at(
            blocked,
            state="blocked",
            ended_at=(now - dt.timedelta(hours=1)).isoformat(),
        )
        finish_seat_holder_at(
            completed,
            state="complete",
            ended_at=(now - dt.timedelta(seconds=complete_age_s)).isoformat(),
        )

        selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-dispatch")
        try:
            assert selected.path == expected_path
            assert selected.reclaimed_dispatch_id == expected_holder
        finally:
            selected.release()


def test_superseded_seat_precedes_older_blocked_seat() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        blocked = goalflight_worktree_pool.acquire_worktree_seat(repo, "older-blocked")
        superseded = goalflight_worktree_pool.acquire_worktree_seat(repo, "superseded")
        blocked_path = blocked.path
        superseded_path = superseded.path
        finish_seat_holder_at(
            blocked,
            state="blocked",
            ended_at="2026-01-01T00:00:00+00:00",
        )
        finish_seat_holder_at(
            superseded,
            state="superseded",
            ended_at="2026-01-02T00:00:00+00:00",
        )

        selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-dispatch")
        try:
            assert selected.path == superseded_path
            assert selected.reclaimed_dispatch_id == "superseded"
            assert git(blocked_path, "rev-parse", "--abbrev-ref", "HEAD") == (
                "worktree/older-blocked"
            )
        finally:
            selected.release()


def test_oldest_resumable_terminal_holder_is_recycled_first() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        newer = goalflight_worktree_pool.acquire_worktree_seat(repo, "newer-blocked")
        older = goalflight_worktree_pool.acquire_worktree_seat(repo, "older-user-need")
        older_path = older.path
        finish_seat_holder_at(
            older,
            state="blocked",
            ended_at="2026-01-01T00:00:00+00:00",
        )
        finish_seat_holder_at(
            newer,
            state="blocked",
            ended_at="2026-01-02T00:00:00+00:00",
        )
        record = goalflight_ledger.read_record("older-user-need")
        assert record
        record["reason"] = {"marker_kind": "USER-NEED"}
        goalflight_ledger.write_record(record)

        selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-dispatch")
        try:
            assert selected.path == older_path
            assert selected.reclaimed_dispatch_id == "older-user-need"
        finally:
            selected.release()


def test_free_seat_nearest_to_target_base_is_selected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_COMPLETE_RETENTION_GRACE_S", "0")
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        base = git(repo, "rev-parse", "HEAD")
        old = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "old-base", base=base
        )
        warm = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "warm-base", base=base
        )
        warm_path = warm.path
        finish_seat_holder(old)
        finish_seat_holder(warm)

        (repo / "target.txt").write_text("target\n", encoding="utf-8")
        git(repo, "add", "target.txt")
        git(repo, "commit", "-m", "target")
        target = git(repo, "rev-parse", "HEAD")

        # Prepare s-2 at the target while s-1 remains on the old base. This
        # mirrors a free pinned seat left behind by a previous launch.
        exact = goalflight_worktree_pool.acquire_worktree_seat(
            repo,
            "warm-target",
            base=target,
            occupy_path=warm_path,
        )
        finish_seat_holder(exact)

        selected = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "target-dispatch", base=target
        )
        try:
            assert_true("nearest target-base seat wins", selected.path == warm_path)
        finally:
            selected.release()


def test_free_ancestor_base_beats_lower_slot_unrelated_base() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        ancestor = git(repo, "rev-parse", "HEAD")

        git(repo, "checkout", "-b", "unrelated")
        (repo / "unrelated.txt").write_text("unrelated\n", encoding="utf-8")
        git(repo, "add", "unrelated.txt")
        git(repo, "commit", "-m", "unrelated")
        unrelated = git(repo, "rev-parse", "HEAD")

        git(repo, "checkout", "main")
        (repo / "target.txt").write_text("target\n", encoding="utf-8")
        git(repo, "add", "target.txt")
        git(repo, "commit", "-m", "target")
        target = git(repo, "rev-parse", "HEAD")

        lower_unrelated = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "lower-unrelated", base=unrelated
        )
        higher_ancestor = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "higher-ancestor", base=ancestor
        )
        lower_path = lower_unrelated.path
        higher_path = higher_ancestor.path
        finish_seat_holder(lower_unrelated)
        finish_seat_holder(higher_ancestor)

        selected = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "target-dispatch", base=target
        )
        try:
            assert_true("ancestor base beats unrelated lower slot", selected.path == higher_path)
            assert_true("lower slot remains unrelated", lower_path != selected.path)
        finally:
            selected.release()


def _exercise_failed_dirty_preparation_is_quarantined_and_reclaimable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        (repo / "staged.txt").write_text("base staged\n", encoding="utf-8")
        (repo / "deleted.txt").write_text("base deleted\n", encoding="utf-8")
        (repo / "rename-old.txt").write_text("base renamed\n", encoding="utf-8")
        (repo / ".gitignore").write_text("*.ignored\n", encoding="utf-8")
        git(repo, "add", ".gitignore", "staged.txt", "deleted.txt", "rename-old.txt")
        git(repo, "commit", "-m", "quarantine fixture")
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "previous-occupant", base=base
        )
        prior_path = previous.path
        previous_branch = previous.branch
        (prior_path / "tracked.txt").write_text("unstaged bytes\n", encoding="utf-8")
        (prior_path / "staged.txt").write_text("staged bytes\n", encoding="utf-8")
        git(prior_path, "add", "staged.txt")
        (prior_path / "deleted.txt").unlink()
        git(prior_path, "mv", "rename-old.txt", "rename-new.txt")
        (prior_path / "previous-untracked.txt").write_text(
            "untracked bytes\n", encoding="utf-8"
        )
        ignored = prior_path / "retained.ignored"
        ignored.write_bytes(b"ignored bytes\x00\xff\n")
        finish_seat_holder(previous)

        dispatch_id = "dirty-preparation-refusal"
        target_branch = goalflight_worktree_pool.seat_branch_name(dispatch_id)
        real_assert = goalflight_worktree_pool._assert_seat_on_named_branch

        def fail_after_switch(
            path: Path,
            *,
            seat_name: str,
            branch: str,
            deadline: float | None = None,
            timeout: float | None = None,
        ) -> str:
            if path == prior_path and branch == target_branch:
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected preparation refusal"
                )
            return real_assert(
                path, seat_name=seat_name, branch=branch,
                deadline=deadline, timeout=timeout,
            )

        monkeypatch.setattr(
            goalflight_worktree_pool, "_assert_seat_on_named_branch", fail_after_switch
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatResetRefused,
            match="injected preparation refusal",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )
        assert git(prior_path, "rev-parse", "--abbrev-ref", "HEAD") == previous_branch
        assert git(prior_path, "rev-parse", "HEAD") == base
        assert not (repo / "worktrees" / "s-2").exists()

        quarantine = _quarantine_branch(repo)
        names = _tree_names(repo, quarantine)
        assert "deleted.txt" not in names
        assert "rename-old.txt" not in names
        assert "rename-new.txt" in names
        assert git(repo, "show", f"{quarantine}:tracked.txt") == "unstaged bytes"
        assert git(repo, "show", f"{quarantine}:staged.txt") == "staged bytes"
        assert git(repo, "show", f"{quarantine}:rename-new.txt") == "base renamed"
        stash = _seat_payload_stash(prior_path, "previous-occupant") / "payload"
        assert (stash / "previous-untracked.txt").read_text(encoding="utf-8") == (
            "untracked bytes\n"
        )
        assert (stash / "retained.ignored").read_bytes() == b"ignored bytes\x00\xff\n"
        assert "previous-untracked.txt" not in names
        assert not ignored.exists()
        assert not (prior_path / "previous-untracked.txt").exists()

        record_finished_holder(dispatch_id, state="failed", project_root=repo)
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "different-dispatch", base=base
        )
        try:
            assert replacement.path == prior_path
            assert replacement.branch != target_branch
            assert (stash / "retained.ignored").read_bytes() == b"ignored bytes\x00\xff\n"
            assert not ignored.exists()
        finally:
            replacement.release()


def test_failed_dirty_preparation_is_quarantined_and_reclaimable() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_failed_dirty_preparation_is_quarantined_and_reclaimable(
            Path(td), monkeypatch
        )


def _exercise_failed_clean_seat_preparation_stays_and_is_reclaimable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "previous-occupant", base=base
        )
        prior_path = previous.path
        previous_branch = previous.branch
        finish_seat_holder(previous)
        dispatch_id = "clean-preparation-refusal"
        target_branch = goalflight_worktree_pool.seat_branch_name(dispatch_id)
        real_assert = goalflight_worktree_pool._assert_seat_on_named_branch

        def fail_after_switch(
            path: Path,
            *,
            seat_name: str,
            branch: str,
            deadline: float | None = None,
            timeout: float | None = None,
        ) -> str:
            if path == prior_path and branch == target_branch:
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected preparation refusal"
                )
            return real_assert(
                path, seat_name=seat_name, branch=branch,
                deadline=deadline, timeout=timeout,
            )

        monkeypatch.setattr(
            goalflight_worktree_pool, "_assert_seat_on_named_branch", fail_after_switch
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatResetRefused,
            match="injected preparation refusal",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )
        assert git(prior_path, "rev-parse", "--abbrev-ref", "HEAD") == previous_branch
        assert git(prior_path, "rev-parse", "HEAD") == base
        assert (prior_path / "tracked.txt").read_text(encoding="utf-8") == "base\n"
        assert not (repo / "worktrees" / "s-2").exists()

        record_finished_holder(dispatch_id, state="failed", project_root=repo)
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "different-clean-dispatch", base=base
        )
        try:
            assert replacement.path == prior_path
            assert replacement.branch != target_branch
        finally:
            replacement.release()


def test_failed_clean_seat_preparation_stays_and_is_reclaimable() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_failed_clean_seat_preparation_stays_and_is_reclaimable(
            Path(td), monkeypatch
        )


def _exercise_occupant_write_failure_preserves_prior_holder_and_reclaims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "previous-occupant", base=base
        )
        seat = previous.path
        (seat / "tracked.txt").write_text("protected bytes\n", encoding="utf-8")
        finish_seat_holder(previous)
        real_write = goalflight_worktree_pool._write_occupant
        dispatch_id = "occupant-write-failure"

        def fail_occupant_write(lock_file, *, dispatch_id: str, **kwargs) -> None:
            if (
                dispatch_id == "occupant-write-failure"
                and git(seat, "rev-parse", "--abbrev-ref", "HEAD")
                == goalflight_worktree_pool.seat_branch_name(dispatch_id)
            ):
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected occupant write failure"
                )
            real_write(lock_file, dispatch_id=dispatch_id, **kwargs)

        monkeypatch.setattr(
            goalflight_worktree_pool, "_write_occupant", fail_occupant_write
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="seat_preparation_failed:s-1; original preparation refusal: "
            "injected occupant write failure",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )
        quarantine = _quarantine_branch(repo)
        assert git(repo, "show", f"{quarantine}:tracked.txt") == "protected bytes"
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
            goalflight_worktree_pool.seat_branch_name("previous-occupant")
        )
        lock_path = goalflight_worktree_pool._seat_lock_root(repo) / "s-1.lock"
        occupant = json.loads(lock_path.read_text(encoding="utf-8"))
        assert occupant["dispatch_id"] == "previous-occupant"

        # The original occupant is terminal and both the branch and lock still
        # identify it, so the normal candidate scan can reclaim the seat.
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-occupant-write-failure", base=base
        )
        try:
            assert replacement.path.resolve() == seat.resolve()
            assert replacement.branch != goalflight_worktree_pool.seat_branch_name(
                dispatch_id
            )
        finally:
            replacement.release()


def test_occupant_write_failure_preserves_prior_holder_and_reclaims() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_occupant_write_failure_preserves_prior_holder_and_reclaims(
            Path(td), monkeypatch
        )


def test_failed_checkout_rollback_marks_seat_for_reconciliation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        config = write_pool_config(tmp_path, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "rollback-previous", base=base
        )
        seat = previous.path
        finish_seat_holder(previous)
        old_branch = "worktree/rollback-previous"
        dispatch_id = "rollback-new-dispatch"
        target_branch = goalflight_worktree_pool.seat_branch_name(dispatch_id)
        real_write = goalflight_worktree_pool._write_occupant
        real_git = goalflight_worktree_pool._git

        def fail_publication(lock_file, *, dispatch_id: str, **kwargs) -> None:
            if (
                dispatch_id == "rollback-new-dispatch"
                and git(seat, "rev-parse", "--abbrev-ref", "HEAD") == target_branch
            ):
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected occupant publication failure"
                )
            real_write(lock_file, dispatch_id=dispatch_id, **kwargs)

        def fail_rollback(cwd: Path, *args: str, **kwargs):
            if (
                Path(cwd) == seat
                and args[:5]
                == (
                    "checkout",
                    "--no-overwrite-ignore",
                    "--force",
                    "-B",
                    old_branch,
                )
            ):
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected checkout rollback failure"
                )
            return real_git(cwd, *args, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_write_occupant", fail_publication)
        monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_rollback)
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="checkout rollback failed: injected checkout rollback failure",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )

        occupant = json.loads(
            goalflight_worktree_pool.worktree_seat_lock_path(
                repo, seat.name
            ).read_text(encoding="utf-8")
        )
        assert occupant["dispatch_id"] == dispatch_id
        assert occupant["reconciliation_required"] is True
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == target_branch


def test_failed_identity_preflight_preserves_existing_seat_files_and_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "identity-preflight-previous", base=base
        )
        seat = previous.path
        finish_seat_holder(previous)

        tracked_paths = git(seat, "ls-files").splitlines()
        tracked_before = {
            relative: (seat / relative).read_bytes()
            for relative in tracked_paths
        }
        index_path = Path(git(seat, "rev-parse", "--git-path", "index"))
        if not index_path.is_absolute():
            index_path = seat / index_path
        index_before = index_path.read_bytes()
        branch_before = git(seat, "rev-parse", "--abbrev-ref", "HEAD")
        head_before = git(seat, "rev-parse", "HEAD")

        real_identity = goalflight_worktree_pool._git_identity
        identity_calls: list[tuple[Path, float | None, float | None]] = []

        def fail_seat_identity(path: Path, **kwargs):
            if Path(path).resolve() == seat.resolve():
                identity_calls.append(
                    (Path(path), kwargs.get("timeout"), kwargs.get("deadline"))
                )
                return None
            return real_identity(path, **kwargs)

        monkeypatch.setattr(
            goalflight_worktree_pool, "_git_identity", fail_seat_identity
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError) as caught:
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "identity-preflight-failed", base=base
            )

        assert "cannot verify seat identity before preparation mutation" in str(
            caught.value
        )
        assert len(identity_calls) == 1
        assert identity_calls[0][0] == seat
        assert identity_calls[0][1] == pytest.approx(
            goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S,
            abs=0.01,
        )
        assert identity_calls[0][2] is not None
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == branch_before
        assert git(seat, "rev-parse", "HEAD") == head_before
        assert {
            relative: (seat / relative).read_bytes()
            for relative in tracked_paths
        } == tracked_before
        assert index_path.read_bytes() == index_before


def test_failed_post_mutation_reset_restores_prior_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(
            tmp_path
        )
        if not supported:
            pytest.skip(f"clonefile unavailable: {reason}")
        base = git(repo, "rev-parse", "HEAD")
        config = write_pool_config(tmp_path, repo)
        _enable_seat_cow(config, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        goalflight_seat_cow.refresh_templates_to_head(repo)
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "reconciliation-previous", base=base
        )
        seat = previous.path
        previous_branch = previous.branch
        finish_seat_holder(previous)

        index_path = Path(git(seat, "rev-parse", "--git-path", "index"))
        if not index_path.is_absolute():
            index_path = seat / index_path
        index_entries_before = git(seat, "ls-files", "--stage")
        tracked_before = (seat / "tracked.txt").read_bytes()
        commands, clones = record_cow_population(monkeypatch)

        def delete_then_refuse(path: Path, **_kwargs) -> None:
            (path / "tracked.txt").unlink()
            raise goalflight_worktree_pool.WorktreeSeatError(
                "injected failure after tracked payload removal"
            )

        monkeypatch.setattr(
            goalflight_worktree_pool, "_prepare_seat_checkout", delete_then_refuse
        )
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatError):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "post-mutation-failed", base=base
            )

        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == previous_branch
        assert git(seat, "rev-parse", "HEAD") == base
        assert (seat / "tracked.txt").read_bytes() == tracked_before
        assert git(seat, "ls-files", "--stage") == index_entries_before
        assert git(seat, "status", "--porcelain=v1", "-z") == ""
        metadata = json.loads(
            goalflight_worktree_pool.worktree_seat_lock_path(
                repo, seat.name
            ).read_text(encoding="utf-8")
        )
        assert metadata.get("reconciliation_required") is not True
        assert any(destination == seat for _source, destination, _kind in clones)
        assert not any(
            "read-tree" in args and "-m" in args and "-u" in args and base in args
            for _cwd, args in commands
        )
        assert_no_full_checkout(commands)


def test_callback_rollback_uses_one_fresh_deadline_for_git_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        config = write_pool_config(tmp_path, repo)
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "rollback-budget-previous", base=base
        )
        seat = previous.path
        previous_branch = previous.branch
        finish_seat_holder(previous)

        real_git = goalflight_worktree_pool._git
        callback_failed = False
        rollback_calls: list[tuple[tuple[str, ...], float | None]] = []

        def observe_git(cwd: Path, *args: str, **kwargs):
            if callback_failed and Path(cwd) == seat and args[:1] in {
                ("worktree",), ("checkout",), ("rev-parse",)
            }:
                rollback_calls.append((args, kwargs.get("deadline")))
            return real_git(cwd, *args, **kwargs)

        def fail_after_occupant(_path: Path) -> None:
            nonlocal callback_failed
            callback_failed = True
            raise goalflight_worktree_pool.WorktreeSeatError(
                "injected after-occupant callback failure"
            )

        monkeypatch.setattr(goalflight_worktree_pool, "_git", observe_git)
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="injected after-occupant callback failure",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo,
                "rollback-budget-next",
                base=base,
                after_occupant=fail_after_occupant,
            )

        assert [args[0] for args, _deadline in rollback_calls] == [
            "worktree",
            "checkout",
            "rev-parse",
        ]
        deadlines = [deadline for _args, deadline in rollback_calls]
        assert all(deadline is not None for deadline in deadlines)
        assert len(set(deadlines)) == 1
        assert deadlines[0] > time.monotonic()
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == previous_branch


def test_branch_verification_failure_keeps_reset_refusal_classification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "deadline-refusal-previous", base=base
        )
        seat = previous.path
        previous_branch = previous.branch
        finish_seat_holder(previous)

        expected_population_deadline = time.monotonic() + 240.0
        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_cow_prepare_outside_locks",
            lambda *_args, **_kwargs: (True, "test population", "/*\n"),
        )
        monkeypatch.setattr(
            goalflight_seat_cow,
            "_population_deadline",
            lambda _deadline=None: expected_population_deadline,
        )
        branch_verification_started = False
        branch_probe_budgets: list[tuple[float | None, float | None]] = []
        recovery_deadlines: list[float | None] = []
        real_git = goalflight_worktree_pool._git
        real_monotonic = time.monotonic

        def no_op_prepare(
            _path: Path, *, population_deadline: float | None = None, **_kwargs
        ) -> None:
            assert population_deadline == expected_population_deadline

        def observe_git(cwd: Path, *args: str, **kwargs):
            nonlocal branch_verification_started
            if (
                Path(cwd) == seat
                and args[:2] == ("rev-parse", "--abbrev-ref")
                and kwargs.get("timeout")
                == goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S
            ):
                branch_verification_started = True
                branch_probe_budgets.append(
                    (kwargs.get("timeout"), kwargs.get("deadline"))
                )
                assert kwargs["timeout"] == (
                    goalflight_worktree_pool.SEAT_PREPARATION_PROBE_TIMEOUT_S
                )
                assert kwargs.get("deadline") is None
                clock_offset = expected_population_deadline - real_monotonic() + 0.01
                monkeypatch.setattr(
                    time,
                    "monotonic",
                    lambda: real_monotonic() + clock_offset,
                )
                # Let the real branch verifier reject a wrong branch while the
                # population deadline is expired; its independent 3 s timeout
                # must still reach this Git probe.
                return previous_branch
            if branch_verification_started and Path(cwd) == seat and args[:2] in {
                ("rev-parse", "--abbrev-ref"),
                ("rev-parse", "HEAD"),
            }:
                recovery_deadlines.append(kwargs.get("deadline"))
            return real_git(cwd, *args, **kwargs)

        monkeypatch.setattr(
            goalflight_worktree_pool,
            "_prepare_seat_checkout",
            no_op_prepare,
        )
        monkeypatch.setattr(goalflight_worktree_pool, "_git", observe_git)
        try:
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatResetRefused,
                match="checked out .* expected",
            ):
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "deadline-refusal-next", base=base
                )
        finally:
            monkeypatch.setattr(time, "monotonic", real_monotonic)

        assert branch_probe_budgets == [(3.0, None)]
        assert len(recovery_deadlines) >= 2
        assert recovery_deadlines[0] == recovery_deadlines[1]
        assert all(deadline == recovery_deadlines[0] for deadline in recovery_deadlines)
        assert recovery_deadlines[0] > expected_population_deadline
        lock_path = goalflight_worktree_pool.worktree_seat_lock_path(
            repo, seat.name
        )
        assert json.loads(lock_path.read_text(encoding="utf-8"))["dispatch_id"] == (
            "deadline-refusal-previous"
        )
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == previous_branch


def _exercise_failed_new_seat_preparation_keeps_slot_for_reclaim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        dispatch_id = "new-seat-refusal"
        target_branch = goalflight_worktree_pool.seat_branch_name(dispatch_id)
        real_assert = goalflight_worktree_pool._assert_seat_on_named_branch

        def fail_after_create(
            path: Path,
            *,
            seat_name: str,
            branch: str,
            deadline: float | None = None,
            timeout: float | None = None,
        ) -> str:
            if branch == target_branch:
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected preparation refusal"
                )
            return real_assert(
                path, seat_name=seat_name, branch=branch,
                deadline=deadline, timeout=timeout,
            )

        monkeypatch.setattr(
            goalflight_worktree_pool, "_assert_seat_on_named_branch", fail_after_create
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="seat_preparation_failed:s-1; original preparation refusal: "
            "injected preparation refusal",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, dispatch_id, base=base
            )

        seat = repo / "worktrees" / "s-1"
        assert seat.is_dir()
        assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == target_branch
        assert git(seat, "rev-parse", "HEAD") == base
        record_finished_holder(dispatch_id, state="failed", project_root=repo)
        _rewrite_seat_holder_as_dead(repo, seat.name, dispatch_id)
        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "new-id-reclaims-slot", base=base
        )
        try:
            assert replacement.path.resolve() == seat.resolve()
            assert replacement.branch != target_branch
        finally:
            replacement.release()


def test_failed_new_seat_preparation_keeps_slot_for_reclaim() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_failed_new_seat_preparation_keeps_slot_for_reclaim(
            Path(td), monkeypatch
        )


def test_new_slot_holder_write_failure_is_reclaimed_from_branch() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        root = Path(td)
        with seat_limit(1):
            repo = make_repo(root)
            base = git(repo, "rev-parse", "HEAD")
            dispatch_id = "new-slot-holder-write-failure"
            real_write = goalflight_worktree_pool._write_occupant

            def fail_holder_write(lock_file, *, dispatch_id: str, **kwargs) -> None:
                if dispatch_id == "new-slot-holder-write-failure":
                    raise goalflight_worktree_pool.WorktreeSeatError(
                        "injected holder record failure"
                    )
                real_write(lock_file, dispatch_id=dispatch_id, **kwargs)

            monkeypatch.setattr(
                goalflight_worktree_pool, "_write_occupant", fail_holder_write
            )
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatError,
                match="seat_preparation_failed:s-1; original preparation refusal:",
            ):
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, dispatch_id, base=base
                )

            seat = repo / "worktrees" / "s-1"
            assert seat.is_dir()
            assert git(seat, "rev-parse", "--abbrev-ref", "HEAD") == (
                goalflight_worktree_pool.seat_branch_name(dispatch_id)
            )
            lock_path = goalflight_worktree_pool._seat_lock_root(repo) / "s-1.lock"
            with lock_path.open("r+", encoding="utf-8") as lock_file:
                assert goalflight_worktree_pool._known_lock_dispatch_id(lock_file) is None

            goalflight_ledger.write_record(
                {"dispatch_id": dispatch_id, "state": "waiting_capacity"}
            )
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "blocked-before-terminal", base=base
                )

            record_finished_holder(dispatch_id, state="failed", project_root=repo)
            replacement = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "new-id-after-holder-write-failure", base=base
            )
            try:
                assert replacement.path.resolve() == seat.resolve()
                assert replacement.branch != goalflight_worktree_pool.seat_branch_name(
                    dispatch_id
                )
            finally:
                replacement.release()


def _exercise_worktree_add_branch_race_uses_named_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    branch = goalflight_worktree_pool.seat_branch_name("branch-race")
    target = repo / "worktrees" / "s-1"
    target.parent.mkdir(parents=True)
    external = tmp_path / "external"
    real_git = goalflight_worktree_pool._git
    raced = False

    def race_between_check_and_add(path: Path, *args: str, **kwargs) -> str:
        nonlocal raced
        if args[:2] == ("worktree", "add") and not raced:
            raced = True
            real_git(repo, "worktree", "add", "-b", branch, str(external), base)
        return real_git(path, *args, **kwargs)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_git", race_between_check_and_add
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="dispatch_branch_in_use:external; dispatch again under a new id",
    ):
        goalflight_worktree_pool._create_seat_worktree(
            repo,
            target,
            branch=branch,
            base_commit=base,
            keep_id="branch-race",
        )
    assert raced
    assert not target.exists()
    assert external.is_dir()


def test_worktree_add_branch_race_uses_named_refusal() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_worktree_add_branch_race_uses_named_refusal(Path(td), monkeypatch)


def _exercise_same_dispatch_branch_is_nonretryable_but_other_id_recycles_seat(
    tmp_path: Path, monkeypatch, captured_stdout: io.StringIO, captured_stderr: io.StringIO
) -> None:
    with seat_limit(1):
        monkeypatch.delenv(
            goalflight_worktree_pool.WORKTREE_LOCK_FD_ENV, raising=False
        )
        repo = make_repo(tmp_path)
        configure_pool_test_environment(monkeypatch, tmp_path, Path("/dev/null"))
        monkeypatch.chdir(repo)
        base = git(repo, "rev-parse", "HEAD")
        stale = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "stale-dispatch", base=base
        )
        stale_path = stale.path
        stale_branch = stale.branch
        stale_head = git(stale_path, "rev-parse", "HEAD")
        stale.release()
        goalflight_ledger.write_record(
            {"dispatch_id": "stale-dispatch", "state": "queued"}
        )
        original_git = goalflight_worktree_pool._git
        add_calls = []

        def record_add(path: Path, *args: str, **kwargs) -> str:
            if args[:2] == ("worktree", "add"):
                add_calls.append(args)
            return original_git(path, *args, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_git", record_add)
        monkeypatch.setattr(goalflight_dispatch, "_resolve_launch_account_env", lambda _args: {})
        monkeypatch.setattr(goalflight_dispatch, "_acquire_capacity", lambda *_args, **_kwargs: "test-lease")
        monkeypatch.setattr(goalflight_dispatch, "_release_capacity", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(goalflight_dispatch.goalflight_capacity, "mark_lease_spawn_failed", lambda *_args, **_kwargs: True)
        monkeypatch.setattr(goalflight_dispatch.goalflight_capacity, "mark_lease_spawning", lambda *_args, **_kwargs: True)
        monkeypatch.setattr(goalflight_dispatch, "_install_capacity_lease_signal_guard", lambda _lease: lambda: None)
        monkeypatch.setattr(goalflight_dispatch, "_stamp_controller_session", lambda *_args, **_kwargs: {})
        monkeypatch.setattr(goalflight_dispatch, "_prepare_attempt_controller_registration", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(goalflight_dispatch.goalflight_cursor, "cleanup_dispatch_data", lambda *_args, **_kwargs: None)
        with contextlib.redirect_stdout(captured_stdout), contextlib.redirect_stderr(
            captured_stderr
        ):
            rc = goalflight_dispatch.main(
                [
                    "--agent", "codex", "--from-queue", "--dispatch-id", "stale-dispatch",
                    "--worktree", base, "--capacity-wait-s", "0", "--foreground",
                    "--unregistered-forced", "--", sys.executable, "-c", "pass",
                ]
            )
        assert rc == 64
        assert "dispatch_branch_in_use:s-1" in captured_stderr.getvalue(), (
            captured_stdout.getvalue(),
            captured_stderr.getvalue(),
        )
        assert '"permanent": true' in captured_stdout.getvalue(), (
            captured_stdout.getvalue(),
            captured_stderr.getvalue(),
        )
        assert add_calls == []
        assert git(stale_path, "rev-parse", "--abbrev-ref", "HEAD") == stale_branch
        assert git(stale_path, "rev-parse", "HEAD") == stale_head
        terminal = json.loads(
            goalflight_ledger.record_path("stale-dispatch").read_text(encoding="utf-8")
        )
        assert terminal["state"] == "failed_worktree"
        assert terminal["prelaunch_failure"] is True
        assert goalflight_ledger.terminal_state_for(
            terminal["state"], terminal.get("reason")
        ) == "error"
        _rewrite_seat_holder_as_dead(repo, stale_path.name, "stale-dispatch")

        replacement = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "different-dispatch", base=base
        )
        try:
            assert replacement.path == stale_path
            assert replacement.branch != stale_branch
        finally:
            replacement.release()


def test_same_dispatch_branch_is_nonretryable_but_other_id_recycles_seat() -> None:
    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        _exercise_same_dispatch_branch_is_nonretryable_but_other_id_recycles_seat(
            Path(td), monkeypatch, io.StringIO(), io.StringIO()
        )


def test_skip_reset_keeps_dirty_product_files() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "resume-src")
        (first.path / "RESULT.md").write_text("in progress\n", encoding="utf-8")
        path = first.path
        finish_seat_holder(first)

        resumed = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "resume-dst", reset=False, occupy_path=path
        )
        try:
            assert_true("occupied same seat", resumed.path == path)
            assert_true(
                "dirty product survived skip-reset",
                (path / "RESULT.md").read_text(encoding="utf-8") == "in progress\n",
            )
        finally:
            resumed.release()


def test_two_controller_labels_share_repository_pool() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        a = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "ctrl-a", controller_label="alpha"
        )
        b = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "ctrl-b", controller_label="beta"
        )
        try:
            assert_true("distinct concurrent worktrees", a.path != b.path)
            assert_true("repository pool directory", a.path.parent.name == "worktrees")
            assert_true("alpha label is metadata only", a.path.parent == b.path.parent)
        finally:
            a.release()
            b.release()


def test_classify_dispatch_cwd_lock() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cwd-lock", controller_label="alpha"
        )
        try:
            assert_true(
                "project root is in-place",
                goalflight_worktree_pool.classify_dispatch_cwd(
                    repo, project_root=repo, controller_label="alpha"
                )
                == "in-place",
            )
            assert_true(
                "own seat is ring-seat",
                goalflight_worktree_pool.classify_dispatch_cwd(
                    lease.path, project_root=repo, controller_label="alpha"
                )
                == "ring-seat",
            )
            other = repo / ".cache" / "worktrees" / "foo"
            other.mkdir(parents=True)
            assert_true(
                "cache tree is refused",
                goalflight_worktree_pool.classify_dispatch_cwd(
                    other, project_root=repo, controller_label="alpha"
                )
                == "refuse",
            )
            foreign = goalflight_worktree_pool.classify_dispatch_cwd(
                lease.path, project_root=repo, controller_label="beta"
            )
            assert_true("other controller sees pooled worktree", foreign == "ring-seat")
            orphan = Path(td) / "nongit-project"
            orphan.mkdir()
            assert_true(
                "non-git project root is in-place",
                goalflight_worktree_pool.classify_dispatch_cwd(
                    orphan, project_root=orphan, controller_label="alpha"
                )
                == "in-place",
            )
        finally:
            lease.release()


@contextlib.contextmanager
def isolated_git_excludes(root: Path, excludes_text: str = ""):
    """Point git at an empty global exclude unless ``excludes_text`` is set.

    A developer global ignore that names ``.goal-flight`` would make the
    non-ignored control look ignored.
    """
    excludes = root / "excludes"
    excludes.write_text(excludes_text, encoding="utf-8")
    config = root / "gitconfig"
    system = root / "gitconfig-system"
    system.write_text("", encoding="utf-8")
    config.write_text(
        f"[core]\n\texcludesFile = {excludes}\n",
        encoding="utf-8",
    )
    keys = ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM")
    prior = {key: os.environ.get(key) for key in keys}
    os.environ["GIT_CONFIG_GLOBAL"] = str(config)
    os.environ["GIT_CONFIG_SYSTEM"] = str(system)
    try:
        yield
    finally:
        for key, value in prior.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _quarantine_branch(repo: Path) -> str:
    branches = [
        line
        for line in git(
            repo,
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/goalflight/quarantine/",
        ).splitlines()
        if line
    ]
    assert_true("one quarantine branch", len(branches) == 1)
    return branches[0]


def _seat_payload_stash(seat: Path, owner: str) -> Path:
    stash_parent = goalflight_worktree_pool._seat_payload_stash_parent(seat)
    matches = list(stash_parent.glob(f"{seat.name}-{owner}-*"))
    assert len(matches) == 1, matches
    return matches[0]


def _tree_names(repo: Path, branch: str) -> set[str]:
    raw = git(repo, "ls-tree", "-r", "--name-only", branch)
    return {line for line in raw.splitlines() if line}


def _reclaim_dirty_seat(repo: Path, prepare) -> tuple[str, Path]:
    abandoned = goalflight_worktree_pool.acquire_worktree_seat(repo, "abandoned")
    try:
        prepare(abandoned.path)
        (abandoned.path / "abandoned.txt").write_text("preserve me\n", encoding="utf-8")
    finally:
        finish_seat_holder(abandoned)
    reused = goalflight_worktree_pool.acquire_worktree_seat(repo, "next")
    return _quarantine_branch(repo), reused.path


def test_quarantine_handles_reserved_paths_larger_than_argv_limit() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(
        Path(td)
    ):
        repo = make_repo(Path(td))
        reserved_bytes = 0

        def prepare(seat: Path) -> None:
            nonlocal reserved_bytes
            notes = seat / ".goal-flight" / "seat"
            notes.mkdir(parents=True)
            for index in range(30_000):
                name = f"{index:05d}-{'x' * 80}.md"
                (notes / name).write_text("private\n", encoding="utf-8")
                reserved_bytes += len(f".goal-flight/seat/{name}") + 1
            (seat / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")

        branch, reused_path = _reclaim_dirty_seat(repo, prepare)
        assert reserved_bytes > os.sysconf("SC_ARG_MAX")
        names = _tree_names(repo, branch)
        assert_true("tracked edit quarantined", "tracked.txt" in names)
        assert_true(
            "reserved seat notes excluded from quarantine",
            not any(name.startswith(".goal-flight/seat/") for name in names),
        )
        assert_true(
            "seat reset",
            (reused_path / "tracked.txt").read_text(encoding="utf-8") == "base\n",
        )
        stash = _seat_payload_stash(reused_path, "abandoned")
        assert (stash / "payload" / ".goal-flight" / "seat").is_dir()
        assert not (reused_path / ".goal-flight" / "seat").exists()


def test_ignored_goal_flight_dir_does_not_block_quarantine() -> None:
    """An ignored ``.goal-flight/`` must not make ``git add`` fail the reclaim."""
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(Path(td)):
        repo = make_repo(Path(td))
        (repo / ".gitignore").write_text(".goal-flight/\n", encoding="utf-8")
        git(repo, "add", ".gitignore")
        git(repo, "commit", "-m", "ignore goal-flight")

        def prepare(seat: Path) -> None:
            notes = seat / ".goal-flight"
            notes.mkdir()
            (notes / "secret.txt").write_text("private\n", encoding="utf-8")
            (seat / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")

        branch, reused_path = _reclaim_dirty_seat(repo, prepare)
        names = _tree_names(repo, branch)
        assert_true("tracked file quarantined", "tracked.txt" in names)
        assert "abandoned.txt" not in names
        stash = _seat_payload_stash(reused_path, "abandoned")
        assert (stash / "payload" / "abandoned.txt").read_text(
            encoding="utf-8"
        ) == "preserve me\n"
        assert (stash / "payload" / ".goal-flight" / "secret.txt").read_text(
            encoding="utf-8"
        ) == "private\n"
        assert_true("tracked edit quarantined", "tracked.txt" in names)
        assert_true(
            "ignored goal-flight not quarantined",
            ".goal-flight/secret.txt" not in names,
        )
        assert_true(
            "seat reset",
            (reused_path / "tracked.txt").read_text(encoding="utf-8") == "base\n",
        )


def test_empty_ignored_goal_flight_dir_does_not_block_quarantine() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(Path(td)):
        repo = make_repo(Path(td))
        (repo / ".gitignore").write_text(".goal-flight/\n", encoding="utf-8")
        git(repo, "add", ".gitignore")
        git(repo, "commit", "-m", "ignore goal-flight")

        def prepare(seat: Path) -> None:
            (seat / ".goal-flight").mkdir()
            (seat / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")

        branch, reused = _reclaim_dirty_seat(repo, prepare)
        names = _tree_names(repo, branch)
        assert_true("tracked file quarantined", "tracked.txt" in names)
        assert "abandoned.txt" not in names
        stash = _seat_payload_stash(reused, "abandoned")
        assert (stash / "payload" / ".goal-flight").is_dir()
        assert (stash / "payload" / "abandoned.txt").is_file()
        assert_true(
            "empty ignored dir added nothing",
            not any(name.startswith(".goal-flight/") for name in names),
        )


def test_info_exclude_ignored_goal_flight_dir_does_not_block_quarantine() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(Path(td)):
        repo = make_repo(Path(td))
        exclude = repo / ".git" / "info" / "exclude"
        exclude.parent.mkdir(parents=True, exist_ok=True)
        exclude.write_text(".goal-flight/\n", encoding="utf-8")

        def prepare(seat: Path) -> None:
            notes = seat / ".goal-flight"
            notes.mkdir()
            (notes / "secret.txt").write_text("private\n", encoding="utf-8")
            (seat / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")

        branch, reused = _reclaim_dirty_seat(repo, prepare)
        names = _tree_names(repo, branch)
        assert_true("tracked file quarantined", "tracked.txt" in names)
        assert "abandoned.txt" not in names
        stash = _seat_payload_stash(reused, "abandoned")
        assert (stash / "payload" / ".goal-flight" / "secret.txt").read_text(
            encoding="utf-8"
        ) == "private\n"
        assert_true(
            "info/exclude goal-flight not quarantined",
            ".goal-flight/secret.txt" not in names,
        )


def test_global_exclude_ignored_goal_flight_dir_does_not_block_quarantine() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(
        Path(td), ".goal-flight/\n"
    ):
        repo = make_repo(Path(td))

        def prepare(seat: Path) -> None:
            notes = seat / ".goal-flight"
            notes.mkdir()
            (notes / "secret.txt").write_text("private\n", encoding="utf-8")
            (seat / "tracked.txt").write_text("abandoned edit\n", encoding="utf-8")

        branch, reused = _reclaim_dirty_seat(repo, prepare)
        names = _tree_names(repo, branch)
        assert_true("tracked file quarantined", "tracked.txt" in names)
        assert "abandoned.txt" not in names
        stash = _seat_payload_stash(reused, "abandoned")
        assert (stash / "payload" / ".goal-flight" / "secret.txt").read_text(
            encoding="utf-8"
        ) == "private\n"
        assert_true(
            "global-exclude goal-flight not quarantined",
            ".goal-flight/secret.txt" not in names,
        )


def test_tracked_goal_flight_is_quarantined() -> None:
    """Tracked ``.goal-flight`` edits follow the same quarantine rule as product files."""
    with tempfile.TemporaryDirectory() as td, seat_limit(1), isolated_git_excludes(Path(td)):
        repo = make_repo(Path(td))
        notes = repo / ".goal-flight"
        notes.mkdir()
        (notes / "keep.txt").write_text("keep\n", encoding="utf-8")
        git(repo, "add", ".goal-flight/keep.txt")
        git(repo, "commit", "-m", "track goal-flight")

        def prepare(seat: Path) -> None:
            (seat / ".goal-flight" / "keep.txt").write_text("changed\n", encoding="utf-8")

        branch, reused = _reclaim_dirty_seat(repo, prepare)
        names = _tree_names(repo, branch)
        assert_true("tracked file quarantined", ".goal-flight/keep.txt" in names)
        assert "abandoned.txt" not in names
        stash = _seat_payload_stash(reused, "abandoned")
        assert (stash / "payload" / "abandoned.txt").read_text(
            encoding="utf-8"
        ) == "preserve me\n"
        assert_true(
            "tracked goal-flight edit quarantined",
            git(repo, "show", f"{branch}:.goal-flight/keep.txt") == "changed",
        )
        assert_true(
            "tracked goal-flight file is back to HEAD after reset",
            (reused / ".goal-flight" / "keep.txt").read_text(encoding="utf-8") == "keep\n",
        )


def test_hwm_stays_after_release() -> None:
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "hwm-a", controller_label="lab"
        )
        second = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "hwm-b", controller_label="lab"
        )
        assert_true("grew to two", {first.path.name, second.path.name} == {"s-1", "s-2"})
        finish_seat_holder(first)
        finish_seat_holder(second)
        third = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "hwm-c", controller_label="lab"
        )
        try:
            assert_true("reuses existing seat", third.path.name in {"s-1", "s-2"})
            assert_true("does not mint s-3", not (third.path.parent / "s-3").exists())
            assert_true("captive pair remains", len(pooled_worktrees(repo)) == 2)
        finally:
            third.release()


def _rewrite_seat_holder_as_dead(repo: Path, seat_name: str, dispatch_id: str) -> None:
    """Simulate a released seat whose recorded native identity is proven dead."""
    lock_path = goalflight_worktree_pool.worktree_seat_lock_path(repo, seat_name)
    payload = json.loads(lock_path.read_text(encoding="utf-8"))
    payload["dispatch_id"] = dispatch_id
    payload["pid"] = 2147483647
    payload["start_token"] = "exited-test-worker"
    lock_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")


def _registry_inode(repo: Path, lock_path: Path) -> int | None:
    registry = goalflight_worktree_pool._lock_registry_path(
        goalflight_worktree_pool._git_common_dir(repo)
    )
    payload = json.loads(registry.read_text(encoding="utf-8"))
    record = payload["locks"].get(goalflight_worktree_pool._lock_registry_key(lock_path))
    if not isinstance(record, dict):
        return None
    return int(record["st_ino"])


def test_failed_seat_retirement_marks_unusable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "retirement-marker"
        )
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            lease.path, lease.dispatch_id
        )
        real_git = goalflight_worktree_pool._git

        def fail_remove(cwd: Path, *args: str, **kwargs):
            if args[:3] == ("worktree", "remove", "--force"):
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "injected retirement timeout"
                )
            return real_git(cwd, *args, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_git", fail_remove)
        marker = goalflight_worktree_pool._worktree_seat_unusable_path(lease.path)
        try:
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatResetRefused,
                match="could not retire worktree",
            ):
                goalflight_worktree_pool._retire_seat_worktree(
                    repo, lease.path, occupancy_lock=occupancy
                )
            assert marker.is_file()
            assert marker.read_text(encoding="utf-8") == "retirement failed\n"
        finally:
            occupancy.release()
            lease.release()


def test_selection_skips_marked_and_hollow_seats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(3):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        marked = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "marked-seat", base=base
        )
        hollow = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "hollow-seat", base=base
        )
        available = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "available-seat", base=base
        )
        (available.path / "later.txt").write_text("later\n", encoding="utf-8")
        git(available.path, "add", "later.txt")
        git(available.path, "commit", "-m", "later seat commit")
        marked_path = marked.path
        hollow_path = hollow.path
        available_path = available.path
        for lease in (marked, hollow, available):
            finish_seat_holder(lease)

        marker = goalflight_worktree_pool._worktree_seat_unusable_path(marked_path)
        marker.write_text("retirement failed\n", encoding="utf-8")
        (hollow_path / ".git").write_text(
            f"gitdir: {tmp_path / 'missing-admin'}\n", encoding="utf-8"
        )

        selected = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-hollow-seat", base=base
        )
        try:
            assert selected.path == available_path
            skipped = dict(selected.skipped_slots)
            assert "marked unusable" in skipped[marked_path.name]
            assert "Git" in skipped[hollow_path.name]
        finally:
            selected.release()


def test_gc_keeps_untracked_payload_in_intact_marked_seat(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "marked-dirty-seat"
        )
        seat = lease.path
        (seat / "committed.txt").write_text("committed\n", encoding="utf-8")
        git(seat, "add", "committed.txt")
        git(seat, "commit", "-m", "seat head to keep")
        head = git(seat, "rev-parse", "HEAD")
        untracked = seat / "untracked.txt"
        untracked.write_text("keep this payload\n", encoding="utf-8")
        finish_seat_holder(lease)

        marker = goalflight_worktree_pool._worktree_seat_unusable_path(seat)
        marker.write_text("retirement failed\n", encoding="utf-8")

        assert goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        entry = next(item for item in report["entries"] if item["path"] == str(seat))
        assert entry["decision"] == "retain"
        assert entry["conditions"]["clean"]["verdict"] == "no"
        assert entry["conditions"]["preserved"]["verdict"] == "yes"
        assert git(seat, "rev-parse", "HEAD") == head
        assert untracked.read_text(encoding="utf-8") == "keep this payload\n"
        assert marker.is_file()


def test_gc_retires_marked_hollow_seat_and_clears_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "marked-retirement"
        )
        seat = lease.path
        (seat / "unmerged.txt").write_text("keep the commit\n", encoding="utf-8")
        git(seat, "add", "unmerged.txt")
        git(seat, "commit", "-m", "unmerged seat commit")
        head = git(seat, "rev-parse", "HEAD")
        finish_seat_holder(lease)

        marker = goalflight_worktree_pool._worktree_seat_unusable_path(seat)
        marker.write_text("retirement failed\n", encoding="utf-8")
        (seat / ".git").unlink()

        assert goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        entry = next(item for item in report["entries"] if item["path"] == str(seat))
        assert entry["outcome"] == "removed"
        assert entry["keep_ref"]
        assert git(repo, "rev-parse", f"{entry['keep_ref']}^{{commit}}") == head
        assert not seat.exists()
        assert not marker.exists()
        listed, error = goalflight_worktree_gc.list_worktrees(repo)
        assert error is None
        assert all(item["path"] != str(seat) for item in listed)


def test_gc_repairs_unmarked_hollow_seat_and_it_is_reusable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "unmarked-hollow-seat"
        )
        seat = lease.path
        (seat / "unique.txt").write_text("keep its tip\n", encoding="utf-8")
        git(seat, "add", "unique.txt")
        git(seat, "commit", "-m", "unmarked hollow seat commit")
        head = git(seat, "rev-parse", "HEAD")
        finish_seat_holder(lease)

        marker = goalflight_worktree_pool._worktree_seat_unusable_path(seat)
        assert not marker.exists()
        (seat / "tracked.txt").unlink()
        (seat / ".git").unlink()

        assert goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        entry = next(item for item in report["entries"] if item["path"] == str(seat))
        assert entry["decision"] == "retain"
        assert entry["outcome"] == "retained"
        assert str(seat / "unique.txt") in entry["reason"]
        assert (seat / "unique.txt").read_text(encoding="utf-8") == "keep its tip\n"

        (seat / "unique.txt").unlink()
        assert goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"]
        ) == 0
        report = json.loads(capsys.readouterr().out)
        entry = next(item for item in report["entries"] if item["path"] == str(seat))
        assert entry["outcome"] == "removed"
        assert entry["keep_ref"]
        assert git(repo, "rev-parse", f"{entry['keep_ref']}^{{commit}}") == head
        assert not seat.exists()

        with goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-hollow-repair"
        ) as repaired:
            assert repaired.path == seat


def test_gc_does_not_repair_live_held_hollow_seat(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_pool_test_environment(monkeypatch, tmp_path, Path(os.devnull))
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lease = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "held-hollow-seat"
        )
        seat = lease.path
        (seat / ".git").unlink()
        try:
            assert goalflight_worktree_gc.main(
                [str(repo), "--into", "main", "--apply", "--json"]
            ) == 0
            report = json.loads(capsys.readouterr().out)
            entry = next(
                item for item in report["entries"] if item["path"] == str(seat)
            )
            assert entry["decision"] == "retain"
            assert "live lease" in entry["reason"] or "occupancy lock" in entry["reason"]
            assert seat.is_dir()
            listed, error = goalflight_worktree_gc.list_worktrees(repo)
            assert error is None
            assert any(item["path"] == str(seat) for item in listed)
        finally:
            lease.release()


def test_gc_removed_seat_is_recreated_at_capacity_for_dead_holder() -> None:
    """A dead HWM seat can be rebuilt after GC removes its checkout locks."""
    import goalflight_worktree_gc

    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "gc-removed")
        removed = first.path
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            removed, "gc-removed"
        )
        occupancy.release()
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(removed)
        stale_key = goalflight_worktree_pool._lock_registry_key(lock_path)
        assert _registry_inode(repo, lock_path) == lock_path.stat().st_ino
        first.release()
        record_finished_holder("gc-removed", project_root=repo)
        assert goalflight_worktree_gc.main(
            [str(repo), "--into", "main", "--apply", "--json"]
        ) == 0
        assert not removed.exists()
        registry = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        payload = json.loads(registry.read_text(encoding="utf-8"))
        assert stale_key not in payload["locks"]

        with goalflight_worktree_pool.acquire_worktree_seat(
            repo, "after-gc"
        ) as recreated:
            assert recreated.path == removed
        assert removed.is_dir()
        assert not (goalflight_worktree_pool.repository_worktree_root(repo) / "s-2").exists()
        lock_root = goalflight_worktree_pool._seat_lock_root(repo)
        assert goalflight_worktree_pool._ring_state_path(lock_root).is_file()
        assert goalflight_worktree_pool._read_ring_hwm(lock_root) == 1
        assert not (lock_root / "s-2.lock").exists()


def _remove_checkout_keep_registration(repo: Path, seat: Path) -> tuple[Path, int]:
    """Delete the checkout and its git admin dir. Leave the registry key."""
    lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
    registered = _registry_inode(repo, lock_path)
    assert registered == lock_path.stat().st_ino
    admin = lock_path.parent
    shutil.rmtree(seat)
    shutil.rmtree(admin)
    assert not seat.exists()
    assert not lock_path.exists()
    assert _registry_inode(repo, lock_path) == registered
    return lock_path, registered


def test_stale_registration_skips_slot_and_admits_next() -> None:
    """A stale occupancy registration skips that slot and admits a present seat.

    The checkout and admin dir are gone; the registry key remains. The
    allocator does not recreate the slot or the lock. A seat that is already
    present is still allocated. At f293f97c the same state recreates s-1.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "stale-holder")
        stale_path = first.path
        present = goalflight_worktree_pool.acquire_worktree_seat(repo, "present-seat")
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            stale_path, "stale-holder"
        )
        occupancy.release()
        finish_seat_holder(first)
        finish_seat_holder(present)
        lock_path, registered = _remove_checkout_keep_registration(repo, stale_path)

        nxt = goalflight_worktree_pool.acquire_worktree_seat(repo, "after-stale")
        try:
            assert nxt.path.name == "s-2"
            assert not stale_path.exists()
            assert not lock_path.exists()
            assert _registry_inode(repo, lock_path) == registered
            for name, reason in nxt.skipped_slots:
                if name == "s-1":
                    assert "repo_not_clean" in reason
                    assert "--drop-stale" in reason
        finally:
            nxt.release()


def test_stale_registration_is_never_admitted() -> None:
    """Repeated allocation never makes a stale slot admissible by itself.

    At f293f97c the first retry recreates the slot.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "stale-only")
        stale_path = first.path
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            stale_path, "stale-only"
        )
        occupancy.release()
        first.release()
        lock_path, registered = _remove_checkout_keep_registration(repo, stale_path)

        for dispatch_id in ("stale-retry-1", "stale-retry-2"):
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
            assert any(
                name == "s-1" and "repo_not_clean" in reason and "--drop-stale" in reason
                for name, reason in caught.value.skipped_slots
            )
            assert "repo_not_clean" in str(caught.value)
            assert "--drop-stale" in str(caught.value)
            assert not stale_path.exists()
            assert not lock_path.exists()
            assert _registry_inode(repo, lock_path) == registered


def test_missing_registered_seat_lock_is_local_and_gc_droppable() -> None:
    """A missing lock in a surviving seat admin dir does not block other seats."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        stale = goalflight_worktree_pool.acquire_worktree_seat(repo, "stale-seat")
        available = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "available-seat"
        )
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(stale.path)
        registered = _registry_inode(repo, lock_path)
        assert registered == lock_path.stat().st_ino
        finish_seat_holder(stale)
        finish_seat_holder(available)
        lock_path.unlink()
        assert lock_path.parent.is_dir()

        report = goalflight_worktree_pool._repo_clean_report(repo)
        assert report.clean, report.reason

        next_seat = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "reset-available-seat"
        )
        try:
            assert next_seat.path == available.path
            stale_reason = dict(next_seat.skipped_slots)[stale.path.name]
            remedy = goalflight_worktree_pool.drop_stale_command(
                repo.resolve(), str(lock_path.resolve())
            )
            assert stale_reason.endswith(f"then {remedy}")
            assert "repo_not_clean" in stale_reason
            assert not lock_path.exists()
            assert _registry_inode(repo, lock_path) == registered
        finally:
            finish_seat_holder(next_seat)

        again = goalflight_worktree_pool.acquire_worktree_seat(repo, "again")
        try:
            assert again.path == available.path
            assert dict(again.skipped_slots)[stale.path.name].endswith(
                f"then {remedy}"
            )
            assert _registry_inode(repo, lock_path) == registered
        finally:
            finish_seat_holder(again)

        assert goalflight_worktree_gc.main(
            [str(repo), "--drop-stale", str(lock_path)]
        ) == 0
        payload = goalflight_worktree_pool._read_lock_registry(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        assert str(lock_path) not in payload["locks"]
        assert lock_path.parent.is_dir()

        common = goalflight_worktree_pool._git_common_dir(repo)
        root_lock = common / goalflight_worktree_pool.OCCUPANCY_LOCK_NAME
        payload["locks"][goalflight_worktree_pool._lock_registry_key(root_lock)] = {
            "st_dev": 1,
            "st_ino": 1,
        }
        goalflight_worktree_pool._write_lock_registry(
            goalflight_worktree_pool._lock_registry_path(common), payload
        )
        report = goalflight_worktree_pool._repo_clean_report(repo)
        assert not report.clean
        assert f"registry file_missing {root_lock}" in report.items


def test_open_occupancy_inode_is_not_replaced() -> None:
    """An open occupancy inode is not replaced when its directory entry is gone.

    Its missing registration skips that seat without blocking another slot.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "open-fd")
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(holder.path)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            holder.path, "open-fd"
        )
        held_inode = os.fstat(occupancy.fileno()).st_ino
        assert _registry_inode(repo, lock_path) == held_inode
        holder.release()
        lock_path.unlink()
        _rewrite_seat_holder_as_dead(repo, "s-1", "open-fd")
        try:
            other = goalflight_worktree_pool.acquire_worktree_seat(repo, "other-seat")
            assert other.path.name == "s-2"
            other.release()
            assert (repo / "worktrees" / "s-2").is_dir()
            assert not lock_path.exists()
            assert _registry_inode(repo, lock_path) == held_inode
            assert os.fstat(occupancy.fileno()).st_ino == held_inode
        finally:
            occupancy.release()


def test_unproven_missing_occupancy_lock_is_skipped_not_admitted() -> None:
    """A missing registered occupancy lock is not recreated.

    The registry inode stays and the dirty checkout is left in place, while an
    unrelated seat remains available.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "still-live")
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(first.path)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            first.path, "still-live"
        )
        occupancy.release()
        registered = _registry_inode(repo, lock_path)
        assert registered == lock_path.stat().st_ino
        first.release()
        lock_path.unlink()
        (first.path / "dirty.txt").write_text("keep\n", encoding="utf-8")

        next_seat = goalflight_worktree_pool.acquire_worktree_seat(repo, "next-seat")
        try:
            assert next_seat.path.name == "s-2"
            assert any(name == "s-1" for name, _reason in next_seat.skipped_slots)
        finally:
            next_seat.release()
        assert not lock_path.exists()
        assert _registry_inode(repo, lock_path) == registered
        assert (first.path / "dirty.txt").read_text(encoding="utf-8") == "keep\n"


def test_gc_registration_drop_failure_keeps_the_worktree() -> None:
    """A drop that fails leaves the checkout and the registry key in place.

    The process exits non-zero so the next pass still sees the worktree.
    """
    import goalflight_worktree_gc

    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "gc-drop-fail")
        removed = first.path
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            removed, "gc-drop-fail"
        )
        occupancy.release()
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(removed)
        registered = _registry_inode(repo, lock_path)
        assert registered == lock_path.stat().st_ino
        first.release()
        record_finished_holder("gc-drop-fail", project_root=repo)
        original = goalflight_worktree_pool._drop_occupancy_registration
        called = {"n": 0}

        def boom(*_args, **_kwargs):
            called["n"] += 1
            raise OSError("injected drop failure")

        goalflight_worktree_pool._drop_occupancy_registration = boom
        try:
            code = goalflight_worktree_gc.main(
                [str(repo), "--into", "main", "--apply", "--json"]
            )
            assert code != 0
            assert called["n"] == 1
            assert removed.exists()
            assert lock_path.is_file()
            assert _registry_inode(repo, lock_path) == registered
        finally:
            goalflight_worktree_pool._drop_occupancy_registration = original


def test_admin_name_collision_is_skipped() -> None:
    """A slot whose git admin dir is s-51 is skipped, not guessed as s-5.

    Git appends a numeric suffix when the basename admin dir already exists.
    The allocator reads gitdir files. At f293f97c prune removes the prunable
    admin dir and the next allocation recreates worktrees/s-5.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(6):
        repo = make_repo(Path(td))
        held = [
            goalflight_worktree_pool.acquire_worktree_seat(repo, f"hold-{index}")
            for index in range(1, 5)
        ]
        try:
            common = goalflight_worktree_pool._git_common_dir(repo)
            (common / "worktrees" / "s-5").mkdir(parents=True)
            seed = repo / "worktrees" / "s-5"
            git(
                repo,
                "worktree",
                "add",
                "-b",
                "worktree/collision-seed",
                str(seed),
                "HEAD",
            )
            gitdir_text = (seed / ".git").read_text(encoding="utf-8")
            assert "/worktrees/s-51" in gitdir_text
            occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
                seed, "collision-seed"
            )
            occupancy.release()
            lock_path = goalflight_worktree_pool.worktree_path_lock_path(seed)
            assert lock_path.parent.name == "s-51"
            shutil.rmtree(seed)
            assert (common / "worktrees" / "s-51" / "gitdir").is_file()
            guessed = (
                common
                / "worktrees"
                / "s-5"
                / goalflight_worktree_pool.OCCUPANCY_LOCK_NAME
            )
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "after-collision"
                )
            assert not seed.exists()
            assert not (repo / "worktrees" / "s-6").exists()
            assert (common / "worktrees" / "s-51" / "gitdir").is_file()
            assert not guessed.exists()
            assert any(
                name == "s-5"
                and "admin_dir" in reason
                and "s-51" in reason
                and "--drop-stale" in reason
                for name, reason in caught.value.skipped_slots
            )
            released = held.pop()
            released_path = released.path
            finish_seat_holder(released)
            nxt = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "reuse-present"
            )
            try:
                assert nxt.path == released_path
                assert not seed.exists()
                assert not (repo / "worktrees" / "s-6").exists()
                assert (common / "worktrees" / "s-51" / "gitdir").is_file()
                assert not guessed.exists()
            finally:
                nxt.release()
        finally:
            for lease in held:
                lease.release()


def test_occupied_seat_is_still_refused() -> None:
    """A live occupancy flock refuses that seat.

    Preservation control: the same refusal holds at f293f97c.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "live-occupancy")
        branch = git(holder.path, "rev-parse", "--abbrev-ref", "HEAD")
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            holder.path, "live-occupancy"
        )
        try:
            holder.release()
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "intruder")
            assert git(holder.path, "rev-parse", "--abbrev-ref", "HEAD") == branch
            assert ("s-1", "stale_registration") not in getattr(
                caught.value, "skipped_slots", ()
            )
        finally:
            occupancy.release()


def test_nonmanaged_branch_does_not_create_occupancy_lock() -> None:
    """A dead seat on a non-managed branch stays missing its occupancy lock.

    Preservation control: no lock is created. At f293f97c the repair path
    does not exist, so the file stays absent there too.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "topic-holder")
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(holder.path)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            holder.path, "topic-holder"
        )
        occupancy.release()
        registered = _registry_inode(repo, lock_path)
        git(holder.path, "checkout", "-b", "topic")
        holder.release()
        lock_path.unlink()
        _rewrite_seat_holder_as_dead(repo, "s-1", "topic-holder")
        for dispatch_id in ("first-try", "second-try"):
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable):
                goalflight_worktree_pool.acquire_worktree_seat(repo, dispatch_id)
            assert not lock_path.exists()
            assert _registry_inode(repo, lock_path) == registered


def test_gc_lock_path_inspection_error_is_a_failure() -> None:
    """A lock-path inspection error does not remove the checkout.

    At 3a78ff76 the error becomes "no lock", removal proceeds, and the
    registry key is left behind with exit 0.
    """
    import goalflight_worktree_gc

    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "gc-inspect")
        removed = first.path
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            removed, "gc-inspect"
        )
        occupancy.release()
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(removed)
        registered = _registry_inode(repo, lock_path)
        first.release()
        record_finished_holder("gc-inspect", project_root=repo)
        original = goalflight_worktree_pool.worktree_path_lock_path

        def boom(_target):
            raise goalflight_worktree_pool.WorktreeSeatError(
                "injected path inspection failure"
            )

        goalflight_worktree_pool.worktree_path_lock_path = boom
        try:
            code = goalflight_worktree_gc.main(
                [str(repo), "--into", "main", "--apply", "--json"]
            )
        finally:
            goalflight_worktree_pool.worktree_path_lock_path = original
        assert code != 0
        assert removed.exists()
        assert lock_path.is_file()
        assert _registry_inode(repo, lock_path) == registered


def test_gc_quarantine_failure_restores_registration() -> None:
    """A failed quarantine leaves the checkout registered and reusable."""
    import goalflight_worktree_gc

    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "gc-deadline")
        removed = first.path
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            removed, "gc-deadline"
        )
        occupancy.release()
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(removed)
        registered = _registry_inode(repo, lock_path)
        assert registered == lock_path.stat().st_ino
        first.release()
        record_finished_holder("gc-deadline", project_root=repo)
        original = goalflight_worktree_gc._quarantine_remove

        def expired(_repo, _path, _quarantine, **kwargs):
            return False, "quarantine deadline expired; retaining checkout", False

        goalflight_worktree_gc._quarantine_remove = expired
        try:
            code = goalflight_worktree_gc.main(
                [str(repo), "--into", "main", "--apply", "--json"]
            )
        finally:
            goalflight_worktree_gc._quarantine_remove = original
        assert code == 0
        assert removed.exists()
        assert lock_path.is_file()
        assert _registry_inode(repo, lock_path) == registered
        adopted = goalflight_worktree_pool.acquire_worktree_seat(repo, "after-deadline")
        try:
            assert adopted.path.name == "s-1"
            assert _registry_inode(repo, lock_path) == lock_path.stat().st_ino
        finally:
            adopted.release()


def test_suffix_collision_skip_survives_later_allocation() -> None:
    """A later acquire must still skip a slot whose suffixed admin dir remains.

    The acquire that takes another seat used to run ``git worktree prune`` and
    delete that admin dir. The third acquire then created the slot beside the
    inode a holder still had open.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(8):
        repo = make_repo(Path(td))
        held = [
            goalflight_worktree_pool.acquire_worktree_seat(repo, f"hold-{index}")
            for index in range(1, 5)
        ]
        occupancy = None
        first = None
        second = None
        third = None
        try:
            common = goalflight_worktree_pool._git_common_dir(repo)
            (common / "worktrees" / "s-5").mkdir(parents=True)
            seed = repo / "worktrees" / "s-5"
            git(
                repo,
                "worktree",
                "add",
                "-b",
                "worktree/collision-seed",
                str(seed),
                "HEAD",
            )
            assert "/worktrees/s-51" in (seed / ".git").read_text(encoding="utf-8")
            occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
                seed, "collision-seed"
            )
            held_inode = os.fstat(occupancy.fileno()).st_ino
            lock_path = goalflight_worktree_pool.worktree_path_lock_path(seed)
            assert lock_path.parent.name == "s-51"
            shutil.rmtree(seed)
            admin_gitdir = common / "worktrees" / "s-51" / "gitdir"
            assert admin_gitdir.is_file()

            def stale_skip(slots):
                return any(
                    name == "s-5"
                    and "admin_dir" in reason
                    and "s-51" in reason
                    and "--drop-stale" in reason
                    for name, reason in slots
                )

            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as first_caught:
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "after-collision"
                )
            assert stale_skip(first_caught.value.skipped_slots)
            assert admin_gitdir.is_file()
            assert not seed.exists()
            assert os.fstat(occupancy.fileno()).st_ino == held_inode

            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as second_caught:
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "second-acquire"
                )
            assert stale_skip(second_caught.value.skipped_slots)
            assert admin_gitdir.is_file()

            released = held.pop()
            released_path = released.path
            finish_seat_holder(released)
            third = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "third-acquire"
            )
            assert third.path == released_path
            assert third.path.name != "s-5"
            assert not seed.exists()
            assert not (repo / "worktrees" / "s-6").exists()
            assert admin_gitdir.is_file()
            assert os.fstat(occupancy.fileno()).st_ino == held_inode
            assert _registry_inode(repo, lock_path) == held_inode
        finally:
            for lease in (third, second, first):
                if lease is not None:
                    lease.release()
            if occupancy is not None:
                occupancy.release()
            for lease in held:
                lease.release()


def test_registered_worktree_add_refusal_skips_slot() -> None:
    """Git's 'already registered worktree' refusal skips that slot.

    The pre-check is bypassed so ``worktree add`` is what refuses. Prune used
    to delete the registration first and the add then succeeded.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(6), pytest.MonkeyPatch.context() as monkeypatch:
        repo = make_repo(Path(td))
        held = [
            goalflight_worktree_pool.acquire_worktree_seat(repo, f"hold-{index}")
            for index in range(1, 5)
        ]
        try:
            common = goalflight_worktree_pool._git_common_dir(repo)
            (common / "worktrees" / "s-5").mkdir(parents=True)
            seed = repo / "worktrees" / "s-5"
            git(
                repo,
                "worktree",
                "add",
                "-b",
                "worktree/registered-seed",
                str(seed),
                "HEAD",
            )
            assert "/worktrees/s-51" in (seed / ".git").read_text(encoding="utf-8")
            shutil.rmtree(seed)
            admin_gitdir = common / "worktrees" / "s-51" / "gitdir"
            assert admin_gitdir.is_file()
            monkeypatch.setattr(
                goalflight_worktree_pool,
                "_repo_clean_report",
                lambda project_root: goalflight_worktree_pool._RepoCleanReport(
                    [], repo=project_root
                ),
            )
            nxt = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "after-registered-add"
            )
            try:
                assert nxt.path.name == "s-6"
                assert not seed.exists()
                assert admin_gitdir.is_file()
                assert any(
                    name == "s-5"
                    and "git " in reason
                    and "admin_dir:" not in reason
                    for name, reason in nxt.skipped_slots
                )
            finally:
                nxt.release()
        finally:
            for lease in held:
                lease.release()


def test_unreadable_gitdir_skips_only_candidate_slots() -> None:
    """An unreadable gitdir makes the repository not clean.

    Absent slots stay absent. The skip names every unreadable admin directory.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(3):
        repo = make_repo(Path(td))
        common = goalflight_worktree_pool._git_common_dir(repo)
        worktrees = common / "worktrees"
        junk_gitdir = worktrees / "junk" / "gitdir"
        slot_gitdir = worktrees / "s-1" / "gitdir"
        junk_gitdir.parent.mkdir(parents=True)
        slot_gitdir.parent.mkdir(parents=True)
        junk_gitdir.write_text("not a checkout\n", encoding="utf-8")
        slot_gitdir.write_text("not a checkout\n", encoding="utf-8")
        junk_gitdir.chmod(0)
        slot_gitdir.chmod(0)
        try:
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(
                    repo, "narrow-unknown"
                )
            assert not (repo / "worktrees" / "s-1").exists()
            assert not (repo / "worktrees" / "s-2").exists()
            assert not (repo / "worktrees" / "s-3").exists()
            text = str(caught.value)
            assert "repo_not_clean" in text
            assert "--drop-stale" not in text
            assert "operator must inspect" in text
            assert "gitdir_unreadable" in text
            assert "junk" in text
            assert "s-1" in text
        finally:
            junk_gitdir.chmod(0o644)
            slot_gitdir.chmod(0o644)


def test_unknown_path_skip_reaches_success_and_exhaustion() -> None:
    """An unreadable seat path is a skip on success and on the capacity refusal.

    ``_path_presence`` reports unknown for ``s-1``. The rest of the pool is
    still allocated, and a one-seat cap names that skip instead of dropping it.
    """
    real = goalflight_worktree_pool._path_presence

    def wrapped(path: Path) -> str:
        if Path(path).name == "s-1":
            return "unknown"
        return real(path)

    with tempfile.TemporaryDirectory() as td, pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(goalflight_worktree_pool, "_path_presence", wrapped)
        open_root = Path(td) / "open"
        open_root.mkdir()
        with seat_limit(2):
            repo = make_repo(open_root)
            nxt = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "after-unknown"
            )
            try:
                assert nxt.path.name == "s-2"
                reasons = [
                    reason for name, reason in nxt.skipped_slots if name == "s-1"
                ]
                assert reasons
                assert all(
                    reason.startswith("occupancy_unknown:") and "/s-1" in reason
                    for reason in reasons
                )
                buf = io.StringIO()
                args = SimpleNamespace(
                    dispatch_id="after-unknown",
                    agent="test",
                    shape="bash",
                    dispatch_warnings=[],
                )
                with contextlib.redirect_stderr(buf):
                    goalflight_dispatch._note_skipped_worktree_seats(
                        args, nxt.skipped_slots
                    )
                assert buf.getvalue() == ""
                assert len(args.dispatch_warnings) == 1
                warning = args.dispatch_warnings[0]
                assert warning.startswith("WARN: skipped worktree seats: ")
                assert warning.endswith("; launch continues")
                assert "s-1=" in warning
                assert "occupancy_unknown:" in warning
                metadata = goalflight_dispatch._prelaunch_status_metadata(args)
                assert metadata["skipped_worktree_seats"][0]["seat"] == "s-1"
                assert metadata["skipped_worktree_seats"][0]["reason"].startswith(
                    "occupancy_unknown:"
                )
            finally:
                nxt.release()
        full_root = Path(td) / "full"
        full_root.mkdir()
        with seat_limit(1):
            repo = make_repo(full_root)
            with pytest.raises(
                goalflight_worktree_pool.WorktreeSeatUnavailable
            ) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "unknown-full")
            reasons = [
                reason
                for name, reason in caught.value.skipped_slots
                if name == "s-1"
            ]
            assert reasons
            assert all(
                reason.startswith("occupancy_unknown:") and "/s-1" in reason
                for reason in reasons
            )
            buf = io.StringIO()
            with contextlib.redirect_stderr(buf):
                goalflight_dispatch._emit_skipped_worktree_seat_failure(caught.value)
            payload = json.loads(buf.getvalue().splitlines()[0])
            assert payload["skipped_worktree_seats"][0]["seat"] == "s-1"


def test_reset_refusal_keeps_earlier_skips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reset refusal still carries skips accumulated before that seat."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "stale-before-reset")
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            first.path, "stale-before-reset"
        )
        occupancy.release()
        first.release()
        second = goalflight_worktree_pool.acquire_worktree_seat(repo, "reset-refused")
        (second.path / ".gitignore").write_text("build/\n", encoding="utf-8")
        git(second.path, "add", ".gitignore")
        git(second.path, "commit", "-m", "ignore build")
        target = repo / "build" / "x"
        target.parent.mkdir()
        target.write_text("target\n", encoding="utf-8")
        git(repo, "add", "build/x")
        git(repo, "commit", "-m", "add build target")
        collision = second.path / "build"
        collision.mkdir()
        (collision / "payload").write_text("must survive\n", encoding="utf-8")
        finish_seat_holder(second)
        _remove_checkout_keep_registration(repo, repo / "worktrees" / "s-1")

        original_remint = goalflight_worktree_pool._remint_reused_seat

        def refuse_second_seat(
            project_root: Path, path: Path, **kwargs
        ) -> bool:
            if path.name == "s-2":
                raise goalflight_worktree_pool.WorktreeSeatResetRefused(
                    "simulated reset refusal"
                )
            return original_remint(project_root, path, **kwargs)

        monkeypatch.setattr(
            goalflight_worktree_pool, "_remint_reused_seat", refuse_second_seat
        )

        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatResetRefused
        ) as caught:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "after-reset-refusal")
        matched = [reason for name, reason in caught.value.skipped_slots if name == "s-1"]
        assert matched
        assert all(
            "repo_not_clean" in reason and "--drop-stale" in reason for reason in matched
        )
        assert "s-1=" in str(caught.value)
        assert "repo_not_clean" in str(caught.value)
        assert "s-2" in str(caught.value)
        stash = _seat_payload_stash(second.path, "reset-refused")
        assert (stash / "payload" / "build" / "payload").read_text(
            encoding="utf-8"
        ) == "must survive\n"
        buf = io.StringIO()
        with contextlib.redirect_stderr(buf):
            goalflight_dispatch._emit_skipped_worktree_seat_failure(caught.value)
        payload = json.loads(buf.getvalue().splitlines()[0])
        assert payload["skipped_worktree_seats"][0]["seat"] == "s-1"
        assert "repo_not_clean" in payload["skipped_worktree_seats"][0]["reason"]
        assert "--drop-stale" in payload["skipped_worktree_seats"][0]["reason"]


def test_missing_gitdir_does_not_admit_replacement() -> None:
    """A missing gitdir file is stale. The registered inode is not replaced."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "missing-gitdir")
        seat = holder.path
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, "missing-gitdir"
        )
        held_inode = os.fstat(occupancy.fileno()).st_ino
        registered = _registry_inode(repo, lock_path)
        holder.release()
        gitdir = lock_path.parent / "gitdir"
        shutil.rmtree(seat)
        gitdir.unlink()
        try:
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "replacement")
            message = str(caught.value)
            assert "repo_not_clean" in message
            assert "--drop-stale" not in message
            assert "operator must inspect" in message
            assert "gitdir_missing" in message or "file_missing" in message
            assert not seat.exists()
            assert not (seat.parent / "s-2").exists()
            assert os.fstat(occupancy.fileno()).st_ino == held_inode
            assert _registry_inode(repo, lock_path) == registered
        finally:
            occupancy.release()


def test_moved_worktree_unreadable_gitdir_does_not_admit_destination() -> None:
    """A moved worktree with an unreadable gitdir does not free its admin id."""
    with tempfile.TemporaryDirectory() as td, seat_limit(3):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "moved")
        holder.release()
        dest = repo / "worktrees" / "s-3"
        git(repo, "worktree", "move", str(holder.path), str(dest))
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(dest)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(dest, "moved")
        held_inode = os.fstat(occupancy.fileno()).st_ino
        registered = _registry_inode(repo, lock_path)
        gitdir = lock_path.parent / "gitdir"
        shutil.rmtree(dest)
        gitdir.chmod(0)
        try:
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
                goalflight_worktree_pool.acquire_worktree_seat(repo, "beside")
            message = str(caught.value)
            assert "repo_not_clean" in message
            assert "--drop-stale" not in message
            assert "operator must inspect" in message
            assert "gitdir_unreadable" in message
            assert not (repo / "worktrees" / "s-1").exists()
            assert not (repo / "worktrees" / "s-2").exists()
            assert not dest.exists()
            assert os.fstat(occupancy.fileno()).st_ino == held_inode
            assert _registry_inode(repo, lock_path) == registered
        finally:
            gitdir.chmod(0o644)
            occupancy.release()


def test_full_pool_skips_absent_slot_and_uses_present_seat() -> None:
    """At capacity, an absent slot is skipped while an existing seat is reusable."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2), pytest.MonkeyPatch.context() as monkeypatch:
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "seed-one")
        second = goalflight_worktree_pool.acquire_worktree_seat(repo, "seed-two")
        first_path = first.path
        second_path = second.path
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(first_path)
        admin = lock_path.parent
        key = goalflight_worktree_pool._lock_registry_key(lock_path)
        finish_seat_holder(first)
        finish_seat_holder(second)
        shutil.rmtree(first_path)
        shutil.rmtree(admin)
        registry = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        payload = json.loads(registry.read_text(encoding="utf-8"))
        payload["locks"].pop(key, None)
        registry.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        nxt = goalflight_worktree_pool.acquire_worktree_seat(repo, "use-present")
        try:
            assert nxt.path == second_path
            assert not first_path.exists()
        finally:
            nxt.release()


def test_pinned_allocation_keeps_discovered_skips() -> None:
    """A pinned allocation keeps skips found while the allocation lock was held."""
    real = goalflight_worktree_pool._path_presence

    def wrapped(path: Path) -> str:
        if Path(path).name == "s-1":
            return "unknown"
        return real(path)

    with tempfile.TemporaryDirectory() as td, seat_limit(2), pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(goalflight_worktree_pool, "_path_presence", wrapped)
        repo = make_repo(Path(td))
        created = goalflight_worktree_pool.acquire_worktree_seat(repo, "create-s2")
        try:
            assert created.path.name == "s-2"
        finally:
            finish_seat_holder(created)
        pinned = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "pin-s2", occupy_path=created.path, reset=False
        )
        try:
            assert pinned.path == created.path
            assert any(
                name == "s-1" and reason.startswith("occupancy_unknown:")
                for name, reason in pinned.skipped_slots
            )
        finally:
            pinned.release()


def test_drop_stale_removes_one_item_and_refuses_live(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The operator action drops one stale item and refuses a live one."""
    import goalflight_worktree_gc

    help_out = io.StringIO()
    with contextlib.redirect_stdout(help_out):
        with pytest.raises(SystemExit) as caught:
            goalflight_worktree_gc.main(["--help"])
    assert caught.value.code == 0
    help_text = help_out.getvalue()
    assert "--drop-stale" in help_text
    assert "after a reboot" in help_text

    def run_drop(repo: Path, item: str) -> tuple[int, str, str]:
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = goalflight_worktree_gc.main([str(repo), "--drop-stale", item])
        return code, out.getvalue(), err.getvalue()

    monkeypatch.setenv("GOALFLIGHT_WORKTREE_COMPLETE_RETENTION_GRACE_S", "3153600000")
    with tempfile.TemporaryDirectory() as td, seat_limit(3):
        repo = make_repo(Path(td))
        seats = [
            goalflight_worktree_pool.acquire_worktree_seat(repo, f"drop-{index}")
            for index in range(1, 4)
        ]
        locks = [
            goalflight_worktree_pool.worktree_path_lock_path(seat.path) for seat in seats
        ]
        for seat in seats:
            occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
                seat.path, seat.dispatch_id
            )
            occupancy.release()
        admins = [lock.parent for lock in locks]
        keys = [goalflight_worktree_pool._lock_registry_key(lock) for lock in locks]
        for seat in seats:
            finish_seat_holder_at(
                seat, state="complete", ended_at="2026-01-01T00:00:00Z"
            )
        shutil.rmtree(seats[0].path)
        shutil.rmtree(seats[1].path)
        assert admins[0].is_dir() and admins[1].is_dir() and seats[2].path.is_dir()

        code, out, _err = run_drop(repo, str(admins[0]))
        assert code == 0, out
        assert not admins[0].exists()
        assert admins[1].is_dir()
        assert seats[2].path.is_dir()
        registry = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        payload = json.loads(registry.read_text(encoding="utf-8"))
        assert keys[0] not in payload["locks"]
        assert keys[1] in payload["locks"]
        assert keys[2] in payload["locks"]

        code, _out, err = run_drop(repo, str(admins[2]))
        assert code == 1
        assert seats[2].path.is_dir()
        assert admins[2].is_dir()
        assert "still exists" in err
        payload = json.loads(registry.read_text(encoding="utf-8"))
        assert keys[2] in payload["locks"]

        code, _out, err = run_drop(repo, str(locks[1]))
        assert code == 1
        assert locks[1].is_file()
        assert "still exists" in err
        payload = json.loads(registry.read_text(encoding="utf-8"))
        assert keys[1] in payload["locks"]

        shutil.rmtree(admins[1])
        assert not locks[1].exists()
        code, out, err = run_drop(repo, str(locks[1]))
        assert code == 0, err
        payload = json.loads(registry.read_text(encoding="utf-8"))
        assert keys[1] not in payload["locks"]
        assert keys[2] in payload["locks"]
        assert seats[2].path.is_dir()

        busy = goalflight_worktree_pool.acquire_worktree_seat(repo, "hold-live")
        try:
            assert busy.path == seats[2].path
            with goalflight_worktree_pool.acquire_worktree_seat(
                repo, "recreated"
            ) as recreated:
                assert recreated.path in {seats[0].path, seats[1].path}
            assert seats[2].path.is_dir()
        finally:
            busy.release()


def test_drop_stale_refuses_unproven_admin_and_symlink() -> None:
    """Unknown checkout location and a symlinked admin are not droppable.

    A missing or empty gitdir does not prove the checkout is absent. A
    symlink under .git/worktrees is not clean and is left in place.
    """
    import goalflight_worktree_gc

    def run_drop(repo: Path, item: str) -> tuple[int, str, str]:
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = goalflight_worktree_gc.main([str(repo), "--drop-stale", item])
        return code, out.getvalue(), err.getvalue()

    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(repo, "present-gitdir")
        seat = holder.path
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
        admin = lock_path.parent
        gitdir = admin / "gitdir"
        holder.release()
        gitdir.unlink()
        code, _out, err = run_drop(repo, str(admin))
        assert code == 1, err
        assert "proven missing" in err
        assert admin.is_dir()
        assert seat.is_dir()
        assert "--drop-stale" not in goalflight_worktree_pool._repo_clean_report(repo).reason

        gitdir.write_text("\n", encoding="utf-8")
        shutil.rmtree(seat)
        code, _out, err = run_drop(repo, str(admin))
        assert code == 1, err
        assert "proven missing" in err
        assert admin.is_dir()
        assert not seat.exists()

        common = goalflight_worktree_pool._git_common_dir(repo)
        outside = Path(td) / "outside-admin"
        outside.mkdir()
        (outside / "gitdir").write_text(
            str(Path(td) / "outside-checkout" / ".git") + "\n", encoding="utf-8"
        )
        link = common / "worktrees" / "linked"
        link.symlink_to(outside, target_is_directory=True)
        report = goalflight_worktree_pool._repo_clean_report(repo)
        assert not report.clean
        assert any(
            item.startswith("admin_dir symlink ") and str(link) in item
            for item in report.items
        )
        assert "--drop-stale" not in report.reason
        assert "operator must inspect" in report.reason
        assert str(link) in report.reason
        code, _out, err = run_drop(repo, str(link))
        assert code == 1, err
        assert link.is_symlink()
        assert outside.is_dir()
        assert (outside / "gitdir").is_file()


def test_clean_recheck_blocks_admin_that_appears_before_add() -> None:
    """A stale admin that appears after the scan snapshot blocks creation.

    The mutation lock stays held across git worktree add and is released
    before checkout. The admission lock does not stay held: a zero wait
    budget must still fail fast when that lock is busy.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1), pytest.MonkeyPatch.context() as monkeypatch:
        repo = make_repo(Path(td))
        common = goalflight_worktree_pool._git_common_dir(repo)
        worktrees = common / "worktrees"
        real_report = goalflight_worktree_pool._repo_clean_report
        state = {"calls": 0}

        def wrapped(root: Path):
            state["calls"] += 1
            if state["calls"] >= 2:
                (worktrees / "appeared").mkdir(parents=True, exist_ok=True)
            return real_report(root)

        monkeypatch.setattr(goalflight_worktree_pool, "_repo_clean_report", wrapped)
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "after-appear")
        assert "repo_not_clean" in str(caught.value)
        assert not (repo / "worktrees" / "s-1").exists()
        assert (worktrees / "appeared").is_dir()

    with tempfile.TemporaryDirectory() as td, seat_limit(1), pytest.MonkeyPatch.context() as monkeypatch:
        repo = make_repo(Path(td))
        config = write_pool_config(Path(td), repo)
        configure_pool_test_environment(monkeypatch, Path(td), config)
        lock_root = goalflight_worktree_pool._seat_lock_root(repo)
        mutation_path = lock_root / "worktree-mutation.lock"
        admission_path = lock_root / "allocation.lock"
        real_git = goalflight_worktree_pool._git
        observed = {
            "mutation": None,
            "admission": None,
            "checkout_mutation": None,
        }

        def probe(path: Path) -> bool:
            fd = os.open(path, os.O_RDWR)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                fcntl.flock(fd, fcntl.LOCK_UN)
                return False
            finally:
                os.close(fd)

        def wrapped(cwd: Path, *args: str, **kwargs):
            if args[:2] == ("worktree", "add") and observed["mutation"] is None:
                observed["mutation"] = probe(mutation_path)
                observed["admission"] = probe(admission_path)
            return real_git(cwd, *args, **kwargs)

        real_create = goalflight_worktree_pool._create_seat_worktree

        def observe_registration(*args, after_add, **kwargs):
            def finish_registration():
                after_add()
                observed["checkout_mutation"] = probe(mutation_path)

            return real_create(*args, after_add=finish_registration, **kwargs)

        monkeypatch.setattr(goalflight_worktree_pool, "_git", wrapped)
        monkeypatch.setattr(goalflight_worktree_pool, "_create_seat_worktree", observe_registration)
        lease = goalflight_worktree_pool.acquire_worktree_seat(repo, "lock-held-add")
        try:
            assert lease.path.name == "s-1"
            assert (lease.path / "tracked.txt").is_file()
        finally:
            lease.release()
        assert observed["mutation"] is True
        assert observed["admission"] is False
        assert observed["checkout_mutation"] is False


def test_failed_create_releases_mutation_before_admission_lock() -> None:
    """A failed absent create drops mutation before the next admission attempt.

    An admission holder may then wait for mutation. Retaking admission while
    the failed create still holds mutation would invert that lock order.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        pool = goalflight_worktree_pool
        started = threading.Event()
        admission_held = threading.Event()
        original = pool._create_seat_worktree
        holder_result: dict = {}

        def fail_add(*_args, **_kwargs):
            started.set()
            assert admission_held.wait(timeout=5), "admission holder did not arrive"
            raise pool.WorktreeSeatUnavailable(
                "worktree s-1 skipped (injected); refusing recreate",
                seat_name="s-1",
                reason="injected",
            )

        def hold_admission_then_mutation() -> None:
            try:
                assert started.wait(timeout=5), "create did not reach add"
                with pool._hold_worktree_allocation_lock(repo):
                    admission_held.set()
                    time.sleep(0.2)
                    deadline = time.monotonic() + 2.0
                    with pool._hold_worktree_mutation_lock(repo, deadline=deadline):
                        holder_result["got_mutation"] = True
            except Exception as exc:
                holder_result["error"] = repr(exc)
                holder_result.setdefault("got_mutation", False)

        pool._create_seat_worktree = fail_add
        holder = threading.Thread(target=hold_admission_then_mutation)
        holder.start()
        try:
            with pytest.raises(pool.WorktreeSeatError):
                pool.acquire_worktree_seat(repo, "create-fail")
        finally:
            pool._create_seat_worktree = original
            holder.join(timeout=8)
        assert not holder.is_alive(), "failed create deadlocked with the admission holder"
        assert holder_result.get("got_mutation") is True, holder_result


def test_present_checkout_without_occupant_names_an_operator_action() -> None:
    """A present seat with no dispatch branch is named for inspection.

    It stays counted, and the refusal does not offer a removal command.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(1):
        repo = make_repo(Path(td))
        seat = repo / "worktrees" / "s-1"
        seat.parent.mkdir()
        git(repo, "worktree", "add", "--detach", "-q", str(seat), "HEAD")
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as caught:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "stuck-empty")
        text = str(caught.value)
        assert "operator must inspect" in text
        assert "s-1" in text
        assert "--drop-stale" not in text
        assert seat.is_dir()
        assert not (repo / "worktrees" / "s-2").exists()


def test_branch_owner_after_add_refusal_skips_slot() -> None:
    """A branch owner discovered after git refuses the add skips that slot."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2), pytest.MonkeyPatch.context() as monkeypatch:
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "seed-absent")
        second = goalflight_worktree_pool.acquire_worktree_seat(repo, "seed-present")
        first_path = first.path
        second_path = second.path
        (second_path / "ahead.txt").write_text("ahead\n", encoding="utf-8")
        git(second_path, "add", "ahead.txt")
        git(second_path, "commit", "-m", "ahead of base")
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(first_path)
        admin = lock_path.parent
        key = goalflight_worktree_pool._lock_registry_key(lock_path)
        seat_lock = goalflight_worktree_pool.worktree_seat_lock_path(repo, first_path.name)
        seat_key = goalflight_worktree_pool._lock_registry_key(seat_lock)
        finish_seat_holder(first)
        finish_seat_holder(second)
        shutil.rmtree(first_path)
        shutil.rmtree(admin)
        seat_lock.unlink()
        registry = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        payload = json.loads(registry.read_text(encoding="utf-8"))
        payload["locks"].pop(key, None)
        payload["locks"].pop(seat_key, None)
        registry.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        real_git = goalflight_worktree_pool._git
        real_owner = goalflight_worktree_pool._worktree_checking_out_branch
        saw_add = {"hit": False}

        def wrapped_git(cwd: Path, *args: str, **kwargs):
            if args[:2] == ("worktree", "add") and any(
                str(arg).endswith("/s-1") or str(arg).endswith("s-1") for arg in args
            ):
                saw_add["hit"] = True
                raise goalflight_worktree_pool.WorktreeSeatError(
                    "fatal: refusing to add s-1"
                )
            return real_git(cwd, *args, **kwargs)

        def wrapped_owner(
            root: Path, branch: str, *, deadline: float | None = None
        ):
            if saw_add["hit"]:
                return second_path
            return real_owner(root, branch, deadline=deadline)

        monkeypatch.setattr(goalflight_worktree_pool, "_git", wrapped_git)
        monkeypatch.setattr(
            goalflight_worktree_pool, "_worktree_checking_out_branch", wrapped_owner
        )
        nxt = goalflight_worktree_pool.acquire_worktree_seat(repo, "skip-owned-branch")
        try:
            assert saw_add["hit"]
            assert nxt.path == second_path
            assert any(
                name == "s-1" and "dispatch_branch_in_use:s-2" in reason
                for name, reason in nxt.skipped_slots
            ), nxt.skipped_slots
        finally:
            nxt.release()


def test_not_clean_identity_mismatch_has_no_drop_command() -> None:
    """A lock file whose registry inode differs is named for inspection only.

    The file is still present, so its checkout location is not proven absent
    and ``--drop-stale`` must not be offered. A further allocation does not
    open another seat beside it.
    """
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        holder = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "identity-mismatch"
        )
        seat = holder.path
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(seat)
        occupancy = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            seat, "identity-mismatch"
        )
        occupancy.release()
        finish_seat_holder(holder)
        registered = _registry_inode(repo, lock_path)
        assert registered == lock_path.stat().st_ino
        registry = goalflight_worktree_pool._lock_registry_path(
            goalflight_worktree_pool._git_common_dir(repo)
        )
        payload = json.loads(registry.read_text(encoding="utf-8"))
        key = goalflight_worktree_pool._lock_registry_key(lock_path)
        payload["locks"][key]["st_ino"] = registered + 1
        registry.write_text(
            json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8"
        )

        report = goalflight_worktree_pool._repo_clean_report(repo)
        assert not report.clean
        assert any("identity_differs" in item and key in item for item in report.items)
        assert "--drop-stale" not in report.reason
        assert "operator must inspect" in report.reason
        assert key in report.reason

        with pytest.raises(OSError) as caught:
            goalflight_worktree_pool.drop_one_stale_worktree_item(repo, str(lock_path))
        assert caught.value.errno == errno.EBUSY
        assert lock_path.is_file()
        assert _registry_inode(repo, lock_path) == registered + 1
        with pytest.raises(goalflight_worktree_pool.WorktreeSeatUnavailable) as refused:
            goalflight_worktree_pool.acquire_worktree_seat(repo, "no-new-seat")
        text = str(refused.value)
        assert "--drop-stale" not in text
        assert "operator must inspect" in text
        assert "identity_differs" in text
        assert seat.is_dir()
        assert not (repo / "worktrees" / "s-2").exists()
        assert lock_path.is_file()
        assert _registry_inode(repo, lock_path) == registered + 1


def test_live_canonical_occupancy_does_not_block_absent_seat_creation(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        canonical_lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            repo, "live-in-place"
        )
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
        try:
            report = goalflight_worktree_pool._repo_clean_report(repo)
            assert report.clean, report.items
            seat = goalflight_worktree_pool.acquire_worktree_seat(
                repo, "seat-alongside-in-place"
            )
            try:
                assert seat.path.is_dir()
                assert lock_path.is_file()
                assert goalflight_worktree_pool._registered_lock_identity(
                    lock_path,
                    registry_root=goalflight_worktree_pool._git_common_dir(repo),
                ) is not None
                with pytest.raises(OSError, match="live or unknown"):
                    goalflight_worktree_pool.drop_one_stale_worktree_item(
                        repo, str(lock_path)
                    )
            finally:
                seat.release()
        finally:
            canonical_lock.release()


def test_allocator_self_heals_orphaned_canonical_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        lock = goalflight_worktree_pool.try_acquire_worktree_path_lock(
            repo, "orphaned-in-place"
        )
        lock_path = goalflight_worktree_pool.worktree_path_lock_path(repo)
        lock.release()
        lock_path.write_text(
            json.dumps({
                "dispatch_id": "orphaned-in-place",
                "pid": 2**30,
                "start_token": "dead-canonical-worker",
            }) + "\n",
            encoding="utf-8",
        )
        real_identity_matches = goalflight_compat.process_identity_matches
        monkeypatch.setattr(
            goalflight_compat,
            "process_identity_matches",
            lambda pid, token: False
            if pid == 2**30 and token == "dead-canonical-worker"
            else real_identity_matches(pid, token),
        )
        goalflight_ledger.write_record({
            "dispatch_id": "orphaned-in-place",
            "project_root": str(repo),
            "worker_cwd": str(repo),
            "worker_pid": 2**30,
            "worker_identity": {
                "pid": 2**30,
                "start_token": "dead-canonical-worker",
            },
            "state": "complete",
            "worker_still_alive": False,
        })

        seat = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "recreated-after-orphan"
        )
        try:
            assert seat.path.is_dir()
            assert not lock_path.exists()
            assert goalflight_worktree_pool._registered_lock_identity(
                lock_path,
                registry_root=goalflight_worktree_pool._git_common_dir(repo),
            ) is None
        finally:
            seat.release()


def test_present_seat_success_reports_not_clean_ordinary_and_pinned() -> None:
    """A present seat taken from a not-clean repo still reports that reason."""
    with tempfile.TemporaryDirectory() as td, seat_limit(2):
        repo = make_repo(Path(td))
        first = goalflight_worktree_pool.acquire_worktree_seat(repo, "stale-present")
        second = goalflight_worktree_pool.acquire_worktree_seat(repo, "free-present")
        present_path, stale_path = sorted((first.path, second.path))
        finish_seat_holder(first)
        finish_seat_holder(second)
        shutil.rmtree(stale_path)
        report = goalflight_worktree_pool._repo_clean_report(repo)
        assert not report.clean
        assert any("checkout_missing" in item for item in report.items)

        ordinary = goalflight_worktree_pool.acquire_worktree_seat(repo, "take-present")
        try:
            assert ordinary.path == present_path
            assert any(
                "repo_not_clean" in reason and "--drop-stale" in reason
                for _name, reason in ordinary.skipped_slots
            ), ordinary.skipped_slots
        finally:
            ordinary.release()

        finish_seat_holder(ordinary)

        pinned = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "pin-present", occupy_path=present_path, reset=False
        )
        try:
            assert pinned.path == present_path
            assert any(
                "repo_not_clean" in reason and "--drop-stale" in reason
                for _name, reason in pinned.skipped_slots
            ), pinned.skipped_slots
        finally:
            pinned.release()



def test_reused_plain_seat_base_switch_removes_outgoing_files(
    tmp_path: Path,
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        older_base = git(repo, "rev-parse", "HEAD")
        dropped_paths = [f"outgoing/{index:02}.txt" for index in range(24)]
        for path in dropped_paths:
            target = repo / path
            target.parent.mkdir(exist_ok=True)
            target.write_text(f"outgoing {path}\n", encoding="utf-8")
        git(repo, "add", "outgoing")
        git(repo, "commit", "-m", "add outgoing files")
        outgoing_base = git(repo, "rev-parse", "HEAD")

        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "base-switch-outgoing", base=outgoing_base
        )
        seat = previous.path
        finish_seat_holder(previous)

        reused = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "base-switch-older", base=older_base
        )
        try:
            assert reused.path == seat
            assert git(reused.path, "rev-parse", "HEAD") == older_base
            assert git(
                reused.path,
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
            ) == ""
            assert all(not (reused.path / path).exists() for path in dropped_paths)
        finally:
            finish_seat_holder(reused)


def test_reused_cow_seat_removes_force_added_ignored_path_after_tracked_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    supported, reason, _filesystem = goalflight_seat_cow.clonefile_support(tmp_path)
    if not supported:
        pytest.skip(f"clonefile unavailable: {reason}")

    with seat_limit(1):
        repo = make_repo(tmp_path)
        (repo / ".gitignore").write_text("ignored-force.txt\n", encoding="utf-8")
        git(repo, "add", ".gitignore")
        git(repo, "commit", "-m", "ignore force-added fixture")
        base = git(repo, "rev-parse", "HEAD")

        config = write_pool_config(tmp_path, repo)
        payload = json.loads(config.read_text(encoding="utf-8"))
        payload["seat_cow_templates"] = {str(repo): True}
        config.write_text(json.dumps(payload), encoding="utf-8")
        configure_pool_test_environment(monkeypatch, tmp_path, config)
        goalflight_seat_cow.refresh_templates_to_head(repo)
        commands, clones = record_cow_population(monkeypatch)

        first = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-ignored-first", base=base
        )
        seat = first.path
        first_report = goalflight_seat_cow.read_seat_cow_report(seat)
        assert first_report is not None and first_report["population"] == "cow"
        assert git(seat, "rev-parse", "HEAD") == base
        ignored_path = seat / "ignored-force.txt"
        ignored_path.write_text("force-added ignored content\n", encoding="utf-8")
        git(seat, "add", "-f", "ignored-force.txt")
        assert any(
            "ignored-force.txt" in paths
            for _status, paths in goalflight_worktree_pool._status_records(
                seat, untracked="no"
            )
        )
        finish_seat_holder(first)
        first_clone_count = len(clones)

        reused = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "cow-ignored-second", base=base
        )
        try:
            assert reused.path == seat
            assert git(reused.path, "rev-parse", "HEAD") == base
            report = goalflight_seat_cow.read_seat_cow_report(reused.path)
            assert not ignored_path.exists(), {
                "report": report,
                "status": goalflight_worktree_pool._status_records(
                    reused.path, untracked="all"
                ),
            }
            assert report is not None
            assert report["population"] == "cow"
            assert report["operation"] == "reuse"
            assert any(
                destination == seat
                for _source, destination, _kind in clones[first_clone_count:]
            )
            assert_no_full_checkout(commands)
            assert goalflight_worktree_pool._status_records(
                reused.path, untracked="all"
            ) == []
        finally:
            finish_seat_holder(reused)



def test_acquire_refusal_names_leftover_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with seat_limit(1):
        repo = make_repo(tmp_path)
        base = git(repo, "rev-parse", "HEAD")
        previous = goalflight_worktree_pool.acquire_worktree_seat(
            repo, "leftover-path-previous", base=base
        )
        seat = previous.path
        finish_seat_holder(previous)
        prepare = goalflight_worktree_pool._prepare_seat_checkout

        def leave_leftover(path: Path, **kwargs) -> None:
            prepare(path, **kwargs)
            (path / "unexpected checkout output.txt").write_text(
                "leftover\n", encoding="utf-8"
            )

        monkeypatch.setattr(
            goalflight_worktree_pool, "_prepare_seat_checkout", leave_leftover
        )
        with pytest.raises(
            goalflight_worktree_pool.WorktreeSeatError,
            match="unexpected checkout output[.]txt",
        ):
            goalflight_worktree_pool.acquire_worktree_seat(
                repo, "leftover-path-next", base=base
            )
        assert seat.name == "s-1"


def test_post_reset_leftover_symlink_parent_does_not_touch_outside(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = make_repo(tmp_path)
    tracked_dir = repo / "dir"
    tracked_dir.mkdir()
    (tracked_dir / "file").write_text("tracked\n", encoding="utf-8")
    git(repo, "add", "dir/file")
    git(repo, "commit", "-m", "track nested file")
    base = git(repo, "rev-parse", "HEAD")
    previous = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "symlink-leftover-before", base=base
    )
    seat = previous.path
    finish_seat_holder(previous)
    outside = tmp_path / "outside"
    outside.mkdir()
    outside_file = outside / "file"
    outside_file.write_text("outside sentinel\n", encoding="utf-8")
    prepare = goalflight_worktree_pool._prepare_seat_checkout

    def leave_symlinked_parent(path: Path, **kwargs) -> None:
        prepare(path, **kwargs)
        shutil.rmtree(path / "dir")
        (path / "dir").symlink_to(outside, target_is_directory=True)

    monkeypatch.setattr(
        goalflight_worktree_pool, "_prepare_seat_checkout", leave_symlinked_parent
    )
    with pytest.raises(
        goalflight_worktree_pool.WorktreeSeatError,
        match="not clean after acquire-time reset",
    ):
        goalflight_worktree_pool.acquire_worktree_seat(
            repo, "symlink-leftover-after", base=base
        )
    assert outside_file.read_text(encoding="utf-8") == "outside sentinel\n"
    assert seat.is_dir()


def test_sparse_reuse_applies_widened_profile_before_changed_base_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, _initial_base, pattern = make_sparse_repo(tmp_path)
    config = write_pool_config(tmp_path, repo, pattern)
    configure_pool_test_environment(monkeypatch, tmp_path, config)
    first = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "sparse-widen-before"
    )
    seat = first.path
    finish_seat_holder(first)
    excluded = repo / "docs-private" / "build" / "remote-pytest"
    new_path = excluded / "newly-included.txt"
    new_path.write_text("newly included\n", encoding="utf-8")
    git(repo, "add", "docs-private/build/remote-pytest/newly-included.txt")
    git(repo, "commit", "-m", "add newly included sparse file")
    base = git(repo, "rev-parse", "HEAD")
    assert not (seat / "docs-private" / "build" / "remote-pytest").exists()
    pattern.write_text("/*\n", encoding="utf-8")

    reused = goalflight_worktree_pool.acquire_worktree_seat(
        repo, "sparse-widen-after", base=base
    )
    try:
        assert reused.path == seat
        new_seat_path = (
            seat / "docs-private" / "build" / "remote-pytest" / "newly-included.txt"
        )
        assert new_seat_path.read_text(encoding="utf-8") == "newly included\n"
        assert goalflight_worktree_pool._status_records(
            seat, untracked="all"
        ) == []
        assert git(
            seat, "config", "--worktree", "--bool", "--get", "core.sparseCheckout"
        ) == "true"
    finally:
        finish_seat_holder(reused)


def main() -> int:
    return pytest.main([str(Path(__file__))])


if __name__ == "__main__":
    raise SystemExit(main())


if __name__ == "__main__":
    raise SystemExit(main())


def test_acquisition_reuses_census_across_rejected_seats(tmp_path, monkeypatch):
    repo = make_repo(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "3")
    # Build all seats while their synthetic owners are nonterminal.
    leases = [goalflight_worktree_pool.acquire_worktree_seat(repo, f"old-{i}") for i in range(3)]
    for lease in leases:
        finish_seat_holder(lease)
    censuses = []

    def census(**_kwargs):
        censuses.append(True)
        # A descendant process with cwd in the first two seats retains them.
        return [(os.getpid(), str(leases[0].path)), (os.getpid(), str(leases[1].path))]

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "selected")
    try:
        assert selected.path == leases[2].path
        assert len(censuses) == 1
        assert git(leases[0].path, "branch", "--show-current") == "worktree/old-0"
        assert git(leases[1].path, "branch", "--show-current") == "worktree/old-1"
    finally:
        selected.release()


def test_ineligible_holder_does_not_enter_seat_preparation(tmp_path, monkeypatch):
    repo = make_repo(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "busy")
    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "exited")
    first.release()
    # Prefer the older completed seat, but retain it because its worker is
    # still alive. This forces a rejected candidate ahead of the usable one.
    identity = goalflight_ledger.process_identity(os.getpid())
    goalflight_ledger.write_record({
        "dispatch_id": "busy", "state": "complete",
        "worker_pid": os.getpid(), "worker_identity": identity,
        "ended_at": "2020-01-01T00:00:00Z",
    })
    finish_seat_holder(second)
    preparations = []
    original = goalflight_worktree_pool._prepare_claimed_seat

    def prepare(**kwargs):
        preparations.append(kwargs["worktree_path"])
        return original(**kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_prepare_claimed_seat", prepare)
    selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "chosen")
    try:
        assert selected.path == second.path
        assert preparations == [second.path]
    finally:
        selected.release()


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("pinned", [False, True])
def test_chosen_seat_rechecks_process_entering_after_census(tmp_path, monkeypatch, nested, pinned):
    repo = make_repo(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("GOALFLIGHT_JOURNAL_DIR", str(tmp_path / "journals"))
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    prior = goalflight_worktree_pool.acquire_worktree_seat(repo, "prior")
    other = goalflight_worktree_pool.acquire_worktree_seat(repo, "other")
    for holder in (prior, other):
        finish_seat_holder_at(holder, state="complete", ended_at="2000-01-01T00:00:00Z")
    processes = []
    censuses = []
    fresh = []

    def census(**kwargs):
        censuses.append(True)
        return []

    def enter_after_census(path, _holder):
        assert censuses == [True]
        if path != prior.path:
            return
        directory = path / "nested" if nested else path
        directory.mkdir(exist_ok=True)
        proc = subprocess.Popen(
            [sys.executable, "-u", "-c", "import time; print('ready'); time.sleep(60)"],
            cwd=directory, stdout=subprocess.PIPE, text=True,
        )
        processes.append(proc)
        assert proc.stdout.readline().strip() == "ready"

    def fresh_query(path):
        fresh.append(path)
        if path == prior.path and processes:
            directory = path / "nested" if nested else path
            return [(processes[0].pid, str(directory))]
        return []

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    monkeypatch.setattr(goalflight_worktree_pool, "_seat_cwd_snapshot", fresh_query)
    selected = None
    try:
        def acquire():
            return goalflight_worktree_pool.acquire_worktree_seat(
                repo, "next", before_reset=enter_after_census,
                **({"occupy_path": prior.path} if pinned else {}),
            )

        if pinned:
            with pytest.raises(goalflight_worktree_pool.WorktreeSeatError, match="worker_cwd_live"):
                acquire()
        else:
            selected = acquire()
            assert selected.path == other.path
        assert git(prior.path, "branch", "--show-current") == "worktree/prior"
        assert fresh == ([prior.path] if pinned else [prior.path, other.path])
        assert censuses == [True]
    finally:
        if selected is not None:
            selected.release()
        for proc in processes:
            proc.terminate()
            proc.communicate(timeout=10)


@pytest.mark.parametrize("blocker", ["branch_owner", "ignored_collision"])
def test_candidate_filter_rejects_branch_owner_but_stashes_ignored_collision(
    tmp_path, monkeypatch, blocker
):
    repo = make_repo(tmp_path)
    monkeypatch.setenv("GOALFLIGHT_WORKTREE_SEATS", "2")
    first = goalflight_worktree_pool.acquire_worktree_seat(repo, "first")
    second = goalflight_worktree_pool.acquire_worktree_seat(repo, "second")
    finish_seat_holder(first)
    finish_seat_holder(second)
    if blocker == "branch_owner":
        git(first.path, "checkout", "-b", "worktree/branch-owner")
        goalflight_ledger.write_record({
            "dispatch_id": "branch-owner", "state": "running",
            "worker_pid": os.getpid(),
            "worker_identity": goalflight_ledger.process_identity(os.getpid()),
        })
    else:
        # Keep both candidates off the requested base so exact-head ordering
        # cannot bypass the earlier colliding seat.
        for seat in (first, second):
            git(seat.path, "rm", "tracked.txt")
            git(seat.path, "commit", "-m", "remove tracked file")
        exclude = Path(git(repo, "rev-parse", "--git-common-dir")) / "info" / "exclude"
        if not exclude.is_absolute():
            exclude = repo / exclude
        with exclude.open("a") as stream:
            stream.write("\ntracked.txt\n")
        (first.path / "tracked.txt").write_text("preserve ignored bytes\n")
    censuses = []
    original_census = goalflight_worktree_pool._process_cwd_snapshot

    def census(**kwargs):
        censuses.append(True)
        return original_census(**kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_process_cwd_snapshot", census)
    preparations = []
    original = goalflight_worktree_pool._prepare_claimed_seat

    def prepare(**kwargs):
        preparations.append(kwargs["worktree_path"])
        return original(**kwargs)

    monkeypatch.setattr(goalflight_worktree_pool, "_prepare_claimed_seat", prepare)
    selected = goalflight_worktree_pool.acquire_worktree_seat(repo, "chosen-filter")
    try:
        expected = second.path if blocker == "branch_owner" else first.path
        assert selected.path == expected
        assert preparations == [expected]
        assert len(censuses) == 1
        if blocker == "ignored_collision":
            stash = _seat_payload_stash(first.path, "first")
            assert (stash / "payload" / "tracked.txt").read_text() == (
                "preserve ignored bytes\n"
            )
            assert (first.path / "tracked.txt").read_text() == "base\n"
    finally:
        selected.release()


@pytest.mark.parametrize("verification", ["status", "branch"])
def test_reused_seat_verification_deadline_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verification: str
) -> None:
    pool = goalflight_worktree_pool
    with seat_limit(1):
        repo = make_repo(tmp_path)
        prior = pool.acquire_worktree_seat(repo, "verification-prior")
        seat, branch = prior.path, prior.branch
        finish_seat_holder(prior)
        attempts = []

        def expire(path):
            attempts.append(path)
            raise pool.WorktreeSeatError("git command timed out")

        if verification == "branch":
            monkeypatch.setattr(
                pool, "_assert_seat_on_named_branch", lambda path, **_kwargs: expire(path)
            )
        else:
            monkeypatch.setattr(
                pool, "_cow_prepare_outside_locks", lambda *_args, **_kwargs: (True, pool._NO_COW_TEMPLATE, "/*")
            )
            real_status = pool._seat_preparation_status_records

            def status(path, *, step, **kwargs):
                if step == "post-reset cleanliness status":
                    expire(path)
                return real_status(path, step=step, **kwargs)

            monkeypatch.setattr(pool, "_seat_preparation_status_records", status)

        with pytest.raises(pool.SeatPreparationDeadlineExceeded):
            pool.acquire_worktree_seat(repo, "verification-next")

        assert attempts == [seat] * 3
        assert git(seat, "branch", "--show-current") == branch
        lock_path = pool._seat_lock_root(repo) / "s-1.lock"
        with lock_path.open("r+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
